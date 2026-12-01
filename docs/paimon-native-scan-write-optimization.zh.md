# Paimon Native Scan/Write 优化说明

范围：Gluten Omni 后端的 Paimon append-only ORC Scan / Write。OmniOperator 仓库没有改动。运行时 Paimon 连接器是 `paimon-spark-3.5-1.2.0.jar`。

## 1. 原 PAIMON 实现缺陷

Native 写把 Paimon 正常 INSERT 走成了「外部文件迁入表」：

- 数据先写到表目录下的 `.gluten-omni-staging/`。
- Driver 提交时调用 `FileMetaUtils.constructFileMeta`，再把文件 rename 到 `bucketPath`，并重新打开 ORC footer 取文件大小和统计。
- Spark-Paimon 自己的 `RollingFileWriter` 一开始就写最终路径，`close()` 时用内存中的行数和列统计组装 `DataFileMeta`，不做第二次读文件。

多分区写的路由在 Java 侧逐行完成：

- 每个 batch 用字符串分区键和 `Map` / 装箱下标把行拆开，再对不连续区间调用 `splitWrite`。
- 无分区、`bucket=-1` 时所有行本来就是同一个 writer，仍然走了这套逐行分组。
- 写执行节点没有声明按分区列的 `ClusteredDistribution`。不在 SQL 里手写 `REPARTITION` 时，一个 task 会同时打开全部分区的 writer。
- writer 数量没有上限。分区一多，文件句柄和 native writer 内存一起涨。

提交路径不统一：

- V1 append 和 V2 `ColumnarV2TableWriteExec` 各走各的 commit。
- 动态 overwrite 曾按分区多次 `commit`，中间快照对外可见。
- task 失败或 driver commit 失败时，已经写到最终目录、但还没进入 snapshot 的文件没有统一清理。

Scan 侧：

- Native split 直接沿用 Paimon 原始 split，没有按字节把同一 `(partition, bucket)` 里的小文件打包。
- 湖表扫描的预取、小文件整文件读取和 footer 合并读没有显式上限，32 个分区目录的打开和 footer 读取堆在 task 上。
- 分区常量按文件注入，但 split 的文件数、字节数没有打点，任务之间是否均衡只能事后看。

另外，Native ORC writer 初始没有带上 Paimon 的 `file.compression`。Paimon 默认是 `zstd`，writer 若沿用 Hadoop ORC 默认压缩，写出的文件比 Java 路径更大，写耗时对不齐。

## 2. 优化方案设计

JVM 继续负责 snapshot、manifest、分区 / bucket 规则和原子 commit。Native 只负责 ORC 读写、分区路由和写时统计。首版只覆盖 append-only、`bucket=-1` 或固定 bucket；dynamic bucket、跨分区 upsert、deletion vector / changelog 不在本版。

写：

- append-only 直接写 `FileStorePathFactory.bucketPath` 下的 `data-<uuid>-<id>.orc`。提交前文件名唯一，可见性由 snapshot 决定。
- 无分区且 `bucket<=0`，或一个 batch 已经按分区聚齐时，整批 `writeWholeBatch`，不再建行下标。
- 分区列用 typed 比较判断是否同一个 writer；离散行才按连续区间 `splitWrite`。
- Write Exec 对分区表补 `ClusteredDistribution`。上游已经满足时不再额外 shuffle。
- 每个 task 的打开 writer 上限默认 64（`spark.gluten.sql.columnar.backend.omni.paimon.write.maxOpenWriters`），超出后关闭最老的 writer。
- ORC `CompressionKind` 读取表选项 `file.compression`，缺省 `zstd`，与 Paimon 默认对齐。
- `DataFileMeta` 用反射适配 Paimon 1.2（12 个参数）和编译期 1.4.1（14 个参数），避免 `forAppend` 的 `NoSuchMethodError`。列 min/max 本版仍用空统计，不再为统计回读 footer。
- V1 append、静态 overwrite、动态 overwrite 都进同一个 commit adapter。动态 overwrite 一次 `withOverwrite()` 提交全部触及分区。
- task `abort` 删除本 task 已关闭和未关闭的文件；driver commit 失败时按提交 JSON 里的路径再删一轮。

### 去掉写路径上的列转行往返

无分区 Native 写相对 Java 只有约 1%。`OmniPaimonAppendDataExecV1` 是叶子节点，SQL 页只显示它自己。1 亿行无分区写 `local-1791782075141` 的 stage RDD 里，实际顺序是：

`ScanTransformer` → `WholeStageCodegenTransformer` → `OmniColumnarToRow` → `RowToOmniColumnar` → task 内的 `OrcColumnarBatchWriter`

`AppendDataExecV1` 只消费行，Gluten 在替换它之前已经在 query 上插入了 `OmniColumnarToRow`。叶子节点执行时 `queryFromPlan` 取出的仍是这棵行计划。`runColumnarWriteJob` 看到 `supportsColumnar == false`，再包一层 `RowToOmniColumnarExec`，`child.execute()` 把列式 Scan 转成 `InternalRow`，写之前再转回 `ColumnarBatch`。`OrcColumnarBatchWriter` 拿到的已经不是 Scan 吐出的原始 batch。Java 侧同一次 INSERT 另有一条可见计划：`ScanTransformer` → `OmniColumnarToRow` → `DeserializeToObject` → `PaimonSparkWriter`。Native 少了变成外部 `Row` 的那一步，但列转行再行转列还在，无分区写省不下来。

写之前先把只负责出列的 `ColumnarToRow` 剥掉，再决定要不要行转列：

- 从取出的 query 向下剥 `OmniColumnarToRowExec` / `ColumnarToRowExec`。子节点 `supportsColumnar` 且输出字段与写入 schema 一致时，直接用这个列式子节点调用 `executeColumnar()`。
- 剥完后仍然是列式计划时，不再包 `RowToOmniColumnarExec`。`WholeStageCodegenTransformer` 留在 Scan 一侧，它本身产出 `ColumnarBatch`。
- 先剥转换，再跑 `ensurePartitionDistribution`。行 `ShuffleExchangeExec` 的子节点能留在列式、且字段一致时，换成 `OmniColumnarShuffleExchangeExec`，沿用原来的 partitioning。分区表缺 `ClusteredDistribution` 时再补一次列式 shuffle。
- `REPARTITION` 被包在 `AdaptiveSparkPlan` 里，叶子拿计划时 `isFinalPlan=false`，里面还是行 `Exchange` → 行 `Project` → `FileScan`。先调用 `finalPhysicalPlan`，让 AQE 和 Gluten 规则跑完，再剥 `AQEShuffleRead`、`ShuffleQueryStage` 和行 `WholeStageCodegen`。schema 一致时直接用下面的列式 shuffle。已有 hash 的分区数达到 `spark.sql.shuffle.partitions` 时沿用；更窄时再补一次列式 shuffle 到该分区数，让每个写 task 尽量只含一个分区值，整批进入 native writer。这一次不再包 `RowToOmniColumnar`。
- 改列的行 `Project` 先试 `ProjectExecTransformer`。native 校验通过且输出字段一致才替换。校验失败，或中间还有行 `Filter` 时，保持 `RowToOmniColumnarExec`。
- `OrcColumnarBatchWriter` 的入口不变，仍然接收 `ColumnarBatch`。Java 那条 `DeserializeToObject` 属于 Paimon 行写，不改。

完成后，Native INSERT 的 stage DAG 里不再出现 `OmniColumnarToRow` 和 `RowToOmniColumnar`。用现有 1 亿行无分区写、32 分区写和 `remote-paimon-validation` 对结果；聚合行和 History 计划仍与 Java 一致。

Scan：

- 保留 Paimon split 的分区边界，并把每个 native split 的文件数、字节数、分区数打到日志。
- Native connector 在没有显式 Spark 配置时使用有界默认值：目录大小估计 1 MiB，小文件预加载阈值 8 MiB，预取 2 个 row group，load quantum 8 MiB，合并距离 512 KiB，合并上限 64 MiB。显式配置优先。
- 分区谓词留在 Paimon pruning，只把数据列谓词下推到 ORC reader。

开关：`spark.gluten.sql.columnar.backend.omni.paimon.enabled`。`false` 时 Paimon Scan/Write 留在 Spark，其余算子仍可走 Gluten。

## 3. 性能测试对比

计时取 spark-sql 打印的 `Time taken`，单位秒。每轮是独立 application。优化前、优化后三轮使用同一套 SQL 和 1 亿行源表。

### 3.1 数据集，SQL 与配置

源表 `spark_catalog.default.perf_paimon_src`，Hive ORC，**1 亿行**，`range` 切 256 片。

```sql
DROP TABLE IF EXISTS spark_catalog.default.perf_paimon_src PURGE;
CREATE TABLE spark_catalog.default.perf_paimon_src
USING ORC
AS
SELECT
  id,
  (id % 2 = 0) AS c_bool,
  CAST((id % 127) - 63 AS TINYINT) AS c_byte,
  CAST(id % 32000 AS SMALLINT) AS c_short,
  CAST(id % 1000000 AS INT) AS c_int,
  id AS c_long,
  CAST((id % 1000) / 10.0 AS FLOAT) AS c_float,
  CAST((id % 10000) / 100.0 AS DOUBLE) AS c_double,
  CAST((id % 100000) / 100.0 AS DECIMAL(10, 2)) AS c_dec_10_2,
  CAST((id % 1000000) / 1000000.0 AS DECIMAL(38, 18)) AS c_dec_38_18,
  concat('s', CAST(id AS STRING)) AS c_string,
  CAST(CAST(id % 256 AS STRING) AS BINARY) AS c_binary,
  date_add(DATE '2020-01-01', CAST(id % 3650 AS INT)) AS c_date,
  CAST(from_unixtime(1577836800 + CAST(id % 86400 AS INT)) AS TIMESTAMP) AS c_ts,
  array(CAST(id % 10 AS INT), CAST(id % 7 AS INT), CAST(id % 3 AS INT)) AS c_array,
  map('k', CAST(id % 100 AS INT)) AS c_map,
  named_struct('a', CAST(id % 100 AS INT), 'b', concat('x', CAST(id % 1000 AS STRING))) AS c_struct
FROM range(0, 100000000, 1, 256);
```

Paimon 表使用同一批列。无分区表没有分区列。32 分区表增加 `p_part INT`，`PARTITIONED BY (p_part)`，`p_part = CAST(id % 32 AS INT)`。表属性均为 `'bucket'='-1', 'file.format'='orc'`。数据文件格式是 **ORC**；Paimon 默认压缩 **zstd**。Hive 源表也是 ORC。

无分区写（计时只取这条 `INSERT`，建表和 `DROP` 不计）：

```sql
INSERT INTO paimon.default.perf_orc_sink
SELECT * FROM spark_catalog.default.perf_paimon_src;
```

32 分区写：

```sql
INSERT INTO paimon.default.perf_orc_sink_part
SELECT /*+ REPARTITION(32, p_part) */ *
FROM (
  SELECT
    id, c_bool, c_byte, c_short, c_int, c_long, c_float, c_double,
    c_dec_10_2, c_dec_38_18, c_string, c_binary, c_date, c_ts,
    c_array, c_map, c_struct,
    CAST(id % 32 AS INT) AS p_part
  FROM spark_catalog.default.perf_paimon_src
);
```

Scan 不使用 `SELECT *`，也不使用 `count(*)`。分区 Scan 不带分区过滤，表名换成 `paimon.default.perf_orc_scan_part`。

```sql
SELECT
  sum(c_int),
  sum(length(c_string)),
  sum(size(c_array)),
  max(c_date)
FROM paimon.default.perf_orc_scan;
```

`sum(c_int)` 的闭式结果是 `49999950000000`（`id % 1000000` 在 1 亿行上重复 100 次）。`sum(size(c_array))` 是 `300000000`（每行 3 个元素）。`max(c_date)` 是 `2029-12-28`。

Spark 提交在容器 `173.117.3.4:9999` 上，每轮一个 `spark-sql` application。Native 与 Java 的差别只有 `spark.gluten.sql.columnar.backend.omni.paimon.enabled`。

```text
spark-sql \
  --master 'local[*,4]' \
  --name <app-rN> \
  --driver-memory 16g \
  --jars /opt/zfh/paimon-spark-3.5-1.2.0.jar \
  --properties-file /opt/zfh/930_poc/spark-defaults-omnioperator.conf \
  --conf spark.sql.catalog.paimon=org.apache.paimon.spark.SparkCatalog \
  --conf spark.sql.catalog.paimon.warehouse=hdfs:/user/hive/warehouse \
  --conf spark.sql.extensions=org.apache.paimon.spark.extensions.PaimonSparkSessionExtensions \
  --conf spark.sql.defaultCatalog=paimon \
  --conf spark.eventLog.enabled=true \
  --conf spark.eventLog.dir=hdfs://localhost:9000/spark-history \
  --conf spark.task.maxFailures=4 \
  --conf spark.memory.offHeap.enabled=true \
  --conf spark.memory.offHeap.size=18g \
  --conf spark.plugins=org.apache.gluten.GlutenPlugin \
  --conf spark.shuffle.manager=org.apache.spark.shuffle.sort.ColumnarShuffleManager \
  --conf spark.gluten.sql.columnar.backend.omni.paimon.enabled=true|false \
  --conf spark.ui.enabled=false \
  -f <write-or-scan.sql>
```

Driver / Executor classpath 同时带上 Paimon jar、Gluten bundle 和 bindings。`LD_LIBRARY_PATH` 指向 `/opt/omni-operator/lib`。

### 3.2 优化前测试结果

#### 性能表格

无分区表：

| 模式 | Write r1 | r2 | r3 | 均值 | Scan r1 | r2 | r3 | 均值 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Native | 37.571 | 38.680 | 33.714 | 36.655 | 7.789 | 7.714 | 7.244 | 7.582 |
| Java | 33.362 | 29.220 | 31.149 | 31.244 | 14.879 | 13.499 | 13.129 | 13.836 |
| Java / Native | | | | 0.852 | | | | 1.825 |
| 提升 | | | | -15% | | | | 82% |

32 分区表。Write 的 `Time taken` 含 `REPARTITION(32, p_part)`。

| 模式 | Write r1 | r2 | r3 | 均值 | Scan r1 | r2 | r3 | 均值 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Native | 228.135 | 264.217 | 247.891 | 246.748 | 9.664 | 10.589 | 16.614 | 12.289 |
| Java | 184.052 | 192.060 | 135.471 | 170.528 | 8.431 | 8.472 | 8.556 | 8.486 |
| Java / Native | | | | 0.691 | | | | 0.691 |
| 提升 | | | | -31% | | | | -31% |

提升按均值计算 `(Java − Native) / Native`，四舍五入到整数百分比。正数表示 Native 更快。优化前无分区 Scan 提升 82%，无分区 Write 为 -15%，32 分区 Write 和 Scan 均为 -31%。

#### 结果一致性对比 Spark 原生 Paimon

性能脚本比较的是耗时和 History 计划，没有把 1 亿行逐行 diff。Scan 只返回一行聚合。Native 分区 Scan 日志中的结果是：

```text
49999950000000    888888890    300000000    2029-12-28
```

`sum(c_int)`、`sum(size(c_array))`、`max(c_date)` 与上面的闭式结果一致。`sum(length(c_string))` 没有闭式对照，性能轮次也没有自动比对 Native 与 Java 的这一行。全类型逐字段一致性放在第 4 节的验证用例里。

#### SparkPlan Paimon 验证

History 检查的是每组第 1 轮，结果为 PASS。

| 模式 | Write | Scan |
|---|---|---|
| Native | `OmniPaimonAppendDataExecV1` | `OmniPaimonScanExecTransformer` |
| Java（`paimon.enabled=false`） | `AppendDataExecV1` | `BatchScan` |

32 分区 Native / Java Write 的子计划都含 `RepartitionByExpression [p_part], 32`。Java Scan 之后聚合仍可走 Omni（`RowToOmniColumnar` + `OmniHashAggregateExecTransformer`）。

### 3.3 优化后测试结果

这组是优化落地后、与 3.2 同一方法的正式三轮。无分区 Write 使用对齐 `file.compression=zstd` 之后的三轮。Scan 不写文件，压缩改动不影响 Scan。32 分区 Scan 第一次有一轮失败，表中 Scan 是随后单独重跑且三轮都成功的数字；Write 是第一次三轮都成功的数字。

#### 性能表格

无分区表：

| 模式 | Write r1 | r2 | r3 | 均值 | Scan r1 | r2 | r3 | 均值 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Native | 31.766 | 29.429 | 25.049 | 28.748 | 7.623 | 7.675 | 7.629 | 7.642 |
| Java | 29.125 | 29.305 | 28.644 | 29.025 | 13.584 | 14.045 | 12.758 | 13.462 |
| Java / Native | | | | 1.010 | | | | 1.762 |
| 提升 | | | | 1% | | | | 76% |

相对优化前：Native 无分区 Write 从 36.655s 降到 28.748s，相对 Java 的提升从 -15% 变为 1%。Scan 提升 76%。

32 分区表：

| 模式 | Write r1 | r2 | r3 | 均值 | Scan r1 | r2 | r3 | 均值 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Native | 60.597 | 61.097 | 62.896 | 61.530 | 5.585 | 5.328 | 5.482 | 5.465 |
| Java | 72.818 | 70.869 | 70.013 | 71.233 | 9.504 | 9.309 | 9.241 | 9.351 |
| Java / Native | | | | 1.158 | | | | 1.711 |
| 提升 | | | | 16% | | | | 71% |

相对优化前：Native 32 分区 Write 从 246.748s 降到 61.530s，Java 同期从 170.528s 降到 71.233s。两边都下降，Native 降得更多，三轮 Write 提升 16%，Scan 提升 71%。

#### 结果一致性对比 Spark 原生 Paimon

与 3.2 相同：性能轮次核对的是聚合一行和 History 计划。Native 分区 Scan 打出的 `49999950000000 / 300000000 / 2029-12-28` 与闭式结果一致。Native 与 Java 的 `sum(length(c_string))` 没有在性能脚本里自动 diff。

#### SparkPlan Paimon 验证

三轮 History 检查均为 PASS，算子与 3.2 相同。

| 模式 | Write | Scan |
|---|---|---|
| Native | `OmniPaimonAppendDataExecV1` | `OmniPaimonScanExecTransformer` |
| Java | `AppendDataExecV1` | `BatchScan` |

Java 路径没有出现 `OmniPaimon*`。

## 4. 旧用例测试

用例来自 `remote-paimon-validation`，只看结果是否与 Spark 原生 Paimon 一致，以及 Omni 物理计划是否命中 Paimon 算子，不记耗时。制品是 2026-10-12 13:50 部署到 `/opt/omni-operator/lib` 的 Gluten bundle。Docker `local[*]` 应用名前缀 `cursor-paimon-opt-verify`。

`run_all_paimon_verify.sh` 覆盖前 6 项，退出码 0，`ALL_PAIMON_VERIFY_DONE fail=0`。远程这份脚本没有包含 031，031 单独补跑，同样退出码 0。

| 用例 | 一致性 | 计划 | 结果 |
|---|---|---|---|
| ORC 15 场景（bucket=-1 / 1 / 4，读写、overwrite、Metadata） | `pass=15 diff=0` | INSERT `OmniPaimonAppendDataExecV1`；SELECT `OmniPaimonScanExecTransformer` | PASS |
| Parquet 15 场景 | `pass=15 diff=0` | 同上 | PASS |
| ORC TIMESTAMP 四组合 | `pass=4 diff=0` | History 算子检查退出码 0 | PASS |
| row_index（RI1–RI4，20 行） | `cross_diff=0 filter_fail=0 semantic_fail=0` | SELECT `OmniPaimonScanExecTransformer` | PASS |
| 空 struct | `cross_diff=0 leak_fail=0 omni_error=0`，3 个场景 | 脚本不单独查 History | PASS |
| INSERT OVERWRITE 028（空串 / 空格 / null 分区，14 行） | `data=pass`，与 Spark 14 行一致 | 写 `OmniPaimonOverwriteByExpressionExecV1`；读 `OmniPaimonScanExecTransformer` | PASS |
| INSERT 031（binary 分区，14 行） | `data=pass`，14 行一致；目录为 `p_binary=%02%10(`，没有 `%5BB@` | 写 `OmniPaimonAppendDataExecV1`；读 `OmniPaimonScanExecTransformer` | PASS |

Yarn 上的 028 / 031 不在 `run_all` 里，已在物理机单独补跑。制品从 Docker `/opt/omni-operator/lib` 同步到 `/opt/zfh/omni-operator/lib`，bundle md5 `bc6994cc237c590b0df55e15a7b13499`，`libspark_columnar_plugin.so` md5 `e213b5aae20ae948b7db79a1169b974b`。031 的脚本和 SQL 原先不在物理机上，本次从本地 skill 同步后再跑。

| 用例 | 一致性 | 计划 | 结果 |
|---|---|---|---|
| Yarn INSERT OVERWRITE 028 | `data=pass`，Spark / Omni 均为 14 行 | 写 `OmniPaimonOverwriteByExpressionExecV1`；读 `OmniPaimonScanExecTransformer` | PASS |
| Yarn INSERT 031 | `data=pass`，Spark / Omni 均为 14 行 | 写 `OmniPaimonAppendDataExecV1`；读 `OmniPaimonScanExecTransformer` | PASS |

报告：`/opt/zfh/skills/paimon/logs/section_report_orc-tw028-yarn.txt`、`section_report_orc-tw031-yarn.txt`。预检 `PREFLIGHT_RESULT=PASS`。`hdfs://server1:9000/user/root/omni-operator.tar.gz` 缺失，脚本把它标成可选归档，本次提交不依赖它。
