# PR02 · Omni UB 查询配置

在 Spark 启动时用 `--conf spark.omni.ub.pool.size=16g` 设定单进程上限。也可以直接传字节数字符串，例如 `17179869184`。SQL 会话可以调整算子名单和共享 BHJ 开关。会话不能改变启动额度。

| Spark 键 | 默认值 | 生效范围 |
| --- | --- | --- |
| `spark.omni.ub.pool.size` | `0` | 单独设置额度不会启用 UB |
| `spark.omni.ub.borrow.operators` | 空 | 允许普通借用的算子 |
| `spark.omni.ub.sharedBhj.enabled` | `false` | 共享广播 Build 数据，需配套 PR07、PR08 |

名单使用逗号分隔，可用值为 `hashjoin`、`hashagg`（`sort`、`window` 不支持 UB 借用，配置时会显式报错）。忽略大小写和首尾空格，重复项合并。空名单覆盖应用默认名单，未知算子、中间空项、非法布尔值和启用时缺少正额度会报错。`hashjoin` 仅指 SHJ。已移除的 `spark.omni.ub.spill.operators` 对任意生效的非空 Spill 名单（会话值优先，否则回退应用默认值）都会显式报错拒绝；若应用级 `SparkConf` 仍残留旧配置，可在当前会话用空串覆写（例如 SQL `SET spark.omni.ub.spill.operators=` 或 `spark.conf.set("spark.omni.ub.spill.operators", "")`）置空以通过校验。开启共享 BHJ 时若设置 `spark.omni.ub.sharedBhj.multiDomain.enabled=true` 亦会显式报错拒绝。

例如，设置 `spark.omni.ub.borrow.operators=hashjoin,hashagg` 时，SHJ 和 HashAgg 优先使用本机 Task 额度。预判新增申请将触发 Spark 回收时，算子尝试先拿到实际 UB 空间。预判只读 Spark 账本，计入本机已授予但尚未用完的空间、块取整和其他任务竞争。没有足够的 UB 空间时仍由 Spark 仲裁。并发变化、算子自身的强制溢写、缺少兼容的 Spark 内存信息等情形下仍可能触发本地磁盘 Spill。申请未使用的 UB 空间会在本次算子调用结束时归还。

Gluten 从 SparkConf 和当前 SQLConf 生成配置快照。算子名单和共享 BHJ 的启用状态由显式会话值优先决定。池上限由 SparkConf 决定，会话不能修改启动额度。Omni 根据算子策略按需配置物理池。在 Spark local 模式下，普通借用和共享 BHJ 的物理占用合计受同一进程额度约束。单域共享 BHJ 发布流程见 [共享 BHJ](SHARED-BHJ.md)。Spark 的 off-heap 配额保持不变。

需要 Non-Cache 模式的部署可沿用原开关 `spark.gluten.sql.columnar.backend.omni.broadcast.sharedMemory.nonCache.enabled=true`。仅共享 BHJ 明确开启后，发布端才读取它。默认值为 `false`，消费者从对象名识别映射模式。该配置不能单独开启共享 BHJ。

回归入口为 `org.apache.gluten.runtime.OmniUbConfigSuite` 与 `org.apache.spark.memory.OmniReservationListenerSuite`。集成时对比无配置、仅设额度、显式空名单和同一 Executor 上两个不同查询。前两组应没有 UB SDK 初始化、UB 工作线程、映射或远端请求。

验证普通借用时，以同一份输入对比借用名单为空和只选目标算子两组。用 `OMNI_SPILL_IO=1` 开启最小摘要统计，检查 `ub-borrow` 行的 `before_reclaim_bytes`、`borrowed_bytes` 和 `spill_bytes` 以及 `spill-io` 摘要行。前两项为当次算子在回收前借到的累计载荷和全部累计借用载荷，包含共享池中的本机块；请求的空闲额度和物理块取整均不计入。判断是否推迟 Spill 还要比较首次溢写位置、溢写量及结果一致性。

### HashAgg 归并

只要 `hashagg` 出现在普通借用名单中，HashAgg 的有序段超过 32 个时就分波归并，32 段以内直接归并，且溢写仅写入本地磁盘。名单不含 `hashagg` 时沿用上游行为。

### Spark SQL 算子指标

为 SHJ 或分组 HashAgg 开启普通借用后，可在 Spark SQL 执行计划的对应节点查看以下指标。指标累计整次执行的借用载荷，不表示内存占用峰值。SHJ 汇总 Build 和 Probe 两侧；`numSpilledBytes` 与 Spark `TaskMetrics.diskBytesSpilled` 均直接按本地磁盘溢写口径统计。指标回归入口为 `org.apache.gluten.metrics.OmniSpillMetricsSuite`。

| 指标键 | Spark 显示名称 | 统计口径 |
|---|---|---|
| `ubBorrowedBytes` | UB borrowed bytes (cumulative) | 成功分配给算子的普通借用载荷。归还不冲减，未用预留和块对齐空间不计入。 |
| `ubBeforeReclaimBytes` | UB borrowed bytes before reclaim | 上项中在本次申请进入回收前借到的部分。 |
