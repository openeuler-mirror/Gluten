# PR08 · Omni 共享广播 HashJoin

Driver 和 Executor 必须能访问同一 UB 共享域，使用同一套 V2 Omni 头文件、核心库、JNI 和 Java bindings。现有 Maven 坐标为 `com.huawei.boostkit:boostkit-omniop-bindings:2.2.0:aarch64`。旧 JAR 可能使用相同版本号，打包前核对 `RemoteMemoryManager.configureTaskUbPool(long)`、`RemoteMemoryManager.SharedMemoryUnavailableException`、`TopologyUtil.parseRackTopology()`、`VectorBatchSerDeUtil` 和对应 JNI 符号。未编入 UB 的配套产物也应提供 Java 接口和能力探测。

在 Spark 启动时只启用共享 BHJ 的示例配置如下。其他配置见 [PR02](UB-CONFIG.md)。

```properties
spark.omni.ub.pool.size=16g
spark.omni.ub.sharedBhj.enabled=true
```

保留 Spark 的 `spark.cleaner.referenceTracking=true`。原有 `spark.gluten.omni.buildHashTableOncePerExecutor.enabled` 单独控制本地哈希表缓存。不开缓存也能共享 Build 列。查询中显式关闭共享 BHJ 后应重新生成物理计划，避免复用已发布的共享广播。关闭的查询会拒绝读取共享描述符。开启共享 BHJ 时若设置 `spark.omni.ub.sharedBhj.multiDomain.enabled=true` 会显式报错拒绝，避免跨域部署静默退回单域。

如硬件要求使用非缓存共享内存，可在开启共享 BHJ 后沿用 `spark.gluten.sql.columnar.backend.omni.broadcast.sharedMemory.nonCache.enabled=true`。发布端选用 `serializeNonCacheWithName`，与默认的 `serializeWithName` 使用相同的映射字节上限。此选项与 Executor 本地哈希表缓存独立。

## 严格单域发布前检查

- 未编入 UB、缺少 Spark Cleaner、上限冲突、无法核实拓扑或 RPC 服务启动失败都会终止共享广播并报告原因。只有输入不适用、发布端额度不足、写入未发布对象时 JNI 明确返回 `SharedMemoryUnavailableException` 等可恢复情况才允许使用普通广播。线程中断或带附加清理异常时直接上抛。
- Driver 与非空 Build 分区在原收集作业中比对 SDK 返回的主机名单指纹。收集完成后，Driver 在创建共享对象前核对当前 Executor ID 和已注册 BlockManager 的主机。主机名直接匹配或可解析到域内相同 IP 的别名可通过。缺失、跨域或解析结果有歧义时提前拒绝。Spark local 模式只校验本进程的 SDK 拓扑。
- 该检查沿用旧版按 SDK 主机集合识别共享域的方式。SDK 返回各 region 合并去重的主机名，不能凭此证明对象一定可映射。发布后新加入的 Executor 及只运行 Probe 的读者在登记前还会比对描述符中的域指纹，映射失败直接报错。发布前无法预知尚未加入的节点。

## 严格单域数据与额度

- Driver 仍收集序列化批次，保留 Spark 的 8 GiB 限制。仅对非空、非 Null-aware 的哈希广播和受支持的标量列尝试发布，行数上限为 `Int.MaxValue - 64`。复杂类型、空表以及发布前的可恢复申请失败沿用原广播。取消、描述符损坏、清理未完成和发布后的映射失败会报错。
- 即使只开启共享 BHJ，Driver 也在解码和分配前调用 `RemoteMemoryManager.configureTaskUbPool(poolBytes)`，传入启动时的完整上限。该调用不启动 SDK。同一进程重复传入相同上限应保持已有占用，传入不同上限应拒绝创建。
- Gluten 从发布端上限扣除已持有和待清理的命名对象，提前判断剩余额度。原生端按实际对齐大小做最终准入，当前以 128 MiB 为单位。local 模式下，还须计入同一进程普通借用、Spill 的在途和实际占用。命名对象只在创建端计费一次，映射端不重复扣除物理容量。
- Spark 只广播版本 2 的描述符、模式和输出属性。每份对象有独立的逻辑 ID 和原生名称。Executor 映射同名只读数据，向原生迭代器移交独立列视图。表达式列、本地索引和哈希表仍由 Task 或现有 Spark 广播缓存承担。

## 严格单域退役

每个共享任务在缓存准入前向 Driver 登记。命中 READY 表时，V2 复用已有哈希表，仍会读取输入批次并在 `HashBuilderOperator::AddInput` 中释放，因此任务仍须持有读者引用。SQL 结束时，V2 缓存插件按 `omni-bhj:<app>:<execution>:<runId>` 前缀失效。AQE 阶段清理不会删除仍可复用的广播。Spark 清理广播、发布失败或应用退出时，发布端停止接收新读者。

Executor 主动批量查询退役状态，等任务完成、缓存失效、最后一个原生视图退出且解除映射成功后，才向 Driver 确认。缓存前缀缺失时会记录警告，并继续等待原生视图释放。

Driver 仅对已退役对象尝试删除。正常情况下等所有读者确认。若还有未确认的读者，只有这些读者全部被 `SparkListenerExecutorRemoved` 明确标记为失联，才允许调用原生删除接口。单纯 RPC 超时、丢包或同一 Executor ID 下新进程的确认都不能替代旧进程的确认。

移除事件也拦截已在途的首次读取申请，直到 Spark 登记同 ID 的新进程。已知的旧进程标识继续禁用，早于重新登记的过期移除事件不影响新读者。域校验和主机匹配统一忽略首尾空白、大小写和域名尾点。动态分配暂时没有活跃 Executor 且没有登记任何 BlockManager 时，本轮在发布前回退普通广播。

SDK 的 `ubsmem_shmem_deallocate` 是实际删除操作，在对象仍被使用时会失败。原生端只有在 SDK 返回成功后才退还容量，Gluten 仅在 `releaseSharedMemory` 返回 true 时移除记录。`IN_USING`（6024）、`NOT_FOUND`（6020）、其他错误和异常均保留对象记录和额度，留待下一轮重试。

插件退出时先停止新读者、清退原生缓存，在 Spark RPC 仍可用时将退出清理排到同一个后台线程。首次清理紧随在途维护执行，之后每秒重试。已解除映射但未收到确认回复的对象只重发 ACK。两个插件和退出钩子共用一次最长 12 秒的等待时间。超时或等待被中断时保留未确认记录、额度和 JNI 资源，后台线程在进程仍存活时继续尝试。默认关闭或只配置池大小时不启动该线程。

## 验收

本地回归入口包括 `org.apache.spark.sql.execution.OmniSharedBroadcastRegistrySuite`、`org.apache.gluten.execution.OmniSharedBroadcastRelationSuite` 和 `org.apache.gluten.runtime.OmniUbConfigSuite`。以下跨进程验证另外执行。

### 严格单域

1. 用至少两个独立 Executor 执行同一份有多分区 Probe 的 BHJ。对照关闭组的结果，覆盖重复键、空键、字符串和表达式键。分别测试缓存开、关和 AQE 复用。
2. 从 `[OmniSharedBHJ]` 日志核对一次 `created`、一次 `published` 和两个不同 Executor 的 `mapped`。三个位置应对应同一逻辑 ID，创建与映射日志的名称、映射字节数一致。用原生映射记录及缓存列所有权确认没有整批复制。
3. 覆盖任务取消、重试、迟到读者、发布前超额回退、解除映射和删除失败。正常退役时检查各消费者的 `unmapped and acknowledged` 和唯一的 `creator released`，并核对原生对象及额度归零。仅模拟确认请求未到达 Driver 时应保留对象。若 Driver 已收到 ACK 但返回消息丢失，重发时应幂等确认。
4. 在 local 模式设置 6 GiB 上限，先仅开启共享 BHJ，再与普通借用混用。检查 `broadcastHeldMiB`、普通池的实际占用与在途额度，验证总量不超过 6 GiB，原生拒绝超额发布时沿用普通广播。退出时分别注入后台维护占用、首次解除映射失败和首次 ACK 超时，复核等待、重试和最终释放。
5. 验证同域、IP 别名、跨域和缺少注册主机四种情况。跨域或证据不足时不应创建对象。验证默认及非缓存路径的映射上限，以及首个非空批次之后字典、平铺和常量编码混用时的结果。
6. 两个读者中移除一个，另一个尚未确认时不得探测。退役且其余读者确认后，验证第一次删除返回 6024 时额度不变，下一次成功时仅释放一次。只模拟 RPC 超时且未收到移除事件时，删除调用次数应为零。
