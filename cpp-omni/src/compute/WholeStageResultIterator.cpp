/*
 * Copyright (c) Huawei Technologies Co., Ltd. 2025-2025. All rights reserved.
 */

#include "WholeStageResultIterator.h"
#include "compute/reason.h"
#include "util/config/QueryConfig.h"
#include "util/telemetry.h"
#include <algorithm>
#include "config/OmniConfig.h"
#include "compute/plannode_stats.h"
#include "Runtime.h"

// Per-task pool TLS install at Next() is GONE. Under the Velox per-task pool
// model, every allocator/buffer/Vector carries its owning pool at construction.
// Native operator allocations driven by task_->Next() now route via the
// pool-bound Allocator chain — no per-batch TLS install needed. The
// memoryManager_ member is read only at construction (to decode the per-task
// pool); metrics come from task_ stats, not from memoryManager_.

namespace omniruntime {

std::string BoolToString(const bool value)
{
    return value ? "true" : "false";
}

WholeStageResultIterator::WholeStageResultIterator(gluten::MemoryManager *memoryManager,
    const std::shared_ptr<const PlanNode> &planNode, const std::vector<PlanNodeId> &scanNodeIds,
    const std::vector<PlanNodeId> &streamIds, const std::string &spillDir,
    const std::unordered_map<std::string, std::string> &confMap,
    const std::vector<std::shared_ptr<SplitInfo>>& scanSplitInfos)
    : memoryManager_(memoryManager), omniPlan_(planNode),
    omniCfg_(std::make_shared<config::ConfigBase>(std::unordered_map<std::string, std::string>(confMap))),
    scanNodeIds_(scanNodeIds), streamIds_(streamIds), scanInfos_(scanSplitInfos)
{
    // Create task instance.
    auto queryConf = GetQueryContextConf(spillDir);
    // Preserve exact strings (capacity suffixes and empty CSV overrides) in this kernel only.
    // QueryConfig resolves the operator policy and owns lazy pool initialization.
    for (const auto *key : {"spark.omni.ub.pool.size", "spark.omni.ub.borrow.operators",
                            "spark.omni.ub.sharedBhj.enabled"}) {
        const auto entry = confMap.find(key);
        if (entry != confMap.end()) {
            queryConf.emplace(entry->first, entry->second);
        }
    }
    config::QueryConfig queryConfig(queryConf);
    std::unordered_set<PlanNodeId> emptySet;
    PlanFragment planFragment{planNode, ExecutionStrategy::K_UNGROUPED, 1, emptySet};
    // Decode the per-task OmniTaskMemoryPool from the
    // opaque gluten::MemoryManager* and thread it through OmniTask → LocalPlanner →
    // createOperator → factory->CreateOperator(pool). Production gluten path always
    // supplies a real pool (JNI nmmHandle decode lands a gluten::OmniMemoryManager).
    // ToOmniTaskPoolOrNull returns nullptr only when memoryManager_ is null or not
    // a gluten::OmniMemoryManager — in that case OmniTask passes nullptr down and
    // individual operator factories hit their Wave-3-deferred no-pool path.
    omniruntime::mem::OmniTaskMemoryPool* pool =
        omniruntime::ToOmniTaskPoolOrNull(memoryManager_);
    task_ = std::make_shared<OmniTask>(planFragment, std::move(queryConfig), pool);
    getOrderedNodeIds(omniPlan_, orderedNodeIds_);

    if (!omniruntime::connector::getConnector(kHiveConnectorId())) {
        omniruntime::connector::registerConnector(std::make_shared<HiveConnector>(kHiveConnectorId(), omniCfg_));
    }
    splits_.reserve(scanInfos_.size());
    if (scanNodeIds_.size() != scanInfos_.size()) {
        throw std::runtime_error("Invalid scan information.");
    }
    for (const auto& scanInfo : scanInfos_) {
        const auto& paths = scanInfo->paths;
        const auto& starts = scanInfo->starts;
        const auto& lengths = scanInfo->lengths;
        const auto& properties = scanInfo->properties;
        const auto& format = scanInfo->format;
        const auto& partitionColumns = scanInfo->partitionColumns;
        const auto& metadataColumns = scanInfo->metadataColumns;
        std::vector<std::shared_ptr<ConnectorSplit>> connectorSplits;
        connectorSplits.reserve(paths.size());
        for (int idx = 0; idx < paths.size(); idx++) {
            auto partitionColumn = partitionColumns[idx];
            auto metadataColumn = metadataColumns[idx];
            std::unordered_map<std::string, std::optional<std::string>> partitionKeys;
            ConstructPartitionColumns(partitionKeys, partitionColumn);
            std::shared_ptr<ConnectorSplit> split;
            split = std::make_shared<HiveConnectorSplit>(
                kHiveConnectorId(),
                paths[idx],
                format,
                starts[idx],
                lengths[idx],
                partitionKeys,
                scanInfo->customSplitInfo,
                nullptr,
                std::unordered_map<std::string, std::string>(),
                std::unordered_map<std::string, std::string>(),
                0,
                true,
                std::unordered_map<std::string, std::string>(),
                properties[idx]);
            connectorSplits.emplace_back(split);
        }
        std::vector<Split> scanSplits;
        scanSplits.reserve(connectorSplits.size());
        for (const auto& connectorSplit : connectorSplits) {
            auto splitCopy = connectorSplit;
            int32_t groupId = -1;
            scanSplits.emplace_back(Split(std::move(splitCopy), groupId));
        }
        splits_.emplace_back(scanSplits);
    }
}

void WholeStageResultIterator::getOrderedNodeIds(const std::shared_ptr<const PlanNode>& planNode,
                                                 std::vector<PlanNodeId>& nodeIds)
{
    const auto& sourceNodes = planNode->Sources();
    for (const auto& sourceNode : sourceNodes) {
        // Post-order traversal.
        getOrderedNodeIds(sourceNode, nodeIds);
    }
    nodeIds.emplace_back(planNode->Id());
}

void WholeStageResultIterator::ConstructPartitionColumns(
    std::unordered_map<std::string, std::optional<std::string>>& partitionKeys,
    const std::unordered_map<std::string, std::string>& map)
{
    for (const auto& partitionColumn : map) {
        auto key = partitionColumn.first;
        const auto value = partitionColumn.second;
        if (value == kHiveDefaultPartition) {
            partitionKeys[key] = std::nullopt;
        } else {
            partitionKeys[key] = value;
        }
    }
}

void WholeStageResultIterator::TryAddSplitsToTask()
{
    if (noMoreSplits_) {
        return;
    }
    for (int idx = 0; idx < scanNodeIds_.size(); idx++) {
        for (auto& split : splits_[idx]) {
            task_->addSplit(scanNodeIds_[idx], std::move(split));
        }
        task_->noMoreSplits(scanNodeIds_[idx]);
    }
    noMoreSplits_ = true;
}


VectorBatch *WholeStageResultIterator::Next()
{
    // Per-task pool TLS install removed. Native
    // operator allocations driven by task_->Next() route via pool-bound
    // allocators carried in the ExecutionContext / Buffer.pool_ members
    // (Plans 02.1-01 / 02.1-02). The listener chain (AddMemory ->
    // allocationChanged -> Spark TMM reserve) still fires correctly because
    // pool_->AddMemory() is called directly from the pool-bound Allocator hot
    // path — no thread-local marker required.

    TryAddSplitsToTask();
    VectorBatch *vectorBatch = nullptr;
    while (true) {
        auto future = OmniFuture::makeEmpty();
        auto out = task_->Next(&future);
        if (!future.valid()) {
            // Not need to wait. Break.
            vectorBatch = out;
            break;
        }
        // Omni suggested to wait.
        // This might be because another thread (e.g., background io thread) is spilling the task.
        OMNI_CHECK(out == nullptr, "Expected to wait but still got non-null output from Omni task");
        future.wait();
    }
    if (vectorBatch == nullptr) {
        return nullptr;
    }
    uint64_t numRows = vectorBatch->GetRowCount();
    if (numRows == 0) {
        return nullptr;
    }
    return vectorBatch;
}

std::unordered_map<std::string, std::string> WholeStageResultIterator::GetQueryContextConf(
    const std::string &spillDir) const
{
    std::unordered_map<std::string, std::string> configs = {};
    configs[config::QueryConfig::kStringViewAuditMode] = omniCfg_->Get<std::string>(
        "spark.gluten.sql.columnar.backend.omni.stringViewAudit.mode", "off");
    const auto getSpillMemoryFraction = [this](const std::string &key) {
        const config::ConfigBase::Entry<std::string> entry(key, "0.9", config::ToString<std::string>,
            [](const std::string &, const std::string &value) { return value; });
        return omniCfg_->Get(entry);
    };

    try {
        if (omniCfg_->ValueExists(kDefaultSessionTimezone)) {
            configs[config::QueryConfig::kSessionTimezone] = omniCfg_->Get<std::string>(kDefaultSessionTimezone, "");
        }
        if (omniCfg_->ValueExists(kSessionTimezone)) {
            configs[config::QueryConfig::kSessionTimezone] = omniCfg_->Get<std::string>(kSessionTimezone, "");
        }
        // Adjust timestamp according to the above configured session timezone.
        configs[config::QueryConfig::kAdjustTimestampToTimezone] = "true";
        configs[config::QueryConfig::KSpillDir] = spillDir;
        if (spillStrategy_ == "none") {
            configs[config::QueryConfig::kSpillEnabled] = "false";
        } else {
            configs[config::QueryConfig::kSpillEnabled] = "true";
        }
        configs[config::QueryConfig::kAggregationSpillEnabled] = BoolToString(
            omniCfg_->Get<bool>(kAggregationSpillEnabled, true));
        // Fraction in (0, 1], default 0.9. Join spill reads this same key; do not inject a percent.
        configs[config::QueryConfig::kMemFraction] = getSpillMemoryFraction(kMemFraction);
        // Hash-join spill is driven from the Spark conf
        // (spark.gluten.sql.columnar.backend.omni.joinSpillEnabled); fork default is ON so
        // the join spill path is exercised unless a job explicitly disables it. The master
        // gate (kSpillEnabled) comes from spillStrategy != "none" above.
        configs[config::QueryConfig::kJoinSpillEnabled] = BoolToString(
            omniCfg_->Get<bool>(kJoinSpillEnabled, true));
        configs[config::QueryConfig::kJoinSpillHandoffEnabled] = BoolToString(
            omniCfg_->Get<bool>(kJoinSpillHandoffEnabled, true));
        configs[config::QueryConfig::kPassiveReclaimEnabled] = BoolToString(
            omniCfg_->Get<bool>(kPassiveReclaimEnabled, true));
        configs[config::QueryConfig::kForceBuildGroupSpillAfterNoMoreInput] =
            BoolToString(omniCfg_->Get<bool>(kForceBuildGroupSpillAfterNoMoreInput, false));
        configs[config::QueryConfig::kOrderBySpillEnabled] = BoolToString(omniCfg_->Get<bool>(kOrderBySpillEnabled,
            true));
        configs[config::QueryConfig::kMaxSpillLevel] = std::to_string(omniCfg_->Get<int32_t>(kMaxSpillLevel, 4));
        configs[config::QueryConfig::kMaxSpillFileSize] = std::to_string(
            omniCfg_->Get<uint64_t>(kMaxSpillFileSize, 1L * 1024 * 1024 * 1024));
        configs[config::QueryConfig::kMaxSpillBytes] = std::to_string(omniCfg_->Get<uint64_t>(kMaxSpillBytes,
            107374182400LL));
        configs[config::QueryConfig::kSpillStartPartitionBit] = std::to_string(
            omniCfg_->Get<int32_t>(kSpillStartPartitionBit, 29));
        configs[config::QueryConfig::kSpillNumPartitionBits] = std::to_string(
            omniCfg_->Get<int32_t>(kSpillPartitionBits, kSpillPartitionBitsDefault));
        configs[config::QueryConfig::kSpillableReservationGrowthPct] = std::to_string(
            omniCfg_->Get<int32_t>(kSpillableReservationGrowthPct, 25));
        configs[config::QueryConfig::kSpillPrefixSortEnabled] = omniCfg_->Get<std::string>(kSpillPrefixSortEnabled,
            "false");
        configs[config::QueryConfig::KSpillHashAggRowThreshold] = std::to_string(
            omniCfg_->Get<int32_t>(KSpillHashAggRowThreshold, INT32_MAX));
        configs[config::QueryConfig::KSpillSortRowThreshold] = std::to_string(
            omniCfg_->Get<int32_t>(KSpillSortRowThreshold, INT32_MAX));
        configs[config::QueryConfig::KColumnarSpillMemThreshold] =
            getSpillMemoryFraction(KColumnarSpillMemThreshold);
        configs[config::QueryConfig::KColumnarSpillWriteBufferSize] = std::to_string(
            omniCfg_->Get<uint64_t>(KColumnarSpillWriteBufferSize, 4121440L));
        configs[config::QueryConfig::KColumnarSpillDirDiskReserveSize] = std::to_string(
            omniCfg_->Get<uint64_t>(KColumnarSpillDirDiskReserveSize, 10737418240L));
        configs[config::QueryConfig::KColumnarSpillEnableCompress] = BoolToString(
            omniCfg_->Get<bool>(KColumnarSpillEnableCompress, false));
        configs[config::QueryConfig::KEnableAdaptivePartialAggregation] = omniCfg_->Get<std::string>(
            KEnableAdaptivePartialAggregation, "true");
        // Gap fix: this session conf was previously only threaded through to the shuffle
        // partition-hash Projection's own OperatorConfig (OmniShuffleUtil.scala); every other
        // operator in the main whole-stage plan (Filter/Project/HashAggregate/...) built its
        // ExpressionEvaluator with preferVectorization defaulted to false, so
        // useCodegen = !(false && X) && isSupportCodegen == isSupportCodegen -- codegen ran
        // whenever it was merely capable of it, regardless of this flag. Wire it here so every
        // native operator's QueryConfig sees the session's actual choice.
        configs[config::QueryConfig::KPreferVectorizationExpression] = BoolToString(
            omniCfg_->Get<bool>(KPreferVectorizationExpression, false));
        configs[config::QueryConfig::KBuildHashTableOncePerExecutor] = omniCfg_->Get<std::string>(
            kBuildHashTableOncePerExecutor, "false");
        configs[config::QueryConfig::KBroadcastParallelBuildEnabled] = BoolToString(
            omniCfg_->Get<bool>(kBroadcastParallelBuildEnabled, false));
        configs[config::QueryConfig::KMinTableRowsForParallelJoinBuild] = std::to_string(
            omniCfg_->Get<int32_t>(kMinTableRowsForParallelJoinBuild, 1000));
        configs[config::QueryConfig::KBroadcastParallelBuildTargetBytesPerThread] = std::to_string(
            omniCfg_->Get<uint64_t>(kBroadcastParallelBuildTargetBytesPerThread, 16UL << 20));
        configs[config::QueryConfig::KAdaptivePartialAggregationMinRows] = std::to_string(
            omniCfg_->Get<int32_t>(KAdaptivePartialAggregationMinRows, 500000));
        configs[config::QueryConfig::KAdaptivePartialAggregationRatio] = std::to_string(
            omniCfg_->Get<double>(KAdaptivePartialAggregationRatio, 0.8));
        {
            // Cap an adaptive partial aggregation at a fraction of the task's off-heap
            // share and flush it downstream when full (Velox maxPartialAggregationMemory),
            // instead of growing it until Spark denies the next block and spilling the
            // whole table. The task share is offHeap / task slots, set by GlutenPlugin.
            const int64_t taskOffHeap = omniCfg_->Get<int64_t>(kSparkTaskOffHeapMemory, 0);
            const double ratio = omniCfg_->Get<double>(KMaxPartialAggregationMemoryRatio, 0.1);
            const double extendedRatio = omniCfg_->Get<double>(KMaxExtendedPartialAggregationMemoryRatio, 0.15);
            const int64_t cap = taskOffHeap > 0 && ratio > 0 ? static_cast<int64_t>(taskOffHeap * ratio) : 0;
            const int64_t extendedCap =
                taskOffHeap > 0 && extendedRatio > 0 ? static_cast<int64_t>(taskOffHeap * extendedRatio) : 0;
            configs[config::QueryConfig::KMaxPartialAggregationMemory] = std::to_string(cap);
            configs[config::QueryConfig::KMaxExtendedPartialAggregationMemory] =
                std::to_string(std::max(cap, extendedCap));
            if (omniruntime::telemetry::IsReclaimVerboseEnabled()) {
                std::fprintf(stderr,
                    "[OMNI-HASHAGG] event=partial_flush_config task_offheap=%ld ratio=%.4f extended_ratio=%.4f cap=%ld extended_cap=%ld\n",
                    static_cast<long>(taskOffHeap), ratio, extendedRatio, static_cast<long>(cap),
                    static_cast<long>(std::max(cap, extendedCap)));
            }
        }
        configs[config::QueryConfig::KPreferVectorizationExpression] = BoolToString(
            omniCfg_->Get<bool>(KPreferVectorizationExpression, false));
        configs[config::QueryConfig::kPdqSortEnabled] = BoolToString(omniCfg_->Get<bool>(kPdqSortEnabled, false));
        configs[config::QueryConfig::kInplacePdqSortEnabled] = BoolToString(
            omniCfg_->Get<bool>(kInplacePdqSortEnabled, false));
        configs[config::QueryConfig::kTimSortEnabled] = BoolToString(omniCfg_->Get<bool>(kTimSortEnabled, false));
        configs[config::QueryConfig::KStringViewRuntimeValidationEnabled] = BoolToString(
            omniCfg_->Get<bool>(kOmniStringViewRuntimeValidationEnabled, false));
        configs[config::QueryConfig::KMaxBatchSize] = std::to_string(
            omniCfg_->Get<uint64_t>(kSparkBatchSize, 4096));
        {
            bool dfp = omniCfg_->Get<bool>(kDynamicFilterPushdownEnabled, false);
            if (!dfp) {
                dfp = omniCfg_->Get<bool>(config::QueryConfig::kDynamicFilterPushdownEnabled, false);
            }
            configs[config::QueryConfig::kDynamicFilterPushdownEnabled] = BoolToString(dfp);
            if (dfp) {
                configs[config::QueryConfig::kDynamicFilterPushdownEnabledSpark] = "true";
            }
        }
        if (omniCfg_->ValueExists(config::QueryConfig::kSparkPartitionId)) {
            configs[config::QueryConfig::kSparkPartitionId] =
                omniCfg_->Get<std::string>(config::QueryConfig::kSparkPartitionId, "0");
        }
        if (omniCfg_->Get<bool>(kSparkShuffleSpillCompress, true)) {
            configs[config::QueryConfig::kSpillCompressionKind] = omniCfg_->Get<std::string>(kSpillCompressionKind,
                omniCfg_->Get<std::string>(kCompressionKind, "lz4"));
        } else {
            configs[config::QueryConfig::kSpillCompressionKind] = "none";
        }
    } catch (const std::invalid_argument &err) {
        const std::string errDetails = err.what();
        throw std::runtime_error("Invalid conf arg: " + errDetails);
    }
    return configs;
}

void WholeStageResultIterator::CollectMetrics()
{
    if (metrics_) {
        // The metrics has already been created.
        LogsWarn("The metrics has already been created.");
        return;
    }
    const auto& taskStats = task_->GetTaskStats();
    if (taskStats.executionStartTimeMs == 0) {
        LogsWarn("Skip collect task metrics since task did not call next().");
        return;
    }
    auto planStats = omniruntime::compute::ToPlanStats(taskStats);
    int statsNum = 0;
    for (size_t idx = 0; idx < orderedNodeIds_.size(); idx++) {
        const auto& nodeId = orderedNodeIds_[idx];
        if (planStats.find(nodeId) == planStats.end()) {
            if (omittedNodeIds_.find(nodeId) == omittedNodeIds_.end()) {
                LogsWarn("Not found node id: %d", nodeId);
                throw std::runtime_error("Node id cannot be found in plan status.");
            }
            // Special handing for Filter over Project case. Filter metrics areomitted.
            statsNum += 1;
            continue;
        }
        statsNum += planStats.at(nodeId).operatorStats.size();
    }
    LogsDebug("planStats size: %d, statsNum is %d.", planStats.size(), statsNum);
    metrics_ = std::make_unique<omniruntime::OmniMetrics>(statsNum);
    int metricIndex = 0;
    for (size_t idx = 0; idx < orderedNodeIds_.size(); idx++) {
        const auto& nodeId = orderedNodeIds_[idx];
        if (planStats.find(nodeId) == planStats.end()) {
            metrics_->get(omniruntime::OmniMetrics::kOutputRows)[metricIndex] = 0;
            metrics_->get(omniruntime::OmniMetrics::kNumOutputVecBatches)[metricIndex] = 0;
            metrics_->get(omniruntime::OmniMetrics::kOutputBytes)[metricIndex] = 0;
            metrics_->get(omniruntime::OmniMetrics::kNumInputVecBatches)[metricIndex] = 0;
            metricIndex += 1;
            LogsWarn("no nodeId %d in planState and continue.", nodeId);
            continue;
        }
        const auto& stats = planStats.at(nodeId);
        buildMetricsForNative(stats, metricIndex);
    }
}

void WholeStageResultIterator::buildMetricsForNative(
    const omniruntime::compute::PlanNodeStats& stats, int& metricIndex)
{
    for (const auto& entry : stats.operatorStats) {
        const auto& second = entry.second;
        metrics_->get(omniruntime::OmniMetrics::kInputRows)[metricIndex] = second->inputRows;
        metrics_->get(omniruntime::OmniMetrics::kNumInputVecBatches)[metricIndex] = second->numInputVecBatches;
        metrics_->get(omniruntime::OmniMetrics::kInputBytes)[metricIndex] = second->inputBytes;

        metrics_->get(omniruntime::OmniMetrics::kRawInputRows)[metricIndex] = second->rawInputRows;
        metrics_->get(omniruntime::OmniMetrics::kRawInputBytes)[metricIndex] = 0;

        metrics_->get(omniruntime::OmniMetrics::kOutputRows)[metricIndex] = second->outputRows;
        metrics_->get(omniruntime::OmniMetrics::kNumOutputVecBatches)[metricIndex] = second->numOutputVecBatches;
        metrics_->get(omniruntime::OmniMetrics::kOutputBytes)[metricIndex] = second->outputBytes;

        metrics_->get(omniruntime::OmniMetrics::kSpilledBytes)[metricIndex] = second->spilledBytes;
        metrics_->get(omniruntime::OmniMetrics::kUbBorrowedBytes)[metricIndex] = second->ubBorrowedBytes;
        metrics_->get(omniruntime::OmniMetrics::kUbBeforeReclaimBytes)[metricIndex] = second->ubBeforeReclaimBytes;
        metrics_->get(omniruntime::OmniMetrics::kSpilledRows)[metricIndex] = second->spilledRows;
        metrics_->get(omniruntime::OmniMetrics::kSpilledPartitions)[metricIndex] = second->spilledPartitions;
        metrics_->get(omniruntime::OmniMetrics::kCpuCount)[metricIndex] = second->cpuWallTiming.count;
        metrics_->get(omniruntime::OmniMetrics::kSpilledFiles)[metricIndex] = second->spilledFiles;
        if ((second->spilledBytes > 0 || second->spilledFiles > 0) &&
            omniruntime::telemetry::IsReclaimSuccessTelemetryEnabled()) {
            std::fprintf(stderr,
                "[OMNI-METRICS] event=spill_snapshot index=%d operator=%s files=%u bytes=%lu rows=%lu\n",
                metricIndex, entry.first.c_str(), second->spilledFiles,
                static_cast<unsigned long>(second->spilledBytes),
                static_cast<unsigned long>(second->spilledRows));
        }
        metrics_->get(omniruntime::OmniMetrics::kScanTime)[metricIndex] =
            static_cast<long>(second->totalScanWallNanos);
        metrics_->get(omniruntime::OmniMetrics::kAddInputTime)[metricIndex] = second->addInputTime.cpuNanos;
        metrics_->get(omniruntime::OmniMetrics::kGetOutputTime)[metricIndex] = second->getOutputTime.cpuNanos;
        metrics_->get(omniruntime::OmniMetrics::kAddInputCpuCount)[metricIndex] = second->addInputTime.count;
        metrics_->get(omniruntime::OmniMetrics::kGetOutputCpuCount)[metricIndex] = second->getOutputTime.count;

        metrics_->get(omniruntime::OmniMetrics::kBuildInputRows)[metricIndex] = second->buildInputRows;
        metrics_->get(omniruntime::OmniMetrics::kBuildNumInputVecBatches)[metricIndex] =
            second->buildNumInputVecBatches;
        metrics_->get(omniruntime::OmniMetrics::kBuildAddInputTime)[metricIndex] = second->buildAddInputTime.cpuNanos;
        metrics_->get(omniruntime::OmniMetrics::kBuildGetOutputTime)[metricIndex] = second->buildGetOutputTime.cpuNanos;

        metrics_->get(omniruntime::OmniMetrics::kLookupInputRows)[metricIndex] = second->lookupInputRows;
        metrics_->get(omniruntime::OmniMetrics::kLookupNumInputVecBatches)[metricIndex] =
            second->lookupNumInputVecBatches;
        metrics_->get(omniruntime::OmniMetrics::kLookupOutputRows)[metricIndex] = second->lookupOutputRows;
        metrics_->get(omniruntime::OmniMetrics::kLookupNumOutputVecBatches)[metricIndex] =
            second->lookupNumOutputVecBatches;
        metrics_->get(omniruntime::OmniMetrics::kLookupAddInputTime)[metricIndex] =
            second->lookupAddInputTime.cpuNanos;
        metrics_->get(omniruntime::OmniMetrics::kLookupGetOutputTime)[metricIndex] =
            second->lookupGetOutputTime.cpuNanos;
        metricIndex += 1;
    }
}
}
