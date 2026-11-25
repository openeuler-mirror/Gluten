/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#pragma once

#include <optional>
#include <string>
#include <tuple>
#include <utility>
#include "SubstraitParser.h"
#include "SubstraitToOmniExpr.h"
#include "compute/ResultIterator.h"
#include "plannode/RowVectorStream.h"
#include "plannode/planNode.h"
#include "operator/window/window_frame.h"

#include "connectors/Connector.h"
#include "connectors/hive/TableHandle.h"
#include "type/data_type.h"
#include "type/data_types.h"
#include "codegen/Options.h"
#include "connectors/hive/FileProperties.h"
#include "type/Subfield.h"

using HiveColumnHandle = omniruntime::connector::hive::HiveColumnHandle;
using ColumnHandle = omniruntime::connector::ColumnHandle;
using ColumnParseParameters = omniruntime::connector::hive::HiveColumnHandle::ColumnParseParameters;
using TableScanNode = omniruntime::TableScanNode;
using DataTypes = omniruntime::type::DataTypes;
using FileFormat = omniruntime::codegen::FileFormat;
using FileProperties = omniruntime::FileProperties;

namespace omniruntime {

struct SplitInfo {
    /// Whether the split comes from arrow array stream node.
    bool isStream = false;

    /// The Partition index.
    u_int32_t partitionIndex;

    /// The partition columns associated with partitioned table.
    std::vector<std::unordered_map<std::string, std::string>> partitionColumns;

    /// The metadata columns associated with partitioned table.
    std::vector<std::unordered_map<std::string, std::string>> metadataColumns;

    /// The file paths to be scanned.
    std::vector<std::string> paths;

    /// The file starts in the scan.
    std::vector<uint64_t> starts;

    /// The lengths to be scanned.
    std::vector<uint64_t> lengths;

    /// The file format of the files to be scanned.
    FileFormat format;

    /// Backend-normalized split properties, for example Text source and codec options.
    std::unordered_map<std::string, std::string> customSplitInfo;

    /// Full non-partition file schema. LazySimple text needs this to preserve field ordinals
    /// when the Spark plan projects only a subset of columns.
    type::RowTypePtr fileSchema;

    /// The file sizes and modification times of the files to be scanned.
    std::vector<std::optional<FileProperties>> properties;

    /// Make SplitInfo polymorphic
    virtual ~SplitInfo() = default;
};

enum class IcebergDeleteContent {
    kPositionDeletes,
    kEqualityDeletes,
    kData
};

struct IcebergDeleteFileInfo {
    IcebergDeleteContent content;
    FileFormat format;
    std::string path;
    uint64_t recordCount;
    uint64_t fileSize;

    IcebergDeleteFileInfo(
        IcebergDeleteContent content,
        FileFormat format,
        std::string path,
        uint64_t recordCount,
        uint64_t fileSize)
        : content(content),
          format(format),
          path(std::move(path)),
          recordCount(recordCount),
          fileSize(fileSize)
    {}
};

struct IcebergSplitInfo : SplitInfo {
    std::vector<std::vector<IcebergDeleteFileInfo>> deleteFilesVec;

    explicit IcebergSplitInfo(const SplitInfo& splitInfo) : SplitInfo(splitInfo)
    {
        deleteFilesVec.reserve(splitInfo.paths.size());
    }
};
/// This class is used to convert the Substrait plan into Omni plan.
using SortWithExprTuple =
	std::tuple<std::vector<TypedExprPtr>, std::vector<int32_t>, std::vector<int32_t>>;
class SubstraitToOmniPlanConverter {
public:
    SubstraitToOmniPlanConverter(const std::unordered_map<std::string, std::string> &confMap = {},
        const std::optional<std::string> writeFilesTempPath = std::nullopt, bool validationMode = false)
        : confMap(confMap), writeFilesTempPath(writeFilesTempPath), validationMode(validationMode)
    {}

    /// Used to convert Substrait WriteRel into Omni PlanNode.
    PlanNodePtr ToOmniPlan(const ::substrait::WriteRel &writeRel);

    /// Used to convert Substrait ExpandRel into Omni PlanNode.
    PlanNodePtr ToOmniPlan(const ::substrait::ExpandRel &expandRel);

    /// Used to convert Substrait WindowRel into Omni PlanNode.
    PlanNodePtr ToOmniPlan(const ::substrait::WindowRel &windowRel);

    /// Used to convert Substrait WindowGroupLimitRel into Omni PlanNode.
    PlanNodePtr ToOmniPlan(const ::substrait::WindowGroupLimitRel &WindowGroupLimitRel);

    /// Used to convert Substrait SetRel into Omni PlanNode.
    PlanNodePtr ToOmniPlan(const ::substrait::SetRel &setRel);

    /// Used to convert Substrait JoinRel into Omni PlanNode.
    PlanNodePtr ToOmniPlan(const ::substrait::JoinRel &joinRel);

    /// Used to convert Substrait CrossRel into Omni PlanNode.
    PlanNodePtr ToOmniPlan(const ::substrait::CrossRel &crossRel);

    /// Create CascadingJoinNode for multi-table joins without intermediate results.
    /// This method traverses nested JoinRel structure to collect all build nodes
    /// and creates a single CascadingJoinNode that executes all joins in one pass.
    ///
    /// @param joinRel The outermost JoinRel in the cascading chain
    /// @param cascadeLevels Expected number of cascade levels from extension parameter
    /// @return CascadingJoinNode containing all build nodes and join information
    PlanNodePtr CreateCascadingJoinNode(
        const ::substrait::JoinRel &joinRel,
        int32_t cascadeLevels);

    /// Used to convert Substrait AggregateRel into Omni PlanNode.
    PlanNodePtr ToOmniPlan(const ::substrait::AggregateRel &aggRel);

    /// Convert Substrait ProjectRel into Omni PlanNode.
    PlanNodePtr ToOmniPlan(const ::substrait::ProjectRel &projectRel);

    /// Convert Substrait FilterRel into Omni PlanNode.
    PlanNodePtr ToOmniPlan(const ::substrait::FilterRel &filterRel);

    /// Convert Substrait FetchRel into Omni LimitNode.
    PlanNodePtr ToOmniPlan(const ::substrait::FetchRel &fetchRel);

    /// Convert Substrait TopNRel into Omni TopNNode.
    PlanNodePtr ToOmniPlan(const ::substrait::TopNRel &topNRel);

    /// Convert Substrait ReadRel into Omni Values Node.
    PlanNodePtr ToOmniPlan(const ::substrait::ReadRel &readRel, const DataTypesPtr &type);

    /// Convert Substrait SortRel into Omni OrderByNode.
    PlanNodePtr ToOmniPlan(const ::substrait::SortRel &sortRel);

    /// Convert Substrait ReadRel into Omni PlanNode.
    /// Index: the index of the partition this item belongs to.
    /// Starts: the start positions in byte to read from the items.
    /// Lengths: the lengths in byte to read from the items.
    /// FileProperties: the file sizes and modification times of the files to be scanned.
    PlanNodePtr ToOmniPlan(const ::substrait::ReadRel &sRead);

    PlanNodePtr ConstructValueStreamNode(const ::substrait::ReadRel &sRead, int32_t streamIdx);

    /// Used by CascadingJoin to construct a ValueStreamNode without changing
    /// the existing ConstructValueStreamNode behavior.
    PlanNodePtr ConstructValueStreamNode(
        const ::substrait::ReadRel &sRead,
        int32_t streamIdx,
        bool isCascading);

    /// Used to convert Substrait Rel into Omni PlanNode.
    PlanNodePtr ToOmniPlan(const ::substrait::Rel &sRel);

    /// Used to convert Substrait RelRoot into Omni PlanNode.
    PlanNodePtr ToOmniPlan(const ::substrait::RelRoot &sRoot);

    /// Used to convert Substrait Plan into Omni PlanNode.
    PlanNodePtr ToOmniPlan(const ::substrait::Plan &substraitPlan);

    /// Used to convert Substrait GenerateRel into Velox PlanNode.
    PlanNodePtr ToOmniPlan(const ::substrait::GenerateRel &generateRel);

    // return the raw ptr of ExprConverter
    SubstraitOmniExprConverter *GetExprConverter() { return this->exprConverter.get(); }

    /// Used to construct the function map between the index
    /// and the Substrait function name. Initialize the expression
    /// converter based on the constructed function map.
    void ConstructFunctionMap(const ::substrait::Plan &substraitPlan);

    /// Will return the function map used by this plan converter.
    const std::unordered_map<uint64_t, std::string> &GetFunctionMap() const { return this->functionMap; }

    /// Used to insert certain plan node as input. The plan node
    /// id will start from the setted one.
    void InsertInputNode(uint64_t inputIdx, const std::shared_ptr<const PlanNode> &inputNode, int planNodeId)
    {
        this->inputNodesMap[inputIdx] = inputNode;
        this->planNodeId = planNodeId;
    }

    void setInputIters(std::vector<std::shared_ptr<ResultIterator>> inputIters)
    {
        this->inputIters = std::move(inputIters);
    }

    /// Used to check if ReadRel specifies an input of stream.
    /// If yes, the index of input stream will be returned.
    /// If not, -1 will be returned.
    int32_t GetStreamIndex(const ::substrait::ReadRel &sRel);

    /// Used to find the function specification in the constructed function map.
    std::string FindFuncSpec(uint64_t id);

    /// Extract join keys from joinExpression.
    /// joinExpression is a boolean condition that describes whether each record
    /// from the left set “match” the record from the right set. The condition
    /// must only include the following operations: AND, ==, field references.
    /// Field references correspond to the direct output order of the data.
    void ExtractJoinKeys(const ::substrait::Expression &joinExpression,
        std::vector<const ::substrait::Expression *> &leftExprs,
        std::vector<const ::substrait::Expression *> &rightExprs);

     /// Get aggregation step from AggregateRel.
     /// If returned Partial, it means the aggregate generated can leveraging flushing and abandoning like
     /// what streaming pre-aggregation can do in MPP databases.
     AggregationNode::Step toAggregationStep(const ::substrait::AggregateRel& sAgg);

    /// Get aggregation function step for AggregateFunction.
    /// The returned step value will be used to decide which Omni aggregate function or companion function
    /// is used for the actual data processing.
    static AggregationNode::Step ToAggregationFunctionStep(const ::substrait::AggregateFunction &sAggFuc);

    //
    // /// We use companion functions if the aggregate is not single.
    // std::string toAggregationFunctionName(const std::string& baseName, const AggregationNode::Step& step);

    /// Helper Function to convert Substrait sortField to Omni sortingKeys and
    /// sortingOrders.
    /// Note that, this method would deduplicate the sorting keys which have the same field name.
    std::tuple<std::vector<int32_t>, std::vector<int32_t>, std::vector<int32_t>> ProcessSortField(
        const ::google::protobuf::RepeatedPtrField<::substrait::SortField> &sortField, const DataTypesPtr &inputType);

    SortWithExprTuple ProcessSortFieldWithExpr(
        const ::google::protobuf::RepeatedPtrField<::substrait::SortField> &sortFields, const DataTypesPtr &inputType);

    std::vector<TypedExprPtr> ProcessExtensionProjectNode(
        const ::substrait::extensions::AdvancedExtension &extension, const DataTypesPtr &inputType);

    const std::unordered_map<PlanNodeId, std::shared_ptr<SplitInfo>>& splitInfos() const
    {
        return splitInfoMap_;
    }

    void setSplitInfos(std::vector<std::shared_ptr<SplitInfo>> splitInfos)
    {
        splitInfos_ = splitInfos;
    }
private:
    /// Integrate Substrait emit feature. Here a given 'substrait::RelCommon'
    /// is passed and check if emit is defined for this relation. Basically a
    /// ProjectNode is added on top of 'noEmitNode' to represent output order
    /// specified in 'relCommon::emit'. Return 'noEmitNode' as is
    /// if output order is 'kDriect'.
    PlanNodePtr ProcessEmit(const ::substrait::RelCommon &relCommon, const PlanNodePtr &noEmitNode);

    /// Convert one CascadingJoin input subtree. Unary nodes such as ProjectRel/FilterRel
    /// are preserved; only the terminal stream ReadRel uses the Cascading ValueStream overload.
    PlanNodePtr ToOmniPlanCascadingInput(const ::substrait::Rel &rel);

    /// Check the Substrait type extension only has one unknown extension.
    static bool CheckTypeExtension(const ::substrait::Plan &substraitPlan);

    /// Returns unique ID to use for plan node. Produces sequential numbers
    /// starting from zero.
    std::string NextPlanNodeId();

    // /// Used to convert AggregateRel into Omni plan node.
    // /// The output of child node will be used as the input of Aggregation.
    // std::shared_ptr<const PlanNode> toOmniAgg(
    //     const ::substrait::AggregateRel& sAgg,
    //     const std::shared_ptr<const PlanNode>& childNode,
    //     const AggregationNode::Step& aggStep);

    /// Helper function to convert the input of Substrait Rel to Omni Node.
    template <typename T>
    PlanNodePtr ConvertSingleInput(T rel)
    {
        OMNI_CHECK(rel.has_input(), "Child Rel is expected here.");
        return ToOmniPlan(rel.input());
    }

    const WindowFrameInfo createWindowFrameInfo(
        const ::substrait::Expression_WindowFunction_Bound& lower_bound,
        const ::substrait::Expression_WindowFunction_Bound& upper_bound,
        const ::substrait::WindowType& type);

    /// The unique identification for each PlanNode.
    int planNodeId = 0;

    /// The map storing the relations between the function id and the function
    /// name. Will be constructed based on the Substrait representation.
    std::unordered_map<uint64_t, std::string> functionMap;

    // /// The map storing the split stats for each PlanNode.
    std::unordered_map<PlanNodeId, std::shared_ptr<SplitInfo>> splitInfoMap_;
    //
    // std::function<PlanNodePtr(std::string, memory::MemoryPool*, int32_t, RowTypePtr)> valueStreamNodeFactory_;
    //
    std::vector<std::shared_ptr<ResultIterator>> inputIters;

    /// The map storing the pre-built plan nodes which can be accessed through
    /// index. This map is only used when the computation of a Substrait plan
    /// depends on other input nodes.
    std::unordered_map<uint64_t, std::shared_ptr<const PlanNode>> inputNodesMap;

    int32_t splitInfoIdx_{0};
    std::vector<std::shared_ptr<SplitInfo>> splitInfos_;

    /// The Expression converter used to convert Substrait representations into
    /// Omni expressions.
    std::unique_ptr<SubstraitOmniExprConverter> exprConverter;
    //
    // /// Memory pool.
    // memory::MemoryPool* pool_;

    /// A map of custom configs.
    std::unordered_map<std::string, std::string> confMap;

    /// The temporary path used to write files.
    std::optional<std::string> writeFilesTempPath;

    /// A flag used to specify validation.
    bool validationMode = false;

    /// True only while converting a CascadingJoin probe/build input subtree.
    bool cascadingInputMode = false;
};

/// Helper function to check if a JoinRel is part of a cascading join chain.
/// @param joinRel The JoinRel to check
/// @return true if the JoinRel has isCascading=1 in its extension, false otherwise
bool IsCascadingJoinRel(const ::substrait::JoinRel& joinRel);

} // namespace omniruntime
