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
package org.apache.gluten.backendsapi.omni

import org.apache.gluten.backendsapi.RuleApi
import org.apache.gluten.columnarbatch.OmniBatch
import org.apache.gluten.config.GlutenConfig
import org.apache.gluten.execution.RewriteOmniCacheScan
import org.apache.gluten.extension.columnar._
import org.apache.gluten.extension.columnar.MiscColumnarRules.{RemoveGlutenTableCacheColumnarToRow, RemoveTopmostColumnarToRow}
import org.apache.gluten.extension.columnar.V2WritePostRule
import org.apache.gluten.extension.columnar.heuristic.{ExpandFallbackPolicy, HeuristicTransform}
import org.apache.gluten.extension.columnar.offload.{OffloadExchange, OffloadJoin, OffloadOthers, OffloadWrite}
import org.apache.gluten.extension.columnar.rewrite._
import org.apache.gluten.extension.columnar.transition.{InsertTransitions, RemoveTransitions}
import org.apache.gluten.extension.columnar.validator.{Validator, Validators}
import org.apache.gluten.extension.injector.{Injector, SparkInjector}
import org.apache.gluten.extension.injector.GlutenInjector.{LegacyInjector, RasInjector}
import org.apache.gluten.extension.{OmniAggregateRepeatedExpressionRewriteRule, OmniHLLRewriteRule, RewriteAQEShuffleRead}
import org.apache.gluten.extension.{OmniPartialProjectRule, OmniSimplifyConstantArraySize}
import org.apache.gluten.extension.OmniEarlyBroadcastJoin
import org.apache.gluten.extension.OmniRemoveSingleRowSumAggregate
import org.apache.gluten.extension.OmniSimplifyUnsignedIntJoinKeys
import org.apache.spark.sql.catalyst.optimizer.{CombineJoinedAggregates, DedupLeftSemiJoin, MergeSubqueryFilters, PushOrderedLimitThroughAgg, ReorderJoinEnhances, RewriteSelfJoinInInPredicate, RollupOptimization, ShuffleJoinStrategy, RewriteTopNSort, CombineWindowSort, OmniRewriteSubqueryBroadcast, CombineProject}
import org.apache.gluten.extension.{FallbackBroadcastHashJoin, FallbackBroadcastHashJoinPrepQueryStage, PushDownFilterToOmniScan, OmniRewriteCollectFuncRule, RewriteAQEShuffleRead, OmniRewriteJoin, AdaptiveHashAggregateRule, DisplaySqlInfoInUIParser}
import org.apache.gluten.sql.shims.SparkShimLoader
import org.apache.spark.sql.execution.{ColumnarCollapseTransformStages, GlutenAutoAdjustStageResourceProfile, GlutenFallbackReporter}

class OmniRuleApi extends RuleApi {

  import OmniRuleApi._

  override def injectRules(injector: Injector): Unit = {
    injectSpark(injector.spark)
    injectLegacy(injector.gluten.legacy)
    injectRas(injector.gluten.ras)
  }
}

object OmniRuleApi {
  private def injectSpark(injector: SparkInjector): Unit = {
    // Inject the regular Spark rules directly.
    injector.injectQueryStagePrepRule(OmniEarlyBroadcastJoin.apply)
    injector.injectQueryStagePrepRule(FallbackMultiCodegens.apply)
    injector.injectQueryStagePrepRule(FallbackBroadcastHashJoinPrepQueryStage.apply)
    injector.injectQueryStagePrepRule(DedupLeftSemiJoin.apply)
    injector.injectQueryStagePrepRule(s => OmniPartialProjectRule(s))
    injector.injectPlannerStrategy(_ => ShuffleJoinStrategy)
    injector.injectOptimizerRule(OmniRewriteCollectFuncRule.apply)
    injector.injectOptimizerRule(OmniHLLRewriteRule.apply)
    injector.injectOptimizerRule(OmniAggregateRepeatedExpressionRewriteRule.apply)
    injector.injectOptimizerRule(_ => OmniRemoveSingleRowSumAggregate)
    injector.injectOptimizerRule(_ => OmniSimplifyUnsignedIntJoinKeys)
//    injector.injectOptimizerRule(CollapseGetJsonObjectExpressionRule.apply)
//    injector.injectPostHocResolutionRule(ArrowConvertorRule.apply)
    injector.injectOptimizerRule(ReorderJoinEnhances.apply)
    injector.injectOptimizerRule(RewriteSelfJoinInInPredicate.apply)
    injector.injectOptimizerRule(CombineJoinedAggregates.apply)
    injector.injectOptimizerRule(MergeSubqueryFilters.apply)
    injector.injectParser { case (session, delegate) =>
      DisplaySqlInfoInUIParser.wrap(session, delegate)
    }
  }

  private def injectLegacy(injector: LegacyInjector): Unit = {
    // Legacy: Pre-transform rules.
    injector.injectPreTransform(_ => RemoveTransitions)
    injector.injectPreTransform(_ => OmniSimplifyConstantArraySize)
    injector.injectPreTransform(_ => PushDownInputFileExpression.PreOffload)
    injector.injectPreTransform(c => FallbackOnANSIMode.apply(c.session))
    injector.injectPreTransform(_ => OmniRewriteJoin())
    injector.injectPreTransform(c => FallbackMultiCodegens.apply(c.session))
    injector.injectPreTransform(c => MergeTwoPhasesHashBaseAggregate(c.session))
    injector.injectPreTransform(c => PushOrderedLimitThroughAgg(c.session))
    injector.injectPreTransform(_ => OmniRewriteSubqueryBroadcast())
    injector.injectPreTransform(_ => RewriteAQEShuffleRead())
    injector.injectPreTransform(c => FallbackBroadcastHashJoin.apply(c.session))
//    injector.injectPreTransform(c => BloomFilterMightContainJointRewriteRule.apply(c.session))
//    injector.injectPreTransform(c => ArrowScanReplaceRule.apply(c.session))
    HudiOffloadRegistry.injectPreTransformRules(injector)
    DeltaOffloadRegistry.injectPreTransformRules(injector)

    // Legacy: The legacy transform rule.
    val offloads =
      Seq(OffloadOthers(), OffloadExchange(), OffloadJoin(), OffloadWrite()) ++
        IcebergOffloadRegistry.offloads ++
        HudiOffloadRegistry.offloads ++
        DeltaOffloadRegistry.offloads
    val validatorBuilder: GlutenConfig => Validator = conf =>
      Validators.newValidator(conf, offloads)
    val rewrites =
      Seq(
        RewriteIn,
        RewriteMultiChildrenCount,
        OmniGeneratePullOutPreProject,
        PullOutPostProject,
        ProjectColumnPruning)
    injector.injectTransform(
      c =>
        DeltaOffloadRegistry.wrapTransformRule(
          HeuristicTransform.WithRewrites(validatorBuilder(c.glutenConf), rewrites, offloads)))

    // Legacy: Post-transform rules.
    DeltaOffloadRegistry.injectPostTransformRules(injector)
    injector.injectPostTransform(_ => V2WritePostRule())
    injector.injectPostTransform(_ => UnionTransformerRule())
//    injector.injectPostTransform(c => PartialProjectRule.apply(c.session))
    injector.injectPostTransform(_ => RemoveNativeWriteFilesSortAndProject())
    injector.injectPostTransform(_ => PushDownFilterToOmniScan)
    injector.injectPostTransform(_ => PushDownInputFileExpression.PostOffload)
    injector.injectPostTransform(_ => EnsureLocalSortRequirements)
    injector.injectPostTransform(_ => EliminateLocalSort)
    injector.injectPostTransform(_ => CollapseProjectExecTransformer)
    injector.injectPostTransform(c => OmniPartialProjectRule(c.session))
    injector.injectPostTransform(_ => CombineProject())
//    injector.injectPostTransform(c => FlushableHashAggregateRule.apply(c.session))
    injector.injectPostTransform(c => AdaptiveHashAggregateRule.apply(c.session))
    injector.injectPostTransform(c => InsertTransitions.create(c.outputsColumnar, OmniBatch))
    injector.injectPostTransform(_ => RewriteTopNSort())
    injector.injectPostTransform(_ => CombineWindowSort())
    // Gluten columnar: Fallback policies.
    injector.injectFallbackPolicy(
      c => ExpandFallbackPolicy(c.ac.isAdaptiveContext(), c.ac.originalPlan()))

    // Gluten columnar: Post rules.
    injector.injectPost(c => RemoveTopmostColumnarToRow(c.session, c.ac.isAdaptiveContext()))
    SparkShimLoader.getSparkShims
      .getExtendedColumnarPostRules()
      .foreach(each => injector.injectPost(c => each(c.session)))
    injector.injectPost(c => ColumnarCollapseTransformStages(c.glutenConf))

    // Gluten columnar: Final rules.
    injector.injectFinal(c => RollupOptimization.apply(c.session))
    injector.injectFinal(c => RemoveGlutenTableCacheColumnarToRow(c.session))
    injector.injectFinal(_ => RewriteOmniCacheScan)
    injector.injectFinal(c => GlutenAutoAdjustStageResourceProfile(c.glutenConf, c.session))
    injector.injectFinal(c => GlutenFallbackReporter(c.glutenConf, c.session))
    injector.injectFinal(_ => RemoveFallbackTagRule())
  }

  private def injectRas(injector: RasInjector): Unit = {
    // Gluten RAS: Pre rules.
//    injector.injectPreTransform(_ => RemoveTransitions)
//    injector.injectPreTransform(_ => PushDownInputFileExpression.PreOffload)
//    injector.injectPreTransform(c => FallbackOnANSIMode.apply(c.session))
//    injector.injectPreTransform(c => MergeTwoPhasesHashBaseAggregate(c.session))
//    injector.injectPreTransform(_ => RewriteSubqueryBroadcast())
//    injector.injectPreTransform(c => BloomFilterMightContainJointRewriteRule.apply(c.session))
//    injector.injectPreTransform(c => ArrowScanReplaceRule.apply(c.session))
//
//    // Gluten RAS: The RAS rule.
//    val validatorBuilder: GlutenConfig => Validator = conf => Validators.newValidator(conf)
//    val rewrites =
//      Seq(
//        RewriteIn,
//        RewriteMultiChildrenCount,
//        RewriteJoin,
//        PullOutPreProject,
//        PullOutPostProject,
//        ProjectColumnPruning)
//    injector.injectCoster(_ => LegacyCoster)
//    injector.injectCoster(_ => RoughCoster)
//    injector.injectCoster(_ => RoughCoster2)
//    injector.injectRasRule(_ => RemoveSort)
//    val offloads: Seq[RasOffload] = Seq(
//      RasOffload.from[Exchange](OffloadExchange()),
//      RasOffload.from[BaseJoinExec](OffloadJoin()),
//      RasOffload.from[FilterExec](OffloadOthers()),
//      RasOffload.from[ProjectExec](OffloadOthers()),
//      RasOffload.from[DataSourceV2ScanExecBase](OffloadOthers()),
//      RasOffload.from[DataSourceScanExec](OffloadOthers()),
//      RasOffload.from(HiveTableScanExecTransformer.isHiveTableScan(_))(OffloadOthers()),
//      RasOffload.from[CoalesceExec](OffloadOthers()),
//      RasOffload.from[HashAggregateExec](OffloadOthers()),
//      RasOffload.from[SortAggregateExec](OffloadOthers()),
//      RasOffload.from[ObjectHashAggregateExec](OffloadOthers()),
//      RasOffload.from[UnionExec](OffloadOthers()),
//      RasOffload.from[ExpandExec](OffloadOthers()),
//      RasOffload.from[WriteFilesExec](OffloadOthers()),
//      RasOffload.from[SortExec](OffloadOthers()),
//      RasOffload.from[TakeOrderedAndProjectExec](OffloadOthers()),
//      RasOffload.from[WindowExec](OffloadOthers()),
//      RasOffload.from(SparkShimLoader.getSparkShims.isWindowGroupLimitExec(_))(OffloadOthers()),
//      RasOffload.from[LimitExec](OffloadOthers()),
//      RasOffload.from[GenerateExec](OffloadOthers()),
//      RasOffload.from[EvalPythonExec](OffloadOthers()),
//      RasOffload.from[SampleExec](OffloadOthers())
//    )
//    offloads.foreach(
//      offload =>
//        injector.injectRasRule(
//          c => RasOffload.Rule(offload, validatorBuilder(c.glutenConf), rewrites)))
//
//    // Gluten RAS: Post rules.
//    injector.injectPostTransform(_ => RemoveTransitions)
//    injector.injectPostTransform(_ => UnionTransformerRule())
//    injector.injectPostTransform(c => PartialProjectRule.apply(c.session))
//    injector.injectPostTransform(_ => RemoveNativeWriteFilesSortAndProject())
//    injector.injectPostTransform(_ => PushDownFilterToScan)
//    injector.injectPostTransform(_ => PushDownInputFileExpression.PostOffload)
//    injector.injectPostTransform(_ => EnsureLocalSortRequirements)
//    injector.injectPostTransform(_ => EliminateLocalSort)
//    injector.injectPostTransform(_ => CollapseProjectExecTransformer)
//    injector.injectPostTransform(c => FlushableHashAggregateRule.apply(c.session))
//    injector.injectPostTransform(c => InsertTransitions.create(c.outputsColumnar, VeloxBatch))
//    injector.injectPostTransform(
//      c => RemoveTopmostColumnarToRow(c.session, c.ac.isAdaptiveContext()))
//    SparkShimLoader.getSparkShims
//      .getExtendedColumnarPostRules()
//      .foreach(each => injector.injectPostTransform(c => each(c.session)))
//    injector.injectPostTransform(c => ColumnarCollapseTransformStages(c.glutenConf))
//    injector.injectPostTransform(c => RemoveGlutenTableCacheColumnarToRow(c.session))
//    injector.injectPostTransform(c => GlutenFallbackReporter(c.glutenConf, c.session))
//    injector.injectPostTransform(_ => RemoveFallbackTagRule())
  }

}
