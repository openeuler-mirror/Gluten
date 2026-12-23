/*
 * Copyright (C) 2026-2026. Huawei Technologies Co., Ltd. All rights reserved.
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

package org.apache.spark.sql.catalyst.optimizer

import org.apache.gluten.backendsapi.omni.StringViewCapability
import org.apache.gluten.config.GlutenConfig

import org.apache.gluten.datasources.orc.OmniOrcFileFormat

import org.apache.spark.sql.catalyst.expressions.{
  Alias,
  And,
  Attribute,
  AttributeReference,
  Coalesce,
  Concat,
  CaseWhen,
  EqualNullSafe,
  EqualTo,
  Expression,
  ExprId,
  GreaterThan,
  GreaterThanOrEqual,
  In,
  If,
  RankLike,
  RowNumberLike,
  WindowExpression,
  OmniVarcharToStringViewCast,
  InSet,
  LessThan,
  LessThanOrEqual,
  Literal,
  Lower,
  NamedExpression,
  Not,
  Or,
  StringViewLiteral,
  StringViewToOmniVarcharCast,
  SortOrder,
  Substring,
  Upper
}
import org.apache.spark.sql.catalyst.expressions.aggregate.{
  AggregateExpression,
  CollectList,
  CollectSet,
  Count,
  First,
  Last,
  Max,
  Min
}
import org.apache.gluten.expression.aggregate.{OmniCollectList, OmniCollectSet}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.execution.{ExpandExec, FileSourceScanExec, FilterExec, LocalTableScanExec, ProjectExec, SparkPlan, UnionExec}
import org.apache.spark.sql.execution.window.WindowExec
import org.apache.spark.sql.execution.adaptive.ExchangeQueryStageExec
import org.apache.spark.sql.execution.exchange.{ReusedExchangeExec, ShuffleExchangeExec}
import org.apache.spark.sql.catalyst.plans.physical.{Partitioning, RangePartitioning}
import org.apache.spark.sql.execution.{OmniColumnarShuffleExchangeExec, SortExec}
import org.apache.gluten.execution.SortExecTransformer
import org.apache.spark.sql.execution.aggregate.{
  BaseAggregateExec,
  HashAggregateExec,
  ObjectHashAggregateExec,
  SortAggregateExec
}
import org.apache.spark.sql.execution.joins.BaseJoinExec
import org.apache.spark.sql.execution.datasources.WriteFilesExec
import org.apache.spark.sql.execution.datasources.orc.OrcFileFormat
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{MetadataBuilder, StringType}

import scala.collection.mutable

// Pre-transform rule (runs on the Spark physical plan BEFORE operators are validated/offloaded).
// Prefer-StringView: data sources mark string columns physical StringView; this rule walks the plan
// BOTTOM-UP and, guided by StringViewCapability, downgrades a column to Omni VARCHAR at the first
// boundary where an operator or expression cannot consume StringView. A downgrade inserts a boundary
// ProjectExec wrapping the column in StringViewToOmniVarcharCast (marked physical VARCHAR); the
// VARCHAR physical type then propagates upward (a column never goes back to StringView).
//
//   - Rejecting operator (Window/unsupported Aggregate/unsupported Join variant/Union/…): every
//     still-StringView input column is cast (native validation rejects StringView in ANY input of
//     these rels).
//   - Filter/Project/Sort/non-streaming BaseAggregateExec (HashAggregateExec/SortAggregateExec/
//     ObjectHashAggregateExec)/ShuffledHashJoinExec (Inner unconditionally, other join types behind
//     their own staged gate)/SortMergeJoinExec (behind its own staged gate): only columns feeding a
//     non-SV-capable expression are cast; a StartsWith/EQ literal predicate over the column, a bare
//     passthrough, or a SortOrder sort key keeps it StringView. With the staged broadcast-key gate,
//     a BHJ residual `a = b` / `a <> b` over bare string attributes, or an SV column compared with
//     an SV-out case-conversion expression such as `a <> upper(b)`, also stays native. Omni's
//     vectorized ExprEval path binds both SV/SV and mixed SV/VARCHAR comparison signatures. Other
//     string column-column expression shapes remain materialized to VARCHAR. For these join
//     operators bare join keys may stay StringView, while payload columns simply pass through
//     unchanged (the join's own `output` is a live `left.output ++ right.output`).
//   - Shuffle Exchange is transparent: type26 crosses the native shuffle unchanged (see
//     splitter.cpp's StringView encoding). BroadcastExchange is transparent only with
//     spark.omni.stringview.broadcastKey.enabled=true; otherwise it remains a rejecting boundary
//     and materializes any StringView key or payload to VARCHAR.
//
// No unconditional root cast: a still-StringView root column is consumed by OmniColumnarToRow, which
// supports StringView directly.
case class StringViewFallbackRule() extends Rule[SparkPlan] {
  import StringViewFallbackRule._

  private val physicalTypes = mutable.HashMap.empty[ExprId, StringPhysicalType]

  override def apply(plan: SparkPlan): SparkPlan = {
    if (!GlutenConfig.get.enableOmniStringView) {
      return plan
    }
    physicalTypes.clear()
    // Prefer-SV: mark leaf row-source string outputs as physical StringView so they flow as SV until
    // the walk below downgrades them at the first non-SV boundary. Marking the source is enough —
    // operators expose `output = child.output` and transformers read `child.output` live, so the
    // marker (and any downgrade cast above it) propagates up the tree without re-marking each column.
    val preferred = markSources(plan)
    preferred.transformUp {
      case original =>
        // Rebind attribute references to the live child output first: Catalyst keeps the old
        // AttributeReference (with its old physical-type metadata) when it rebuilds a parent, so a
        // Project (and a join's fused projectList built from it) could still declare VARCHAR for a
        // column its child now emits as StringView. TPC-DS q83's final Project then declared
        // item_id VARCHAR over a StringView vector and codegen read it with the VARCHAR layout.
        // Aggregates are left alone: rewriting an AggregateExpression rebuilds declarative
        // aggregates with fresh buffer ExprIds; their results are stamped by
        // stampAggregateResultMetadata instead.
        val p = promoteUnionBranches(rebindToChildMetadata(original))
        // Children are already processed (transformUp is bottom-up), so their output physical types
        // are in the map. Decide which of this node's input columns must be VARCHAR.
        val svCapable = StringViewCapability.operatorSupportsStringView(p)
        val toDowngrade =
          if (svCapable) {
            // SV-capable operators: downgrade only columns feeding a non-SV-capable expression.
            // Join post-filters live in `condition`, not always in `expressions`.
            val comparisonDowngrade = expressionsForFallback(p).flatMap { expression =>
              if (nativeJoinResidualComparison(p, expression)) {
                Set.empty[ExprId]
              } else {
                columnsToDowngrade(expression)
              }
            }.toSet
            comparisonDowngrade.filter(id => shouldDowngradeForComparison(p, id, comparisonDowngrade)) ++
              expandMixedColumnDowngrade(p) ++ writeKeyDowngrade(p) ++ windowValueDowngrade(p)
          } else if (StringViewCapability.operatorRejectsStringView(p)) {
            // Window/unsupported Aggregate or Join/Union: native rejects SV in any input.
            p.children
              .flatMap(_.output)
              .filter(a => a.dataType == StringType && isStringView(a.exprId))
              .map(_.exprId)
              .toSet
          } else {
            // Transitions/output-wrapper/scan/unknown are transparent — pass StringView through.
            // Downgrading here would insert a stray cast Project that strands at a stage boundary.
            Set.empty[ExprId]
          }
        // On an SV-capable operator, a comparison literal beside a column that stays StringView here
        // must itself be emitted as StringView (native has only {SV,SV} comparisons). Do this before
        // inserting the boundary cast so the marker survives on the operator's own expressions.
        // Rewriting an AggregateExpression rebuilds declarative aggregates such as Sum and gives
        // their buffer attributes fresh ExprIds. Keep every BaseAggregateExec's (HashAggregateExec/
        // SortAggregateExec/ObjectHashAggregateExec -- all three route through the identical native
        // transformer, see StringViewCapability.aggregateSupportsStringView's doc) physical
        // expressions intact; OmniHashAggregateExecTransformer marks comparison literals only on the
        // temporary scalar argument copies used for Substrait conversion.
        val marked =
          if (svCapable && !p.isInstanceOf[BaseAggregateExec]) {
            markStringViewComparisonLiterals(p, toDowngrade)
          } else {
            p
          }
        val rewritten =
          if (toDowngrade.isEmpty) {
            marked
          } else {
            val withCastChildren = marked.withNewChildren(marked.children.map(c => castColumns(c, toDowngrade)))
            // Sort/Window/Filter/Project expose `output = child.output` (a live passthrough), so once
            // the child becomes the cast Project, their own output automatically reflects it. But a
            // node like HashAggregateExec stores its own attribute-bearing fields (grouping/aggregate/
            // resultExpressions) fixed at construction — after castColumns rewrites the CHILD, those
            // fields still hold the pre-cast attribute object (same exprId, stale SV metadata). Re-point
            // every reference among `toDowngrade` at the matching attribute from the now-cast child
            // output so this node's own declared output isn't stale once its input is truly VARCHAR.
            val castChildOutputByExprId =
              withCastChildren.children.flatMap(_.output).map(a => a.exprId -> a).toMap
            withCastChildren.transformExpressionsUp {
              case attr: Attribute if toDowngrade.contains(attr.exprId) =>
                castChildOutputByExprId.getOrElse(attr.exprId, attr)
            }
          }
        val aggregateStamped = stampAggregateResultMetadata(
          stampExpandOutputMetadata(stampHashAggregateGroupingMetadata(rewritten)))
        updateOutput(aggregateStamped)
        markStringViewConditionals(stampStringViewProducerMetadata(aggregateStamped))
    }
  }

  private def promoteUnionBranches(plan: SparkPlan): SparkPlan = plan match {
    case union: UnionExec =>
      val children = union.children.map { original =>
        // Emit literals in their final layout at the producer, including typed nulls.
        val child = original match {
          case p: ProjectExec => p.copy(projectList = p.projectList.map {
            case a @ Alias(l: Literal, _) if l.dataType == StringType =>
              a.copy(StringViewLiteral(l), a.name)(a.exprId, a.qualifier,
                Some(StringViewToOmniVarcharCast.stringViewMetadata(a.metadata)), a.nonInheritableMetadataKeys)
            case other => other
          })
          case other => other
        }
        updateOutput(child)
        val list = child.output.map {
          case a if a.dataType == StringType && !StringViewToOmniVarcharCast.isPhysicalStringView(a) =>
            Alias(OmniVarcharToStringViewCast(a), a.name)(
              exprId = a.exprId, qualifier = a.qualifier,
              explicitMetadata = Some(StringViewToOmniVarcharCast.stringViewMetadata(a.metadata)))
          case a => a
        }
        if (list == child.output) child else {
          val project = ProjectExec(list, child)
          updateOutput(project)
          project
        }
      }
      union.withNewChildren(children)
    case other => other
  }

  private def windowValueDowngrade(plan: SparkPlan): Set[ExprId] = plan match {
    case window: WindowExec => window.windowExpression
      .flatMap(_.collect { case w: WindowExpression => w.windowFunction }).flatMap {
        case _: RankLike | _: RowNumberLike => Set.empty[ExprId]
        case a: AggregateExpression => columnsToDowngrade(a)
        case other => other.children.flatMap(stringColumnsUnder).toSet
      }.toSet
    case _ => Set.empty
  }

  private def rebindToChildMetadata(plan: SparkPlan): SparkPlan = plan match {
    case _: BaseAggregateExec => plan
    // A global sort and the range shuffle under it must agree on their keys without the
    // physical-string marker. Spark checks RangePartitioning against the Sort's OrderedDistribution
    // with plain `==` (RangePartitioning.satisfies0), which includes attribute metadata, in three
    // places: EnsureRequirements on AQE's re-planned final Sort (built from the logical plan, so
    // unmarked), and ValidateRequirements on the current, already-offloaded plan when AQE applies
    // CoalesceShufflePartitions to the final stage. The shuffle stage is materialized once, while
    // the Sort above it is rebound again on every later columnar pass, so their markers drifted
    // (sort keys StringView, range keys VARCHAR or unmarked). The check then failed, AQE reverted
    // the coalescing and the final sort read every shuffle partition (TPC-DS q24a/q24b with
    // StringView on: 600 tasks instead of 1). Neither side needs the marker: range partition ids
    // come from a JVM UnsafeProjection over rows (OmniShuffleUtil), and a sort key is emitted as a
    // field selection whose physical type comes from the child's output attributes
    // (ExpressionConverter). Other expressions of these nodes (the Omni exchange's projected output
    // attributes) are still rebound and keep their marker.
    case shuffle: ShuffleExchangeExec if shuffle.outputPartitioning.isInstanceOf[RangePartitioning] =>
      shuffle.copy(outputPartitioning = withoutPhysicalStringMarker(shuffle.outputPartitioning))
    case shuffle: OmniColumnarShuffleExchangeExec
        if shuffle.outputPartitioning.isInstanceOf[RangePartitioning] =>
      rebindExpressions(shuffle) match {
        case rebound: OmniColumnarShuffleExchangeExec =>
          rebound.copy(outputPartitioning = withoutPhysicalStringMarker(rebound.outputPartitioning))
        case other => other
      }
    case sort: SortExec if sort.global =>
      sort.copy(sortOrder = sort.sortOrder.map(o => withoutPhysicalStringMarker[SortOrder](o)))
    case sort: SortExecTransformer if sort.global =>
      sort.copy(sortOrder = sort.sortOrder.map(o => withoutPhysicalStringMarker[SortOrder](o)))
    case other => rebindExpressions(other)
  }

  private def withoutPhysicalStringMarker[T <: Expression](expression: T): T =
    expression.transformUp {
      case a: AttributeReference
          if a.metadata.contains(StringViewToOmniVarcharCast.PHYSICAL_STRING_VIEW_METADATA_KEY) =>
        a.withMetadata(new MetadataBuilder().withMetadata(a.metadata)
          .remove(StringViewToOmniVarcharCast.PHYSICAL_STRING_VIEW_METADATA_KEY).build())
    }.asInstanceOf[T]

  private def withoutPhysicalStringMarker(partitioning: Partitioning): Partitioning = partitioning match {
    case range: RangePartitioning => withoutPhysicalStringMarker[RangePartitioning](range)
    case other => other
  }

  private def rebindExpressions(plan: SparkPlan): SparkPlan = {
    val childAttributes = plan.children.flatMap(_.output).map(a => a.exprId -> a).toMap
    if (childAttributes.isEmpty) {
      plan
    } else {
      plan.transformExpressionsUp {
        case a: AttributeReference
            if a.dataType == StringType &&
              childAttributes.get(a.exprId).exists(c => c.metadata != a.metadata) =>
          a.withMetadata(childAttributes(a.exprId).metadata)
      }
    }
  }

  // Declare aggregate result columns with the physical type the native aggregate emits. A result
  // alias of a StringView grouping key (TPC-DS q83's `i_item_id AS item_id`) inherits the stale
  // metadata of the key reference inside resultExpressions, so it was declared VARCHAR although the
  // native aggregate passes the StringView key column through. Only the top-level result entries
  // are rewritten; the AggregateExpressions inside them are kept as they are.
  private def stampAggregateResultMetadata(plan: SparkPlan): SparkPlan = plan match {
    case agg: BaseAggregateExec =>
      // Result attributes of MIN/MAX/FIRST/LAST are new producers; their marker was set by
      // stampHashAggregateGroupingMetadata.
      agg.aggregateAttributes.filter(_.dataType == StringType).foreach { a =>
        physicalTypes.update(
          a.exprId,
          if (StringViewToOmniVarcharCast.isPhysicalStringView(a)) StringViewPhysical
          else OmniVarcharPhysical)
      }
      updateProjectOutput(
        agg.resultExpressions,
        agg.groupingExpressions.map(_.toAttribute) ++ agg.aggregateAttributes)
      val results = agg.resultExpressions.map {
        case alias @ Alias(_, _)
            if alias.dataType == StringType &&
              StringViewToOmniVarcharCast.isPhysicalStringView(alias.metadata) != isStringView(alias.exprId) =>
          alias.copy(alias.child, alias.name)(
            alias.exprId,
            alias.qualifier,
            Some(
              if (isStringView(alias.exprId)) StringViewToOmniVarcharCast.stringViewMetadata(alias.metadata)
              else StringViewToOmniVarcharCast.varcharMetadata(alias.metadata)),
            alias.nonInheritableMetadataKeys)
        case other => other
      }
      if (results == agg.resultExpressions) {
        agg
      } else {
        agg match {
          case a: HashAggregateExec => a.copy(resultExpressions = results)
          case a: SortAggregateExec => a.copy(resultExpressions = results)
          case a: ObjectHashAggregateExec => a.copy(resultExpressions = results)
          case _ => agg
        }
      }
    case other => other
  }

  // Rebuild leaf row-source operators that feed a native StringView-producing path so their
  // StringType outputs carry the physical-StringView marker. Parquet native reader does not emit
  // StringView yet, so file scans over it stay VARCHAR; the ORC reader (Spark's own or Omni's) does,
  // so a FileSourceScanExec over OrcFileFormat/OmniOrcFileFormat is marked here — this is what lets
  // a real TPCDS ORC table scan (not just the in-memory LocalTableScanExec used by unit tests) enter
  // the StringView path at all.
  private def markSources(plan: SparkPlan): SparkPlan = plan.transformUp {
    case l: LocalTableScanExec if l.output.exists(a => a.dataType == StringType) =>
      l.copy(output = l.output.map(markStringView))
    case f: FileSourceScanExec if f.output.exists(a => a.dataType == StringType) &&
      (f.relation.fileFormat.isInstanceOf[OrcFileFormat] ||
        f.relation.fileFormat.isInstanceOf[OmniOrcFileFormat]) =>
      f.copy(output = f.output.map(markStringView))
    // AQE reuse: a second consumer of the same exchange gets {Broadcast,Shuffle}QueryStage(
    // ReusedExchange) whose output attributes come from its own (never rule-processed) subtree, so
    // they lack the physical-StringView marker although the reused exchange emits StringView (TPC-DS
    // q24b at SF10/SF100, where ssales' customer_address broadcast is reused). Inherit the marker from
    // the reused exchange's output by position so both consumers see the real physical type; this
    // only relabels metadata, the stage keeps sharing the already materialized exchange. Shuffle
    // stages need it too: when a query plans the same Join -> Expand -> partial Aggregate subtree
    // over a fresh and over a reused shuffle stage, the unmarked copy gets no SV cast/literals, the
    // two exchanges no longer canonicalize equal, and AQE recomputes the whole subtree.
    case stage: ExchangeQueryStageExec =>
      stage.plan match {
        case reused: ReusedExchangeExec if reused.output.length == reused.child.output.length =>
          val relabeled = reused.output.zip(reused.child.output).map {
            case (attr: AttributeReference, source) if attr.dataType == StringType =>
              val metadata = if (StringViewToOmniVarcharCast.isPhysicalStringView(source))
                StringViewToOmniVarcharCast.stringViewMetadata(attr.metadata)
              else StringViewToOmniVarcharCast.varcharMetadata(attr.metadata)
              attr.withMetadata(metadata)
            case (attr, _) => attr
          }
          if (relabeled.zip(reused.output).exists { case (a, b) => a.metadata != b.metadata }) {
            stage.newReuseInstance(stage.id, relabeled)
          } else {
            stage
          }
        case _ => stage
      }
  }

  private def markStringView(a: Attribute): Attribute = a match {
    case ref: AttributeReference if ref.dataType == StringType =>
      ref.withMetadata(StringViewToOmniVarcharCast.stringViewMetadata(ref.metadata))
    case other => other
  }

  private def isStringView(exprId: ExprId): Boolean =
    physicalTypes.get(exprId).contains(StringViewPhysical)

  private def expressionProducesStringView(e: Expression): Boolean =
    StringViewToOmniVarcharCast.producesStringView(e, a => isStringView(a.exprId))

  // For EQ/NEQ (EqualTo / EqualNullSafe; `=!=` desugars to Not(EqualTo)) and the four ordering
  // comparisons (LessThan / LessThanOrEqual / GreaterThan / GreaterThanOrEqual) where one operand is a
  // string column that stays StringView at this operator (tracked SV and not being downgraded here),
  // wrap the other operand's string literal in StringViewLiteral so it is emitted as a StringView
  // literal. Column-column and expression-expression pairs that share a native comparison bucket
  // (see StringViewFallbackRule.comparisonBucket) no longer force an upstream VARCHAR cast.
  private def markStringViewComparisonLiterals(plan: SparkPlan, downgraded: Set[ExprId]): SparkPlan = {
    def staysStringView(e: Expression): Boolean = e match {
      case a: Attribute =>
        a.dataType == StringType && isStringView(a.exprId) && !downgraded.contains(a.exprId)
      case other => expressionProducesStringView(other) &&
        !other.references.exists(a => downgraded.contains(a.exprId))
    }
    def markLiteral(e: Expression): Expression = e match {
      case lit: Literal if lit.dataType == StringType => StringViewLiteral(lit)
      case other => other
    }
    plan.transformExpressions {
      case eq @ EqualTo(l, r) if staysStringView(l) => eq.copy(right = markLiteral(r))
      case eq @ EqualTo(l, r) if staysStringView(r) => eq.copy(left = markLiteral(l))
      case eq @ EqualNullSafe(l, r) if staysStringView(l) => eq.copy(right = markLiteral(r))
      case eq @ EqualNullSafe(l, r) if staysStringView(r) => eq.copy(left = markLiteral(l))
      case cmp @ LessThan(l, r) if staysStringView(l) => cmp.copy(right = markLiteral(r))
      case cmp @ LessThan(l, r) if staysStringView(r) => cmp.copy(left = markLiteral(l))
      case cmp @ LessThanOrEqual(l, r) if staysStringView(l) => cmp.copy(right = markLiteral(r))
      case cmp @ LessThanOrEqual(l, r) if staysStringView(r) => cmp.copy(left = markLiteral(l))
      case cmp @ GreaterThan(l, r) if staysStringView(l) => cmp.copy(right = markLiteral(r))
      case cmp @ GreaterThan(l, r) if staysStringView(r) => cmp.copy(left = markLiteral(l))
      case cmp @ GreaterThanOrEqual(l, r) if staysStringView(l) => cmp.copy(right = markLiteral(r))
      case cmp @ GreaterThanOrEqual(l, r) if staysStringView(r) => cmp.copy(left = markLiteral(l))
    }
  }

  // Columns (by ExprId) inside `e` that must be materialized to VARCHAR because they feed an
  // expression node without a native StringView implementation. A StringViewToOmniVarcharCast is a
  // barrier (its subtree is already downgraded) — this is what keeps the rule idempotent. Alias is
  // transparent. An SV-capable node recurses into its children; any other node forces every string
  // column below it (down to the next cast barrier) to VARCHAR.
  private def columnsToDowngrade(e: Expression): Set[ExprId] = e match {
    case _: StringViewToOmniVarcharCast | _: OmniVarcharToStringViewCast => Set.empty // explicit physical boundary
    case _: Alias => e.children.flatMap(columnsToDowngrade).toSet // transparent rename
    // The string-comparison shape gate is meaningful only when the comparison itself consumes a
    // StringType operand.  Predicates such as `length(coalesce(s1, s2)) > 0` consume an INTEGER;
    // applying the gate to their nested StringView input incorrectly inserts a VARCHAR boundary
    // below an otherwise-vectorized Coalesce.  For non-string comparisons, recurse normally so
    // each nested expression is judged by its own vectorized capability.
    case cmp: EqualTo
        if comparisonHasStringOperand(cmp.left, cmp.right) &&
          !comparisonShapeSupportsStringView(cmp.left, cmp.right) =>
      stringColumnsUnder(cmp)
    case cmp: EqualNullSafe
        if comparisonHasStringOperand(cmp.left, cmp.right) &&
          !comparisonShapeSupportsStringView(cmp.left, cmp.right) =>
      stringColumnsUnder(cmp)
    case cmp: LessThan
        if comparisonHasStringOperand(cmp.left, cmp.right) &&
          !comparisonShapeSupportsStringView(cmp.left, cmp.right) =>
      stringColumnsUnder(cmp)
    case cmp: LessThanOrEqual
        if comparisonHasStringOperand(cmp.left, cmp.right) &&
          !comparisonShapeSupportsStringView(cmp.left, cmp.right) =>
      stringColumnsUnder(cmp)
    case cmp: GreaterThan
        if comparisonHasStringOperand(cmp.left, cmp.right) &&
          !comparisonShapeSupportsStringView(cmp.left, cmp.right) =>
      stringColumnsUnder(cmp)
    case cmp: GreaterThanOrEqual
        if comparisonHasStringOperand(cmp.left, cmp.right) &&
          !comparisonShapeSupportsStringView(cmp.left, cmp.right) =>
      stringColumnsUnder(cmp)
    case agg: AggregateExpression =>
      // AggregateExpression and its AggregateFunction are planner wrappers, not scalar consumers of
      // every expression nested below them. A numeric aggregate argument may contain a StringView
      // predicate (TPC-DS q2: SUM(CASE WHEN d_day_name = ... THEN numeric END)); recurse through that
      // argument so the predicate can stay SV. Direct string values stay SV only for aggregate
      // implementations with an explicit OMNI_STRING_VIEW factory. The generic typed factory is
      // deliberately not used for Count/Sum/Average (it has no StringView specialization), so those
      // arguments still materialize to VARCHAR. Filters are scalar expressions and use the ordinary
      // capability walk.
      val valueColumns = agg.aggregateFunction.children.flatMap {
        case child: Attribute
            if child.dataType == StringType && aggregateConsumesStringView(agg, child) =>
          columnsToDowngrade(child)
        case child if child.dataType == StringType => stringColumnsUnder(child)
        case child => columnsToDowngrade(child)
      }
      (valueColumns ++ agg.filter.toSeq.flatMap(columnsToDowngrade)).toSet
    case _ =>
      // A node forces VARCHAR on every string column reachable under it, if it lacks a native
      // StringView implementation. Recurse into ALL children regardless of each child's OWN type --
      // not just children whose immediate dataType is StringType. A wrapper like
      // `CaseWhen(EqualTo(strCol, lit), value)` has a Boolean-typed condition child (the EqualTo), but
      // strCol is still nested inside it; filtering children by `_.dataType == StringType` before
      // recursing would skip that branch entirely and never find strCol, silently leaving it marked
      // StringView even though CaseWhen isn't SV-capable (confirmed root cause of a reproducible
      // native crash: TPC-DS q2's `sum(case when d_day_name = 'Sunday' then sales_price end)` left
      // d_day_name un-downgraded and StringView-tagged into a native CASE WHEN path that was never
      // validated for StringView). stringColumnsUnder already recurses arbitrarily deep and only
      // collects actual String-typed Attribute leaves, so it's safe to call on every child uniformly.
      // Boolean combinators (And/Or/Not) still impose nothing extra here since expressionSupportsStringView
      // returns true for those the whitelist explicitly covers (Not, IsNull/IsNotNull, EqualTo/…), so
      // this branch is only reached for genuinely non-SV-capable nodes.
      val here =
        if (!StringViewCapability.expressionSupportsStringView(e)) {
          e.children.flatMap(stringColumnsUnder).toSet
        } else {
          Set.empty[ExprId]
        }
      here ++ e.children.flatMap(columnsToDowngrade)
  }

  private def stringColumnsUnder(e: Expression): Set[ExprId] = e match {
    case _: StringViewToOmniVarcharCast => Set.empty
    case a: Attribute if a.dataType == StringType => Set(a.exprId)
    case _ => e.children.flatMap(stringColumnsUnder).toSet
  }

  private def comparisonShapeSupportsStringView(left: Expression, right: Expression): Boolean = {
    StringViewFallbackRule.comparisonShapeSupportsStringView(left, right)
  }

  private def comparisonHasStringOperand(left: Expression, right: Expression): Boolean =
    left.dataType == StringType || right.dataType == StringType

  private def expressionsForFallback(plan: SparkPlan): Seq[Expression] = plan match {
    // Join keys are col-col EqualTo but native hash join supports SV keys; residual filters are
    // stored separately in `condition`.
    case window: WindowExec => window.partitionSpec ++ window.orderSpec
    case join: BaseJoinExec => join.condition.toSeq
    case filter: FilterExec => filter.condition :: Nil
    case other => other.expressions
  }

  /**
   * Omni's vectorized comparison registration handles SV/SV and mixed SV/VARCHAR bare attributes.
   * Lookup hash join and the local-planner sort-merge join both route these residuals through the
   * same ExprEval-based VectorizedRowFilter. Keep this deliberately narrow: only bare EQ/NEQ
   * comparisons can bypass the VARCHAR boundary. Compound expressions still use the established
   * fallback path.
   */
  private def nativeJoinResidualComparison(plan: SparkPlan, expression: Expression): Boolean = {
    def bareStringAttribute(e: Expression): Boolean = e match {
      case a: Attribute => a.dataType == StringType
      case _ => false
    }
    // Physical type of each string column as the join actually receives it (child output), not
    // the possibly stale metadata on the residual's own attribute references.
    val childStrings = plan.children.flatMap(_.output).filter(_.dataType == StringType)
    val stringViewInputs = childStrings
      .filter(a => StringViewToOmniVarcharCast.isPhysicalStringView(a) || isStringView(a.exprId))
      .map(_.exprId)
      .toSet
    val varcharInputs = childStrings.map(_.exprId).toSet -- stringViewInputs
    def varcharColumn(e: Expression): Boolean = e match {
      case a: Attribute => a.dataType == StringType && varcharInputs.contains(a.exprId)
      case _ => false
    }
    def stringViewOperand(e: Expression): Boolean = e match {
      case a: Attribute => a.dataType == StringType && stringViewInputs.contains(a.exprId)
      case _ =>
        comparisonBucket(e).contains(SvOutExpr) &&
          e.references.exists(r => stringViewInputs.contains(r.exprId))
    }
    // A VARCHAR column compared with a StringView column or SV-out expression (TPC-DS q24:
    // `c_birth_country <> upper(ca_country)` where only the broadcast side is still StringView).
    // Native registers mixed (STRING_VIEW, VARCHAR) / (VARCHAR, STRING_VIEW) comparison
    // signatures and evaluates any StringView-referencing join residual through the vectorized
    // ExprEval filter, so no downgrade is needed. Downgrading is also unsafe here: the
    // StringView side may be an already materialized broadcast query stage, and a cast Project
    // between a BroadcastHashJoin and its broadcast child is never collapsed into a whole-stage
    // transformer ("ProjectExecTransformer has column support mismatch").
    def mixedVarcharStringView(left: Expression, right: Expression): Boolean =
      (varcharColumn(left) && stringViewOperand(right)) || (stringViewOperand(left) && varcharColumn(right))
    def nativeLeaf(e: Expression): Boolean = e match {
      case EqualTo(left, right) =>
        (bareStringAttribute(left) && bareStringAttribute(right)) ||
          comparisonShapeSupportsStringView(left, right) || mixedVarcharStringView(left, right)
      case Not(EqualTo(left, right)) =>
        (bareStringAttribute(left) && bareStringAttribute(right)) ||
          comparisonShapeSupportsStringView(left, right) || mixedVarcharStringView(left, right)
      // A residual such as TPC-DS q15 is a boolean tree whose string leaves are InSet/Substring
      // and whose other leaves are numeric predicates.  Do not make its broadcast build side
      // VARCHAR merely because the supported comparison is nested below OR/AND.  This is
      // deliberately closed-default: every string-bearing leaf must be on the capability list;
      // a leaf with no string input is independently safe for the native boolean evaluator.
      case _: In | _: InSet => StringViewCapability.expressionSupportsStringView(e)
      case _: And | _: Or => e.children.forall(nativeLeaf)
      case _: Not => e.children.forall(nativeLeaf)
      case _ if !hasStringColumnUnder(e) => true
      case _ => false
    }
    // The residual's own attribute references were fixed when the join was planned and may carry
    // stale physical-type metadata (notably under AQE, where a reused broadcast stage is planned
    // separately). Judge the comparison shape on the attributes the join actually receives.
    val childByExprId = plan.children.flatMap(_.output).map(a => a.exprId -> a).toMap
    val bound = expression.transform {
      case a: AttributeReference if childByExprId.contains(a.exprId) =>
        val source = childByExprId(a.exprId)
        // physicalTypes is authoritative for this pass; make the metadata agree with it so the
        // metadata-based shape checks (comparisonBucket/crossBucketSupportsStringView) see it.
        if (source.dataType == StringType && isStringView(source.exprId) &&
          !StringViewToOmniVarcharCast.isPhysicalStringView(source)) {
          markStringView(source)
        } else {
          source
        }
    }
    plan.isInstanceOf[BaseJoinExec] &&
      StringViewCapability.operatorSupportsStringView(plan) && nativeLeaf(bound)
  }

  /** Aggregate functions whose native factories explicitly accept OMNI_STRING_VIEW values. */
  private def aggregateValueSupportsStringView(agg: AggregateExpression): Boolean =
    agg.aggregateFunction match {
      case _: Min | _: Max | _: First | _: Last | _: Count | _: CollectList | _: CollectSet |
          _: OmniCollectList | _: OmniCollectSet => true
      case _ => false
    }

  private def aggregateConsumesStringView(agg: AggregateExpression, child: Attribute): Boolean =
    aggregateValueSupportsStringView(agg) && isStringView(child.exprId)

  /** Scalar aggregate functions that return OMNI_STRING_VIEW when fed an SV attribute. */
  private def aggregateProducesStringView(agg: AggregateExpression): Boolean =
    agg.aggregateFunction match {
      case _: Min | _: Max | _: First | _: Last =>
        agg.aggregateFunction.children match {
          case Seq(child: Attribute) => child.dataType == StringType && isStringView(child.exprId)
          case _ => false
        }
      case _ => false
    }

  /** Materialize a comparison operand when it is still SV, or when a sibling operand forces VARCHAR. */
  private def shouldDowngradeForComparison(
      plan: SparkPlan,
      exprId: ExprId,
      comparisonDowngrade: Set[ExprId]): Boolean = {
    if (isStringView(exprId)) {
      return true
    }
    val childAttr = plan.children.flatMap(_.output).find(_.exprId == exprId)
    childAttr match {
      case Some(a) if a.dataType == StringType && StringViewToOmniVarcharCast.isPhysicalStringView(a) =>
        true
      // bckey-on BHJ can feed mixed SV/VARCHAR col-col post-filters when only one side is tracked
      // as StringView in physicalTypes; materialize every string column in the comparison set.
      case Some(a)
          if a.dataType == StringType && plan.isInstanceOf[BaseJoinExec] &&
            comparisonDowngrade.contains(exprId) =>
        true
      case _ => false
    }
  }

  private def castColumns(child: SparkPlan, downgrade: Set[ExprId]): SparkPlan = {
    val castExprIds = child.output.filter(a => downgrade.contains(a.exprId)).map(_.exprId).toSet
    if (castExprIds.isEmpty) {
      child
    } else {
      val projectList = child.output.map {
        case attr if castExprIds.contains(attr.exprId) =>
          Alias(StringViewToOmniVarcharCast(attr), attr.name)(
            attr.exprId,
            attr.qualifier,
            Some(StringViewToOmniVarcharCast.varcharMetadata(attr.metadata)))
        case attr => attr
      }
      val project = ProjectExec(projectList, child)
      updateOutput(project)
      project
    }
  }

  private def updateOutput(plan: SparkPlan): Unit = {
    plan match {
      case project: ProjectExec =>
        updateProjectOutput(project.projectList, project.child.output)

      case p if StringViewCapability.operatorRejectsStringView(p) =>
        p.output.foreach {
          case attr if attr.dataType == StringType =>
            physicalTypes.update(attr.exprId, OmniVarcharPhysical)
          case _ =>
        }

      case _ =>
        plan.output.foreach {
          case attr if attr.dataType == StringType =>
            // Seed a first-seen leaf/source column from its physical-type marker (closed default:
            // unmarked -> VARCHAR). Already-tracked columns keep their propagated type.
            val seeded = physicalTypes.getOrElse(
              attr.exprId,
              if (StringViewToOmniVarcharCast.isPhysicalStringView(attr)) StringViewPhysical
              else OmniVarcharPhysical)
            physicalTypes.update(attr.exprId, seeded)
          case _ =>
        }
    }
  }

  private def updateProjectOutput(projectList: Seq[NamedExpression], childOutput: Seq[Attribute]): Unit = {
    val childTypes =
      childOutput.map(attr => attr.exprId -> physicalTypes.getOrElse(attr.exprId, OmniVarcharPhysical)).toMap
    projectList.foreach {
      case attr: Attribute if attr.dataType == StringType =>
        physicalTypes.update(attr.exprId, childTypes.getOrElse(attr.exprId, OmniVarcharPhysical))

      case alias @ Alias(child: Attribute, _) if alias.dataType == StringType =>
        physicalTypes.update(alias.exprId, childTypes.getOrElse(child.exprId, OmniVarcharPhysical))

      case alias @ Alias(StringViewToOmniVarcharCast(_: Attribute), _) =>
        physicalTypes.update(alias.exprId, OmniVarcharPhysical)

      case alias @ Alias(e, _) if alias.dataType == StringType =>
        physicalTypes.update(
          alias.exprId,
          if (expressionProducesStringView(e)) StringViewPhysical
          else OmniVarcharPhysical)

      case named if named.dataType == StringType =>
        physicalTypes.update(named.exprId, OmniVarcharPhysical)

      case _ =>
    }
  }

  // Spark normally pulls computed grouping expressions into a Project, but hand-built plans and
  // some optimizer shapes can keep an Alias(Substring/Concat/Trim) directly in a BaseAggregateExec.
  // Stamp those grouping/result aliases so the aggregate output and a following partial/final stage
  // agree on type variation 21. Aggregate result attributes are deliberately untouched. Matches
  // BaseAggregateExec (not just HashAggregateExec) since SortAggregateExec/ObjectHashAggregateExec
  // are now StringView-capable too (StringViewCapability.aggregateSupportsStringView) and share the
  // identical groupingExpressions field via the base trait -- without this widening, a StringView
  // group key on a Sort/ObjectHashAggregateExec would silently miss its type-26 metadata stamp,
  // producing exactly the "column support mismatch" class of native plan-validation failure.
  private def stampHashAggregateGroupingMetadata(plan: SparkPlan): SparkPlan = plan match {
    case agg: BaseAggregateExec =>
      val stringViewGroupingIds = agg.groupingExpressions.collect {
        case a: Attribute if a.dataType == StringType && isStringView(a.exprId) => a.exprId
        case a @ Alias(e, _)
            if a.dataType == StringType && StringViewCapability.expressionProducesStringView(e) =>
          a.exprId
      }.toSet
      // Scalar MIN/MAX/FIRST/LAST produce type-26 when fed a StringView attribute. Spark creates
      // fresh result attributes for them, so explicitly carry the physical marker onto those
      // attributes. COLLECT_* consumes SV but returns array<VARCHAR>, hence is intentionally absent.
      val stringViewAggregateIds = agg.aggregateExpressions.zip(agg.aggregateAttributes).flatMap {
        case (aggregate, attribute) if aggregateProducesStringView(aggregate) =>
          Seq(aggregate.resultAttribute.exprId, attribute.exprId)
        case _ => Seq.empty
      }.toSet
      val stringViewOutputIds = stringViewGroupingIds ++ stringViewAggregateIds
      if (stringViewOutputIds.isEmpty) {
        agg
      } else {
        agg.transformExpressionsUp {
          case a: AttributeReference
              if stringViewOutputIds.contains(a.exprId) &&
                !StringViewToOmniVarcharCast.isPhysicalStringView(a) =>
            a.withMetadata(StringViewToOmniVarcharCast.stringViewMetadata(a.metadata))
          case a @ Alias(_, _) if stringViewGroupingIds.contains(a.exprId) =>
            a.copy(a.child, a.name)(
              a.exprId,
              a.qualifier,
              Some(StringViewToOmniVarcharCast.stringViewMetadata(a.metadata)),
              a.nonInheritableMetadataKeys)
        }
      }
    case other => other
  }

  // ExpandExec (gate spark.omni.stringview.expand.enabled): an output column stays StringView only
  // when every grouping set projects a StringView value or a string literal (the null that rolls
  // the column up) at that position, and at least one of them is the value. A StringView value is a
  // StringView attribute or a string CaseWhen whose value branches are all StringView (a native IF over
  // StringView): count(DISTINCT CASE WHEN ... THEN col END) puts such CaseWhens in the Expand,
  // and treating them as VARCHAR cast every such column back to VARCHAR. Any other
  // shape keeps the column VARCHAR, so the StringView attributes feeding it are downgraded first.
  private def expandStringViewPositions(expand: ExpandExec): Set[Int] =
    expand.output.indices.filter { i =>
      expand.output(i).dataType == StringType && {
        val column = expand.projections.map(_(i))
        column.exists {
          case a: Attribute => isStringView(a.exprId)
          case caseWhen: CaseWhen => conditionalValuesAreStringView(caseWhen)
          case _ => false
        } && column.forall {
          case a: Attribute => isStringView(a.exprId)
          case l: Literal => l.dataType == StringType
          case _: StringViewLiteral => true
          case caseWhen: CaseWhen => conditionalValuesAreStringView(caseWhen)
          case _ => false
        }
      }
    }.toSet

  // A StringView-capable write (ORC, write gate on) takes StringView data columns as they are, but
  // dynamic partitioning and bucketing read the partition and bucket columns row by row through the
  // JVM column vectors, so those stay VARCHAR.
  private def writeKeyDowngrade(plan: SparkPlan): Set[ExprId] = plan match {
    case write: WriteFilesExec =>
      val bucketNames = write.bucketSpec.map(_.bucketColumnNames.toSet).getOrElse(Set.empty[String])
      val keys = write.partitionColumns.map(_.exprId).toSet ++
        write.child.output.filter(a => bucketNames.exists(n => SQLConf.get.resolver(n, a.name))).map(_.exprId)
      write.child.output
        .filter(a => a.dataType == StringType && keys.contains(a.exprId) && isStringView(a.exprId))
        .map(_.exprId)
        .toSet
    case _ => Set.empty
  }

  // Downgrade only the StringView values of a VARCHAR position. Conditions inside a kept CaseWhen are
  // judged like any other expression (columnsToDowngrade), so `CASE WHEN cast(p as date) ... THEN sv`
  // casts p but keeps sv.
  private def expandMixedColumnDowngrade(plan: SparkPlan): Set[ExprId] = plan match {
    case expand: ExpandExec =>
      val keep = expandStringViewPositions(expand)
      expand.output.indices.filterNot(keep.contains).flatMap { i =>
        expand.projections.flatMap(_(i).collect {
          case a: Attribute if a.dataType == StringType && isStringView(a.exprId) => a.exprId
        })
      }.toSet
    case _ => Set.empty
  }

  // Mark the StringView Expand output columns and emit their rolled-up nulls as StringView literals,
  // so every grouping set produces the same physical type (variation 21) for the column.
  private def stampExpandOutputMetadata(plan: SparkPlan): SparkPlan = plan match {
    case expand: ExpandExec if StringViewCapability.expandSupportsStringView =>
      val positions = expandStringViewPositions(expand)
      if (positions.isEmpty) {
        expand
      } else {
        val projections = expand.projections.map(_.zipWithIndex.map {
          case (literal: Literal, i) if positions.contains(i) => StringViewLiteral(literal)
          case (e, _) => e
        })
        val output = expand.output.zipWithIndex.map {
          case (a, i) if positions.contains(i) => markStringView(a)
          case (a, _) => a
        }
        expand.copy(projections = projections, output = output)
      }
    case other => other
  }

  // Expand gate (spark.omni.stringview.expand.enabled): a string CaseWhen whose non-literal value
  // branches are all StringView here is a native IfExpr over StringView. Native `if` is registered for
  // {BOOL,SV,SV} only, and a missing ELSE or a string literal branch was emitted as a VARCHAR literal,
  // leaving an unbound {BOOL,SV,VARCHAR} IF: TPC-DS q36's
  // CASE WHEN grouping(i_class) = 0 THEN i_category END over a StringView Expand output crashed in
  // shuffle partition hashing and in TopN. Judged from physicalTypes, not from the references' own
  // metadata, which is stale on pass-through operators such as TakeOrderedAndProject sort keys.
  private def conditionalValuesAreStringView(caseWhen: CaseWhen): Boolean = {
    if (caseWhen.dataType != StringType) {
      return false
    }
    def isLiteral(v: Expression): Boolean = v match {
      case l: Literal => l.dataType == StringType
      case _: StringViewLiteral => true
      case _ => false
    }
    def isStringViewOperand(v: Expression): Boolean = v match {
      case a: Attribute => a.dataType == StringType && isStringView(a.exprId)
      case nested: CaseWhen => conditionalValuesAreStringView(nested)
      case _ => false
    }
    val operands = (caseWhen.branches.map(_._2) ++ caseWhen.elseValue.toSeq).filterNot(isLiteral)
    operands.nonEmpty && operands.forall(isStringViewOperand)
  }

  // Emit the string literal branches (and a missing ELSE) of every StringView CaseWhen as StringView
  // literals, in any operator's expressions -- including pass-through operators the capability walk
  // never rewrites (exchange partitioning keys, TakeOrderedAndProject sort keys). Aggregates are
  // skipped: rewriting an AggregateExpression rebuilds declarative aggregates with fresh buffer ExprIds.
  private def markStringViewConditionals(plan: SparkPlan): SparkPlan = plan match {
    case _: BaseAggregateExec => plan
    case other => other.transformExpressionsUp {
      case e: If => StringViewToOmniVarcharCast.markStringViewValues(e, a => isStringView(a.exprId))
      case e: CaseWhen => StringViewToOmniVarcharCast.markStringViewValues(e, a => isStringView(a.exprId))
      case e: Coalesce => StringViewToOmniVarcharCast.markStringViewValues(e, a => isStringView(a.exprId))
    }
  }

  // Stamp physical-StringView metadata on Project outputs whose expression produces StringView natively
  // (e.g. concat SV-out), so downstream operators and Substrait serialization see variation 21.
  private def stampStringViewProducerMetadata(plan: SparkPlan): SparkPlan = plan match {
    case project: ProjectExec =>
      val newList = project.projectList.map {
        case alias @ Alias(e, _)
            if alias.dataType == StringType &&
              expressionProducesStringView(e) &&
              physicalTypes.get(alias.exprId).contains(StringViewPhysical) &&
              !StringViewToOmniVarcharCast.isPhysicalStringView(alias.metadata) =>
          alias.copy(alias.child, alias.name)(
            alias.exprId,
            alias.qualifier,
            Some(StringViewToOmniVarcharCast.stringViewMetadata(alias.metadata)),
            alias.nonInheritableMetadataKeys)
        case other => other
      }
      if (newList eq project.projectList) project else project.copy(projectList = newList)
    case other => other
  }
}

object StringViewFallbackRule {
  private sealed trait StringPhysicalType
  private case object StringViewPhysical extends StringPhysicalType
  private case object OmniVarcharPhysical extends StringPhysicalType

  /** Native comparison bucket for a string comparison operand. */
  private sealed trait CompareBucket
  private case object SvColumn extends CompareBucket
  /** SV-input expressions whose native result is physical StringView (e.g. upper SV-out, concat). */
  private case object SvOutExpr extends CompareBucket

  private def comparisonBucket(e: Expression): Option[CompareBucket] = e match {
    case a: Attribute if a.dataType == StringType => Some(SvColumn)
    case s: Substring if StringViewCapability.expressionProducesStringView(s) => Some(SvOutExpr)
    case u: Upper if StringViewCapability.expressionSupportsStringView(u) => Some(SvOutExpr)
    case l: Lower if StringViewCapability.expressionSupportsStringView(l) => Some(SvOutExpr)
    case c: Concat if StringViewCapability.expressionProducesStringView(c) => Some(SvOutExpr)
    case e if StringViewToOmniVarcharCast.producesStringView(
        e, a => StringViewToOmniVarcharCast.isPhysicalStringView(a)) => Some(SvOutExpr)
    case _ => None
  }

  private def hasPhysicalStringViewAttribute(e: Expression): Boolean = e match {
    case attr: Attribute if attr.dataType == StringType =>
      StringViewToOmniVarcharCast.isPhysicalStringView(attr)
    case other => other.children.exists(hasPhysicalStringViewAttribute)
  }

  private def isPhysicalStringViewColumn(e: Expression): Boolean = e match {
    case attr: Attribute if attr.dataType == StringType =>
      StringViewToOmniVarcharCast.isPhysicalStringView(attr)
    case _ => false
  }

  /** True when a physical StringView column may be compared to an SV-out expression natively. */
  private def crossBucketSupportsStringView(left: Expression, right: Expression): Boolean = {
    def svOut(e: Expression): Boolean =
      comparisonBucket(e).contains(SvOutExpr) && hasPhysicalStringViewAttribute(e)
    def svCol(e: Expression): Boolean =
      comparisonBucket(e).contains(SvColumn) && isPhysicalStringViewColumn(e)
    (svCol(left) && svOut(right)) || (svOut(left) && svCol(right))
  }

  private[StringViewFallbackRule] def comparisonShapeSupportsStringView(
      left: Expression,
      right: Expression): Boolean = {
    def isStringAttr(e: Expression): Boolean = e match {
      case a: Attribute => a.dataType == StringType
      case _ => false
    }
    def isStringLiteral(e: Expression): Boolean = e match {
      case lit: Literal => lit.dataType == StringType
      case StringViewLiteral(lit) => lit.dataType == StringType
      case _ => false
    }

    val leftBucket = comparisonBucket(left)
    val rightBucket = comparisonBucket(right)
    // Column-column comparisons (e.g. BHJ post-join `a <> b`) must materialize to VARCHAR: native
    // SimpleFilter still falls back to row-codegen when ExprEval cannot bind mixed SV/VARCHAR or
    // col-col NOT_EQUAL, and bckey-on keeps StringView alive through BroadcastExchange.
    if (leftBucket.contains(SvColumn) && rightBucket.contains(SvColumn)) {
      return true
    }
    if (leftBucket.nonEmpty && leftBucket == rightBucket) {
      return true
    }
    if ((leftBucket.nonEmpty && isStringLiteral(right)) ||
        (rightBucket.nonEmpty && isStringLiteral(left))) return true
    if (crossBucketSupportsStringView(left, right)) {
      return true
    }

    (isStringAttr(left), isStringAttr(right), isStringLiteral(left), isStringLiteral(right)) match {
      case (true, _, _, true) => true
      case (_, true, true, _) => true
      case _ if !hasStringColumnUnder(left) && !hasStringColumnUnder(right) => true
      case _ => false
    }
  }

  private def hasStringColumnUnder(e: Expression): Boolean = e match {
    case _: StringViewToOmniVarcharCast => false
    case a: Attribute if a.dataType == StringType => true
    case other => other.children.exists(hasStringColumnUnder)
  }
}
