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

package org.apache.gluten.backendsapi.omni

import org.apache.gluten.config.GlutenConfig
import org.apache.gluten.datasources.orc.OmniOrcFileFormat
import org.apache.gluten.sql.shims.SparkShimLoader

import org.apache.spark.sql.catalyst.expressions.{
  And,
  Ascii,
  Attribute,
  CaseWhen,
  Coalesce,
  Concat,
  Contains,
  EndsWith,
  EqualNullSafe,
  EqualTo,
  Expression,
  GreaterThan,
  GreaterThanOrEqual,
  In,
  If,
  UnscaledValue,
  StringViewLiteral,
  StringViewToOmniVarcharCast,
  OmniVarcharToStringViewCast,
  InSet,
  IsNotNull,
  IsNull,
  Length,
  LessThan,
  LessThanOrEqual,
  Like,
  Literal,
  Lower,
  Not,
  Or,
  SortOrder,
  StartsWith,
  StringInstr,
  StringLocate,
  StringTrim,
  StringTrimLeft,
  StringTrimRight,
  Substring,
  Upper
}
import org.apache.spark.sql.catalyst.plans.{
  ExistenceJoin,
  FullOuter,
  Inner,
  InnerLike,
  JoinType,
  LeftAnti,
  LeftOuter,
  LeftSemi,
  RightOuter
}
import org.apache.spark.sql.execution.{
  ColumnarBroadcastExchangeExec,
  ExpandExec,
  FilterExec,
  ProjectExec,
  SortExec,
  SparkPlan,
  UnionExec
}
import org.apache.spark.sql.execution.aggregate.BaseAggregateExec
import org.apache.spark.sql.execution.datasources.WriteFilesExec
import org.apache.spark.sql.execution.datasources.orc.OrcFileFormat
import org.apache.spark.sql.execution.exchange.BroadcastExchangeExec
import org.apache.spark.sql.execution.joins.{
  BaseJoinExec,
  BroadcastHashJoinExec,
  BroadcastNestedLoopJoinExec,
  ShuffledHashJoinExec,
  SortMergeJoinExec
}
import org.apache.spark.sql.execution.window.WindowExec

/**
 * Closed-default StringView capability whitelist for the Omni backend. Nothing is StringView-capable
 * unless listed here; every unlisted operator or expression forces its string operands to VARCHAR.
 *
 * Window, WindowGroupLimit and Union preserve native StringView layouts with the master gate.
 * Join and Expand admission also obey their existing staged feature gates. Expression admission
 * mirrors native vector function registrations; result layout is inferred from value operands by
 * StringViewToOmniVarcharCast.producesStringView rather than from logical StringType alone.
 */
object StringViewCapability {

  /**
   * True if `plan`'s native path can consume StringView inputs (still subject to a per-expression
   * check for Filter/Project/Sort keys and join keys/conditions). Every other operator requires all
   * string inputs materialized to VARCHAR before it.
   */
  def operatorSupportsStringView(plan: SparkPlan): Boolean = plan match {
    case _: FilterExec | _: ProjectExec => true
    case _: SortExec => true
    case agg: BaseAggregateExec => aggregateSupportsStringView(agg)
    case join: ShuffledHashJoinExec => shuffledHashJoinSupportsStringView(join)
    case join: SortMergeJoinExec => sortMergeJoinSupportsStringView(join)
    case _: BroadcastExchangeExec | _: ColumnarBroadcastExchangeExec => broadcastSupportsStringView
    case join: BroadcastHashJoinExec => broadcastHashJoinSupportsStringView(join)
    case join: BroadcastNestedLoopJoinExec => broadcastNestedLoopJoinSupportsStringView(join)
    case _: WindowExec | _: UnionExec => GlutenConfig.get.enableOmniStringView
    case p if SparkShimLoader.getSparkShims.isWindowGroupLimitExec(p) =>
      GlutenConfig.get.enableOmniStringView
    case _: ExpandExec => expandSupportsStringView
    case write: WriteFilesExec => writeSupportsStringView(write)
    case _ => false
  }

  /**
   * True if `plan` is a real data operator whose native rel rejects StringView inputs, so every
   * still-StringView input column must be materialized to VARCHAR before it. EXPLICIT list (mirrors
   * the native validator's input-type-whitelisted rels + the conservative first-version additions).
   *
   * Operators that are NEITHER SV-capable NOR SV-rejecting — transitions/boundaries (RowToColumnar,
   * ColumnarToRow, InputIterator, WholeStageTransformer), the query-output wrapper (e.g.
   * DummyRowOutput), scans, and anything unrecognized — are TRANSPARENT: they pass StringView columns
   * through unchanged and MUST NOT trigger a downgrade. Downgrading before a transition inserts a
   * stray cast Project that gets stranded outside a whole-stage and crashes ("column support
   * mismatch"). Note these match vanilla physical operators; post-offload *ExecTransformer nodes are
   * transparent here because their SV inputs were already cast during the pre-transform pass.
   */
  def operatorRejectsStringView(plan: SparkPlan): Boolean = plan match {
    case p if SparkShimLoader.getSparkShims.isWindowGroupLimitExec(p) =>
      !GlutenConfig.get.enableOmniStringView
    case _: WindowExec | _: UnionExec => !GlutenConfig.get.enableOmniStringView
    case _: ExpandExec => !expandSupportsStringView
    case _: BroadcastExchangeExec | _: ColumnarBroadcastExchangeExec => !broadcastSupportsStringView
    // Without the write gate the native ORC writer (OrcColumnarBatchJniWriter) is not handed
    // Vector<StringView>, and other formats never are -- this runs pre-transform against the vanilla
    // Spark plan (StringViewFallbackRule is a preTransform rule), so match WriteFilesExec here, not
    // the post-transform Omni-specific write exec.
    case write: WriteFilesExec => !writeSupportsStringView(write)
    case agg: BaseAggregateExec => !aggregateSupportsStringView(agg)
    case join: ShuffledHashJoinExec => !shuffledHashJoinSupportsStringView(join)
    case join: SortMergeJoinExec => !sortMergeJoinSupportsStringView(join)
    case join: BroadcastHashJoinExec => !broadcastHashJoinSupportsStringView(join)
    case join: BroadcastNestedLoopJoinExec => !broadcastNestedLoopJoinSupportsStringView(join)
    case _: BaseJoinExec => true
    case _ => false
  }

  /**
   * Batch aggregate gate, covering HashAggregateExec/SortAggregateExec/ObjectHashAggregateExec
   * uniformly (all three route through the identical native path: Gluten's shared OffloadOthers
   * rule converts all of them via the same HashAggregateExecBaseTransformer.from(agg:
   * BaseAggregateExec) -> OmniHashAggregateExecTransformer -- there is no separate/weaker native
   * transformer for Sort/ObjectHashAggregate, so gating them identically to HashAggregateExec is
   * not a stretch of native capability, just catching up a Scala gate that was needlessly narrower
   * than what's actually offloaded). With the rollout flag enabled, every non-streaming instance of
   * any of the three may carry StringView inputs. Per-expression fallback remains responsible for
   * materializing only unsupported operands: StringView grouping keys and StringView predicates
   * nested in numeric aggregate arguments stay native, while aggregate functions that directly
   * consume a string value are still downgraded to VARCHAR. Structured Streaming stays closed
   * because its state-store representation has not been validated for type 26 (isStreaming is
   * defined on BaseAggregateExec itself, not just HashAggregateExec, so this check is uniform
   * across all three).
   */
  private def aggregateSupportsStringView(agg: BaseAggregateExec): Boolean = {
    GlutenConfig.get.enableOmniStringViewHashAggregate &&
    !agg.isStreaming
  }

  /**
   * Broadcast StringView is an all-or-nothing path. Keeping this separate from the BHJ fallback
   * validator makes the fallback rule protect standalone/reused broadcast exchanges as well as the
   * join itself. The master flag is included so callers of this capability API cannot accidentally
   * advertise type 26 while StringView is disabled globally.
   */
  // ExpandExec: each grouping set is a projection of bare attributes and literals; StringView passes
  // through as a zero-copy slice. StringViewFallbackRule still decides per output column (a column
  // whose projections are not all string attributes/literals keeps VARCHAR).
  def expandSupportsStringView: Boolean =
    GlutenConfig.get.enableOmniStringView && GlutenConfig.get.enableOmniStringViewExpand

  // Write gate (spark.omni.stringview.write.enabled): the Omni ORC string/char/varchar column writers
  // read StringView vectors directly, so data columns skip the VARCHAR cast before the write
  // (otherwise a wide CTAS into ORC casts every string column first). Partition and bucket columns
  // are still cast by StringViewFallbackRule: dynamic partitioning reads them row by row on the JVM
  // side.
  def writeSupportsStringView(write: WriteFilesExec): Boolean =
    GlutenConfig.get.enableOmniStringView && GlutenConfig.get.enableOmniStringViewWrite &&
      (write.fileFormat.isInstanceOf[OrcFileFormat] || write.fileFormat.isInstanceOf[OmniOrcFileFormat])

  private def broadcastSupportsStringView: Boolean =
    GlutenConfig.get.enableOmniStringView &&
      GlutenConfig.get.enableOmniStringViewBroadcastKey

  /**
   * Join-type set shared by every join surface's StringView gate below (Broadcast/SortMerge/
   * Shuffled hash). Proven first for BroadcastHashJoinExec; reused rather than re-derived per join
   * surface because deriving it fresh from each native validator's own type whitelist (Substrait
   * JoinRel_JoinType for SMJ, the hash-join validator for SHJ) risks a subtly wrong mapping -- these
   * enums don't correspond 1:1 to Catalyst's JoinType hierarchy. This set is a subset of what every
   * native validator already accepts, so reusing it is safe on the native-support side for all three
   * surfaces.
   */
  private def supportedJoinTypes(joinType: JoinType): Boolean = joinType match {
    case _: InnerLike | LeftOuter | RightOuter | FullOuter | LeftSemi | LeftAnti | _: ExistenceJoin =>
      true
    case _ => false
  }

  private def broadcastHashJoinSupportsStringView(join: BroadcastHashJoinExec): Boolean =
    broadcastSupportsStringView &&
      !join.isNullAwareAntiJoin &&
      supportedJoinTypes(join.joinType)

  // Omni's BNLJ build materializes an owned VectorBatch using the physical input type, and its
  // residual path uses ExprEval when the predicate is vectorizable. Restrict the capability to the
  // Catalyst join types that OmniBroadcastNestedLoopJoinExecTransformer maps to CrossRel; semi/anti
  // variants remain outside that native transformer and therefore stay a VARCHAR/fallback boundary.
  private def broadcastNestedLoopJoinSupportsStringView(join: BroadcastNestedLoopJoinExec): Boolean =
    broadcastSupportsStringView && (join.joinType match {
      case Inner | LeftOuter | RightOuter | FullOuter => true
      case _ => false
    })

  /**
   * SortMergeJoinExec gate, staged behind enableOmniStringViewSortMergeJoin (default false -- see
   * that flag's doc in GlutenConfig.scala for why: native's key-comparison machinery already handles
   * OMNI_STRING_VIEW correctly, but this path has not had a TPC-DS correctness pass yet). SMJ has no
   * null-aware-anti-join concept (that's exclusive to hash joins), so no isNullAwareAntiJoin check is
   * needed here.
   */
  private def sortMergeJoinSupportsStringView(join: SortMergeJoinExec): Boolean =
    GlutenConfig.get.enableOmniStringView &&
      GlutenConfig.get.enableOmniStringViewSortMergeJoin &&
      supportedJoinTypes(join.joinType)

  /**
   * ShuffledHashJoinExec gate. Inner was already unconditionally supported before this StringView
   * gap-closure pass (proven, no staging needed); non-Inner types are staged behind
   * enableOmniStringViewShuffledHashJoinNonInner (default false -- see that flag's doc in
   * GlutenConfig.scala for the native-readiness evidence). No isNullAwareAntiJoin check needed:
   * OmniShuffleHashJoinExecTransformer.genJoinParametersInternal() hardcodes it to 0/false
   * unconditionally (unlike BroadcastHashJoinExec's transformer, which actually derives and checks
   * it), so the concept is simply not live for this join surface today.
   */
  private def shuffledHashJoinSupportsStringView(join: ShuffledHashJoinExec): Boolean =
    join.joinType match {
      case Inner => true
      case other =>
        GlutenConfig.get.enableOmniStringView &&
          GlutenConfig.get.enableOmniStringViewShuffledHashJoinNonInner &&
          supportedJoinTypes(other)
    }

  /**
   * True if `expr`'s native implementation accepts StringView string operands. A node that returns
   * false forces its (transitive) string column operands to be downgraded to VARCHAR. Passthrough
   * (Attribute) and string Literal are always compatible: SV read-only functions register both
   * {SV,SV} and {SV,VARCHAR} overloads, so a VARCHAR literal beside an SV column resolves.
   */
  def expressionSupportsStringView(expr: Expression): Boolean = expr match {
    case _: Attribute | _: Literal | _: StringViewLiteral | _: OmniVarcharToStringViewCast => true
    // Boolean combinators have no string operands, so they never force a downgrade; keeping them
    // here lets a StringView column flow through IsNull/StartsWith/… under an And/Or/Not.
    case _: And | _: Or | _: Not => true
    case _: IsNull | _: IsNotNull => true
    // Native comparisons accept StringView columns and computed values. Literal layout is
    // aligned by the planner, and overload resolution uses the physical argument types.
    case _: EqualTo | _: EqualNullSafe | _: LessThan | _: LessThanOrEqual | _: GreaterThan |
        _: GreaterThanOrEqual =>
      true
    // In/InSet have a native StringView implementation for a physical StringView attribute and for
    // the explicitly declared SV-out expressions below. Catalyst keeps small constant lists as In
    // (rather than converting them to InSet), so permit that equivalent static form as well. Keep
    // dynamic In, custom trim characters, and every other computed expression closed-default.
    case in: In if in.list.forall(_.isInstanceOf[Literal]) => in.value match {
      case _: Attribute | _: Substring | _: Concat => true
      case trim: StringTrim if trim.trimStr.isEmpty => true
      case value if StringViewToOmniVarcharCast.producesStringView(
          value, a => StringViewToOmniVarcharCast.isPhysicalStringView(a)) => true
      case _ => false
    }
    case inSet: InSet => inSet.child match {
      case _: Attribute | _: Substring | _: Concat => true
      case trim: StringTrim if trim.trimStr.isEmpty => true
      case value if StringViewToOmniVarcharCast.producesStringView(
          value, a => StringViewToOmniVarcharCast.isPhysicalStringView(a)) => true
      case _ => false
    }
    case _: Length | _: Ascii => true
    // Read-only string funcs register both {SV,SV} and {SV,VARCHAR} overloads, so a VARCHAR literal
    // beside an SV column resolves natively.
    case _: StartsWith | _: EndsWith | _: Contains => true
    case _: Like => true
    case _: StringInstr | _: StringLocate => true
    case _: Concat => true
    case _: Substring => true
    case _: Upper => true
    // Lower has the identical native {OMNI_STRING_VIEW} -> OMNI_VARCHAR registration as Upper in
    // RegisterString.cpp -- this whitelist entry was simply missing,
    // not a native gap.
    case _: Lower => true
    case _: StringTrim | _: StringTrimLeft | _: StringTrimRight => true
    // SortOrder wraps the sort-key column with ordering/null-order metadata; native sort compares
    // the underlying StringView column directly.
    case _: SortOrder => true
    // CaseWhen is emitted as nested IF nodes.  IF has a native vectorized type-26 overload;
    // therefore both StringView predicates and homogeneous StringView branch values stay out of
    // the LLVM Codegen path. Mixed VARCHAR values use an explicit native promotion producer.
    case _: CaseWhen | _: If | _: UnscaledValue => true
    // The physical output decision is made by StringViewFallbackRule from every branch's metadata.
    // This admission only prevents an otherwise-native Coalesce from forcing its SV inputs to VARCHAR.
    case _: Coalesce => true
    case _ => false
  }

  /**
   * True if `expr`'s native implementation returns a physical StringView column (not VARCHAR). Used by
   * [[org.apache.spark.sql.catalyst.optimizer.StringViewFallbackRule]] to propagate SV metadata on
   * Project outputs and to select the OMNI_STRING_VIEW return-type overload at compile time.
   */
  def expressionProducesStringView(expr: Expression): Boolean = expr match {
    case _: Concat => true
    case _: Substring => true
    // Native SV-out trim overloads are 1-arg only (whitespace trim); custom trim chars still VARCHAR-out.
    case trim: StringTrim if trim.trimStr.isEmpty => true
    case trim: StringTrimLeft if trim.trimStr.isEmpty => true
    case trim: StringTrimRight if trim.trimStr.isEmpty => true
    // LowerUpperStringViewFunction (RegisterString.cpp) registers a true
    // {OMNI_STRING_VIEW} -> OMNI_STRING_VIEW overload, materializing case-converted bytes into a
    // fresh Vector<StringView> via the existing LowerFunction/UpperFunction case-conversion logic.
    case _: Upper => true
    case _: Lower => true
    case _ => false
  }
}
