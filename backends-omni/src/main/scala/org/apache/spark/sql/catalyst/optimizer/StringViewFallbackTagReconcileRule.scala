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

import org.apache.gluten.extension.columnar.FallbackTags

import org.apache.spark.sql.catalyst.expressions.{AttributeReference, StringViewToOmniVarcharCast}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.types.StringType

// Post-fallback-decision cleanup rule. StringViewFallbackRule (pre-transform) marks columns
// physical-StringView based on operator/expression SHAPE only (e.g. HashAggregateExec's grouping-key
// shape) -- it runs before Gluten's real native-offload validation (AddFallbackTags), so it cannot
// know whether an operator will actually be rejected by that validator for an unrelated reason (e.g.
// a CASE WHEN inside an aggregate function fails SubstraitToOmniPlanValidator even though the
// grouping key shape looked SV-safe). When that happens, the operator runs as plain Spark ROW
// execution -- real UTF8String data, never touched by any native StringView machinery -- but its
// output Attributes may still carry the stale physical-StringView marker from the earlier optimistic
// pass. If that output later re-enters native execution (RowToOmniColumnarExec feeding a downstream
// native operator), R2C's StringView flag is all-or-nothing per batch schema
// (RowToOmniColumnarExec.scala's `stringViewEnabled`), so the stale marker alone flips the whole batch
// into an incorrect StringView conversion attempt -- confirmed root cause of a reproducible native
// SIGSEGV in VectorBatch::CalculateTotalSize() when combined with a forced ShuffledHashJoinExec.
//
// Fix: once AddFallbackTags has decided a node is FallbackTags-tagged (guaranteed to run as vanilla
// Spark, per FallbackTags.nonEmpty's contract), rewrite that node's own expression fields (not its
// child's -- the marker belongs to whatever Attribute objects THIS node's output derives from) so any
// StringType attribute carrying the physical-StringView marker gets it cleared back to VARCHAR.
// AttributeReference.withMetadata preserves exprId (same technique StringViewFallbackRule.markStringView
// already relies on to ADD the marker), so this needs no cast expression and no Project wrapper --
// purely a schema-metadata correction, not a data transformation. Registered via injectPostTransform
// in OmniRuleApi.scala, which runs after AddFallbackTags/offload within the same transform phase (see
// HeuristicTransform.scala's `Seq(rewrite, validate, offload)`), so tags are live when this runs.
case class StringViewFallbackTagReconcileRule() extends Rule[SparkPlan] {
  override def apply(plan: SparkPlan): SparkPlan = plan.transformUp {
    case p if FallbackTags.nonEmpty(p) =>
      p.transformExpressionsUp {
        case attr: AttributeReference
            if attr.dataType == StringType && StringViewToOmniVarcharCast.isPhysicalStringView(attr) =>
          attr.withMetadata(StringViewToOmniVarcharCast.varcharMetadata(attr.metadata))
      }
  }
}
