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

import org.apache.gluten.config.GlutenConfig
import org.apache.gluten.expression.{
  ConverterUtils,
  ExpressionConverter
}
import org.apache.gluten.substrait.`type`.OmniStringViewTypeNode
import org.apache.gluten.test.AnnotatedPlanSnapshot

import org.apache.spark.SparkFunSuite
import org.apache.spark.sql.catalyst.expressions.{
  Alias,
  Ascending,
  AttributeReference,
  CaseWhen,
  Concat,
  Coalesce,
  If,
  In,
  Lower,
  OmniVarcharToStringViewCast,
  EqualNullSafe,
  EqualTo,
  Expression,
  GreaterThan,
  GreaterThanOrEqual,
  InitCap,
  LessThan,
  LessThanOrEqual,
  Literal,
  SortOrder,
  StartsWith,
  StringTrim,
  StringViewLiteral,
  StringViewToOmniVarcharCast,
  Substring,
  Upper
}
import org.apache.spark.sql.catalyst.plans.physical.HashPartitioning
import org.apache.spark.sql.execution.adaptive.ShuffleQueryStageExec
import org.apache.spark.sql.execution.datasources.WriteFilesExec
import org.apache.spark.sql.execution.datasources.orc.OrcFileFormat
import org.apache.spark.sql.execution.exchange.{ReusedExchangeExec, ShuffleExchangeExec}
import org.apache.spark.sql.execution.{
  ExpandExec,
  FilterExec,
  LocalTableScanExec,
  ProjectExec,
  SortExec,
  SparkPlan,
  UnionExec
}
import org.apache.spark.sql.execution.aggregate.HashAggregateExec
import org.apache.spark.sql.execution.window.WindowExec
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{
  IntegerType,
  Metadata,
  StringType
}

class StringViewFallbackRuleSuite extends SparkFunSuite with AnnotatedPlanSnapshot {

  // The rule runs on hand-built physical plans (no execution), so these snapshots are fully
  // deterministic. Each tree shows every string column's physical type (SV vs VARCHAR) and where a
  // fallback cast lands -- the whole behavior of the rule in one readable block.

  test("Window preserves native StringView partition and payload") {
    withFallbackSmokeEnabled {
      val (s, id, child) = scanLeaf()
      val window = WindowExec(Nil, Seq(s), Seq(SortOrder(id, Ascending)), child)

      val rewritten = StringViewFallbackRule().apply(window)

      assertPlan(
        rewritten,
        """|WindowExec  str[s:SV]
           |  LocalTableScanExec  str[s:SV]
           |""".stripMargin)
    }
  }

  // ROLLUP(s): grouping set 0 keeps `s`, grouping set 1 rolls it up to null; `gid` is the grouping id.
  private def rollupExpand(child: SparkPlan, s: AttributeReference, id: AttributeReference)
      : (ExpandExec, AttributeReference) = {
    val sOut = AttributeReference("s_rollup", StringType)()
    val gid = AttributeReference("gid", IntegerType, nullable = false)()
    val projections = Seq(
      Seq(s, id, Literal(0)),
      Seq(Literal(null, StringType), id, Literal(1)))
    (ExpandExec(projections, Seq(sOut, id, gid), child), sOut)
  }

  test("Expand position mixing StringView and a non-StringView expression stays VARCHAR") {
    withExpandEnabled {
      val (s, t, child) = scanTwoStringLeaf("s", "t")
      val out = AttributeReference("st", StringType)()
      val gid = AttributeReference("gid", IntegerType, nullable = false)()
      // InitCap has no StringView implementation, so this position cannot be StringView in every
      // grouping set; the StringView attributes feeding it are materialized before the Expand.
      val expand =
        ExpandExec(Seq(Seq(s, Literal(0)), Seq(InitCap(t), Literal(1))), Seq(out, gid), child)

      val rewritten = StringViewFallbackRule().apply(expand).asInstanceOf[ExpandExec]

      assert(rewritten.child.isInstanceOf[ProjectExec], rewritten.treeString)
      assert(!StringViewToOmniVarcharCast.isPhysicalStringView(rewritten.output.head))
    }
  }

  test("Sort over a string key keeps StringView (no cast)") {
    withFallbackSmokeEnabled {
      val (s, _, child) = scanLeaf()
      val sort = SortExec(Seq(SortOrder(s, Ascending)), global = true, child)

      val rewritten = StringViewFallbackRule().apply(sort)

      assertPlan(
        rewritten,
        """|SortExec  str[s:SV]
           |  LocalTableScanExec  str[s:SV]
           |""".stripMargin)
    }
  }

  test("fallback rule is idempotent") {
    withFallbackSmokeEnabled {
      val (s, _, child) = scanLeaf()
      val sort = SortExec(Seq(SortOrder(s, Ascending)), global = true, child)

      val once = StringViewFallbackRule().apply(sort)
      val twice = StringViewFallbackRule().apply(once)

      // Applying the rule a second time is a no-op: `twice` is byte-identical to `once` (no cast,
      // Sort is SV-capable). The shared expected snapshot proves both.
      val expected =
        """|SortExec  str[s:SV]
           |  LocalTableScanExec  str[s:SV]
           |""".stripMargin
      assertPlan(once, expected)
      assertPlan(twice, expected)
    }
  }

  test("no root cast: still-StringView root output is left for C2R") {
    withFallbackSmokeEnabled {
      val (_, _, child) = scanLeaf()

      // Root StringView column is consumed by OmniColumnarToRow directly; the rule must not insert a
      // boundary cast at the plan root -- `s` stays SV.
      val rewritten = StringViewFallbackRule().apply(child)

      assertPlan(
        rewritten,
        """|LocalTableScanExec  str[s:SV]
           |""".stripMargin)
    }
  }

  test("Filter over an SV-capable predicate keeps StringView (no cast)") {
    withFallbackSmokeEnabled {
      val (s, _, child) = scanLeaf()
      val filter = FilterExec(StartsWith(s, Literal("x")), child)

      val rewritten = StringViewFallbackRule().apply(filter)

      // StartsWith has a native StringView overload -> `s` stays SV, no boundary cast anywhere.
      assertPlan(
        rewritten,
        """|FilterExec  str[s:SV]
           |  LocalTableScanExec  str[s:SV]
           |""".stripMargin)
    }
  }

  test("Project passthrough keeps StringView (no cast)") {
    withFallbackSmokeEnabled {
      val (s, id, child) = scanLeaf()
      val project = ProjectExec(Seq(s, id), child)

      val rewritten = StringViewFallbackRule().apply(project)

      assertPlan(
        rewritten,
        """|ProjectExec  str[s:SV]
           |  LocalTableScanExec  str[s:SV]
           |""".stripMargin)
    }
  }

  test("Project with substr keeps StringView on output (SV-out)") {
    withFallbackSmokeEnabled {
      val (s, _, child) = scanLeaf()
      val project = ProjectExec(Seq(Alias(Substring(s, Literal(1), Literal(3)), "sub")()), child)

      val rewritten = StringViewFallbackRule().apply(project)

      assertPlan(
        rewritten,
        """|ProjectExec  str[sub:SV]
           |  LocalTableScanExec  str[s:SV]
           |""".stripMargin)
    }
  }

  test("Project with trim keeps StringView on output (SV-out)") {
    withFallbackSmokeEnabled {
      val (s, _, child) = scanLeaf()
      val project = ProjectExec(Seq(Alias(StringTrim(s), "trimmed")()), child)

      val rewritten = StringViewFallbackRule().apply(project)

      assertPlan(
        rewritten,
        """|ProjectExec  str[trimmed:SV]
           |  LocalTableScanExec  str[s:SV]
           |""".stripMargin)
    }
  }

  test("Project substr output stays StringView through Sort") {
    withFallbackSmokeEnabled {
      val (s, _, child) = scanLeaf()
      val project = ProjectExec(Seq(Alias(Substring(s, Literal(1), Literal(3)), "sub")()), child)
      val sort = SortExec(Seq(SortOrder(project.output.head, Ascending)), global = true, project)

      val rewritten = StringViewFallbackRule().apply(sort)

      assertPlan(
        rewritten,
        """|SortExec  str[sub:SV]
           |  ProjectExec  str[sub:SV]
           |    LocalTableScanExec  str[s:SV]
           |""".stripMargin)
    }
  }

  test("Project with a non-SV expression downgrades only the fed column") {
    withFallbackSmokeEnabled {
      val (s, _, child) = scanLeaf()
      // initcap has no StringView overload -> the column feeding it must be materialized to VARCHAR,
      // via a boundary ProjectExec below the initcap Project. (lower/upper now have native
      // StringView overloads and keep StringView, see the "Project with upper" test.)
      val project = ProjectExec(Seq(Alias(InitCap(s), "lc")()), child)

      val rewritten = StringViewFallbackRule().apply(project)

      assertPlan(
        rewritten,
        """|ProjectExec  str[lc:VARCHAR]
           |  ProjectExec  str[s:VARCHAR]  cast->VARCHAR[s]
           |    LocalTableScanExec  str[s:SV]
           |""".stripMargin)
    }
  }

  // markSources's FileSourceScanExec-over-ORC branch needs a real HadoopFsRelation (SparkSession +
  // FileIndex), which is beyond what this lightweight SparkFunSuite constructs by hand; it is
  // covered end-to-end by the TPC-DS ORC-backed correctness run instead, not by a plan-snapshot
  // unit test here.

  test("root output does not double cast an already-materialized column") {
    withFallbackSmokeEnabled {
      // Sort itself is now SV-capable, so a bare SV sort key no longer produces any cast -- use
      // InitCap(s) (not SV-capable) to force exactly one boundary cast feeding it, then sort on
      // InitCap's (already-VARCHAR) output to check the root pass does not add a second cast.
      val (s, _, child) = scanLeaf()
      val project = ProjectExec(Seq(Alias(InitCap(s), "lc")()), child)
      val sort = SortExec(Seq(SortOrder(project.output.head, Ascending)), global = true, project)

      val rewritten = StringViewFallbackRule().apply(sort)

      // Exactly one cast Project (feeding Lower); the root pass does not add a second.
      assertPlan(
        rewritten,
        """|SortExec  str[lc:VARCHAR]
           |  ProjectExec  str[lc:VARCHAR]
           |    ProjectExec  str[s:VARCHAR]  cast->VARCHAR[s]
           |      LocalTableScanExec  str[s:SV]
           |""".stripMargin)
    }
  }

  test("Project with concat keeps StringView on output (SV-out)") {
    withFallbackSmokeEnabled {
      val (s, _, child) = scanLeaf()
      val project = ProjectExec(Seq(Alias(Concat(Seq(s, Literal("-"))), "joined")()), child)

      val rewritten = StringViewFallbackRule().apply(project)

      assertPlan(
        rewritten,
        """|ProjectExec  str[joined:SV]
           |  LocalTableScanExec  str[s:SV]
           |""".stripMargin)
    }
  }

  test("Project concat output stays StringView through Sort") {
    withFallbackSmokeEnabled {
      val (s, _, child) = scanLeaf()
      val project = ProjectExec(Seq(Alias(Concat(Seq(s, Literal("-"))), "joined")()), child)
      val sort = SortExec(Seq(SortOrder(project.output.head, Ascending)), global = true, project)

      val rewritten = StringViewFallbackRule().apply(sort)

      assertPlan(
        rewritten,
        """|SortExec  str[joined:SV]
           |  ProjectExec  str[joined:SV]
           |    LocalTableScanExec  str[s:SV]
           |""".stripMargin)
    }
  }

  test("fallback cast downgrades to standard varchar (variation 0)") {
    val s = AttributeReference("s", StringType)()

    val transformer = ExpressionConverter.replaceWithExpressionTransformer(
      StringViewToOmniVarcharCast(s),
      Seq(s))
    val proto = transformer
      .doTransform(new java.util.HashMap[String, java.lang.Long]())
      .toProtobuf

    assert(proto.hasCast)
    assert(proto.getCast.getType.hasString)
    // Downgrade target is plain VARCHAR, i.e. variation 0 — never the StringView variation.
    assert(proto.getCast.getType.getString.getTypeVariationReference == 0)
  }

  test("string_view_literal emits substrait literal with type_variation_reference 21") {
    val transformer = ExpressionConverter.replaceWithExpressionTransformer(
      StringViewLiteral(Literal("zzz")),
      Seq.empty)
    val proto = transformer
      .doTransform(new java.util.HashMap[String, java.lang.Long]())
      .toProtobuf

    assert(proto.hasLiteral, s"expected a Literal node, got: $proto")
    assert(proto.getLiteral.hasString, s"expected a string literal, got: ${proto.getLiteral}")
    assert(proto.getLiteral.getString == "zzz")
    assert(
      proto.getLiteral.getTypeVariationReference ==
        OmniStringViewTypeNode.OMNI_STRING_VIEW_TYPE_VARIATION_REFERENCE,
      s"expected StringView literal variation 21, got ${proto.getLiteral.getTypeVariationReference}")
  }

  test("getTypeNode emits stringview variation 21 for physical-stringview attribute, 0 otherwise") {
    val plain = AttributeReference("s", StringType)()
    val stringView = AttributeReference(
      "s",
      StringType,
      nullable = true,
      metadata = StringViewToOmniVarcharCast.stringViewMetadata(Metadata.empty))()

    // Closed default: an unmarked StringType column is standard VARCHAR (variation 0).
    assert(ConverterUtils.getTypeNode(plain).toProtobuf.getString.getTypeVariationReference == 0)
    assert(
      ConverterUtils.getTypeNode(stringView).toProtobuf.getString.getTypeVariationReference ==
        OmniStringViewTypeNode.OMNI_STRING_VIEW_TYPE_VARIATION_REFERENCE)
    assert(
      ConverterUtils
        .collectAttributeTypeNodes(Seq(stringView))
        .get(0)
        .toProtobuf
        .getString
        .getTypeVariationReference ==
        OmniStringViewTypeNode.OMNI_STRING_VIEW_TYPE_VARIATION_REFERENCE)
  }

  // TPC-DS q83: `i_item_id AS item_id` over a StringView grouping key must be declared StringView,
  // or downstream codegen reads the StringView vector with the VARCHAR layout.
  test("Aggregate result alias of a StringView grouping key is declared StringView") {
    withHashAggregateEnabled {
      val (s, _, child) = scanLeaf()
      val itemId = Alias(s, "item_id")(explicitMetadata = Some(Metadata.empty))
      val agg = HashAggregateExec(None, false, None, Seq(s), Nil, Nil, 0, Seq(itemId), child)
      val rewritten = StringViewFallbackRule().apply(agg).asInstanceOf[HashAggregateExec]
      val output = rewritten.output.head
      assert(output.exprId == itemId.exprId)
      assert(StringViewToOmniVarcharCast.isPhysicalStringView(output), rewritten.treeString)
    }
  }

  // q36 shape: CASE WHEN grouping(i_class) = 0 THEN i_category END over a StringView column. Native
  // `if` is {BOOL,SV,SV} only, so the literal branch and the missing ELSE must be StringView literals.
  private def stringViewCaseWhenProject(): (AttributeReference, CaseWhen, ProjectExec) = {
    val (s, id, child) = scanLeaf()
    val caseWhen = CaseWhen(
      Seq(EqualTo(id, Literal(0)) -> s, EqualTo(id, Literal(1)) -> Literal("rolled_up")),
      None)
    (s, caseWhen, ProjectExec(Seq(Alias(caseWhen, "k")()), child))
  }

  test("Expand gate: StringView CaseWhen emits StringView literal branches and ELSE") {
    withExpandEnabled {
      val (s, _, project) = stringViewCaseWhenProject()
      val rewritten = StringViewFallbackRule().apply(project).asInstanceOf[ProjectExec]
      val alias = rewritten.projectList.head.asInstanceOf[Alias]
      assert(StringViewToOmniVarcharCast.isPhysicalStringView(alias.metadata), rewritten.treeString)
      alias.child match {
        case CaseWhen(branches, Some(StringViewLiteral(Literal(null, StringType)))) =>
          assert(branches.head._2 == s)
          assert(branches(1)._2 == StringViewLiteral(Literal("rolled_up")))
        case other => fail(s"expected StringView literal branches, got $other")
      }
      val twice = StringViewFallbackRule().apply(rewritten).asInstanceOf[ProjectExec]
      assert(twice.projectList == rewritten.projectList, twice.treeString)
    }
  }

  // CTAS shape: a CTAS into ORC. With the write gate the data column s reaches the native ORC
  // writer as StringView; the dynamic-partition column p is still cast (read row by row on the JVM).
  test("ORC write keeps StringView data columns and casts the partition column") {
    withWriteEnabled {
      val (p, s, scan) = scanTwoStringLeaf("p", "s")
      val write = WriteFilesExec(scan, new OrcFileFormat, Seq(p), None, Map.empty, Map.empty)

      val rewritten = StringViewFallbackRule().apply(write).asInstanceOf[WriteFilesExec]

      rewritten.child match {
        case ProjectExec(list, _) =>
          val cast = list.collect { case Alias(StringViewToOmniVarcharCast(a: AttributeReference), _) => a.name }
          assert(cast == Seq("p"), rewritten.treeString)
        case other => fail(s"expected a cast Project for p, got ${other.treeString}")
      }
      assert(StringViewToOmniVarcharCast.isPhysicalStringView(rewritten.child.output.find(_.name == "s").get))
    }
  }

  // AQE reuse shape: the same Expand subtree planned over a fresh shuffle stage and over the AQE
  // reuse of it. The reused stage's output attributes come from a never-rule-processed subtree (no SV
  // marker), so without inheriting it the two copies were rewritten differently and AQE could not
  // reuse the exchange above them.
  test("reused shuffle stage inherits StringView so both copies rewrite identically") {
    withExpandEnabled {
      val (s, id, scan) = scanLeaf()
      val exchange = ShuffleExchangeExec(HashPartitioning(Seq(id), 4), scan)
      val fresh = ShuffleQueryStageExec(0, exchange, exchange.canonicalized)
      val s2 = AttributeReference("s", StringType)()
      val id2 = AttributeReference("id", IntegerType)()
      val reused = ShuffleQueryStageExec(1, ReusedExchangeExec(Seq(s2, id2), exchange), exchange.canonicalized)

      val overFresh = StringViewFallbackRule().apply(rollupExpand(fresh, s, id)._1)
      val overReused = StringViewFallbackRule().apply(rollupExpand(reused, s2, id2)._1)

      val reusedExpand = overReused.asInstanceOf[ExpandExec]
      assert(StringViewToOmniVarcharCast.isPhysicalStringView(reusedExpand.child.output.head), overReused.treeString)
      assert(reusedExpand.projections(1).head.isInstanceOf[StringViewLiteral], overReused.treeString)
      assert(overFresh.canonicalized == overReused.canonicalized, s"${overFresh.treeString}\n${overReused.treeString}")
    }
  }

  test("string column-column comparisons retain native StringView") {
    withFallbackSmokeEnabled {
      val comparisons: Seq[(Expression, Expression) => Expression] = Seq(
        EqualTo(_, _), EqualNullSafe(_, _), LessThan(_, _), LessThanOrEqual(_, _),
        GreaterThan(_, _), GreaterThanOrEqual(_, _))
      comparisons.foreach { compare =>
        val (s, t, child) = scanTwoStringLeaf("s", "t")
        val rewritten = StringViewFallbackRule().apply(FilterExec(compare(s, t), child))
        assert(rewritten.children.head.isInstanceOf[LocalTableScanExec], rewritten.treeString)
        assert(rewritten.output.exists(StringViewToOmniVarcharCast.isPhysicalStringView), rewritten.treeString)
      }
    }
  }

  test("filter comparisons with a native StringView shape keep StringView") {
    withFallbackSmokeEnabled {
      val shapes: Seq[(AttributeReference, AttributeReference) => Expression] = Seq(
        // physical StringView column vs an SV-out expression fed from one
        (s, t) => EqualTo(s, Upper(t)),
        (s, t) => LessThan(Upper(t), s),
        // two SV-out expressions
        (s, t) => EqualTo(Substring(s, Literal(1), Literal(2)), Upper(t)),
        // literal on the left, and a literal already marked StringView
        (s, _) => EqualTo(Literal("CA"), s),
        (s, _) => EqualTo(s, StringViewLiteral(Literal("NY"))))
      shapes.foreach { shape =>
        val (s, t, child) = scanTwoStringLeaf("s", "t")
        val rewritten = StringViewFallbackRule().apply(FilterExec(shape(s, t), child))
        assert(rewritten.children.head.isInstanceOf[LocalTableScanExec], rewritten.treeString)
      }
    }
  }

  test("reused stage clears stale StringView metadata when its producer emits VARCHAR") {
    withFallbackSmokeEnabled {
      val (s, id, scan) = scanLeaf()
      val value = Alias(StringViewToOmniVarcharCast(s), "s")()
      val producer = ProjectExec(Seq(value, id), scan)
      val exchange = ShuffleExchangeExec(HashPartitioning(Seq(id), 4), producer)
      val stale = AttributeReference("s", StringType, metadata = s.metadata)()
      val id2 = AttributeReference("id", IntegerType)()
      val stage = ShuffleQueryStageExec(1,
        ReusedExchangeExec(Seq(stale, id2), exchange), exchange.canonicalized)
      val rewritten = StringViewFallbackRule().apply(stage)
      assert(!StringViewToOmniVarcharCast.isPhysicalStringView(rewritten.output.head))
      assert(StringViewFallbackRule().apply(rewritten) == rewritten)
    }
  }

  test("Union emits native literals and promotes dynamic VARCHAR branches with an idempotent producer") {
    withFallbackSmokeEnabled {
      val (sv, _, scan) = scanLeaf()
      val native = ProjectExec(Seq(sv), scan)
      val literal = ProjectExec(Seq(Alias(Literal(null, StringType), "s")()), scan)
      val value = Alias(StringViewToOmniVarcharCast(sv), "s")()
      val vc = value.toAttribute
      val dynamic = ProjectExec(Seq(value), scan)
      val rewritten = StringViewFallbackRule().apply(UnionExec(Seq(native, literal, dynamic)))
        .asInstanceOf[UnionExec]
      assert(rewritten.children.forall(_.output.forall(StringViewToOmniVarcharCast.isPhysicalStringView)))
      val literalAlias = rewritten.children(1).asInstanceOf[ProjectExec].projectList.head.asInstanceOf[Alias]
      assert(literalAlias.child.isInstanceOf[StringViewLiteral])
      val dynamicAlias = rewritten.children(2).asInstanceOf[ProjectExec].projectList.head.asInstanceOf[Alias]
      assert(dynamicAlias.child.isInstanceOf[OmniVarcharToStringViewCast])
      assert(dynamicAlias.exprId == vc.exprId)
      assert(StringViewFallbackRule().apply(rewritten) == rewritten)
    }
  }

  test("If and Coalesce mark literal values and preserve native output metadata") {
    withFallbackSmokeEnabled {
      val (sv, _, scan) = scanLeaf()
      Seq[Expression](
        If(Literal(true), Upper(sv), Literal(null, StringType)),
        Coalesce(Seq(sv, Literal("fallback")))).foreach { expression =>
        val rewritten = StringViewFallbackRule().apply(ProjectExec(Seq(Alias(expression, "value")()), scan))
          .asInstanceOf[ProjectExec]
        assert(StringViewToOmniVarcharCast.isPhysicalStringView(rewritten.output.head))
        assert(rewritten.child.isInstanceOf[LocalTableScanExec])
        assert(rewritten.projectList.head.collect { case l: StringViewLiteral => l }.nonEmpty)
        assert(StringViewFallbackRule().apply(rewritten) == rewritten)
      }
    }
  }

  test("static In over a nested native producer retains StringView") {
    withFallbackSmokeEnabled {
      val (sv, _, scan) = scanLeaf()
      val rewritten = StringViewFallbackRule().apply(
        FilterExec(In(Lower(StringTrim(sv)), Seq(Literal("x"), Literal(null, StringType))), scan))
      assert(rewritten.children.head.isInstanceOf[LocalTableScanExec])
      assert(StringViewToOmniVarcharCast.isPhysicalStringView(rewritten.output.head))
    }
  }

  test("native VARCHAR producer emits StringView cast target variation 21") {
    withFallbackSmokeEnabled {
      val s = AttributeReference("s", StringType)()
      val proto = ExpressionConverter.replaceWithExpressionTransformer(OmniVarcharToStringViewCast(s), Seq(s))
        .doTransform(new java.util.HashMap[String, java.lang.Long]()).toProtobuf
      assert(proto.hasCast)
      assert(proto.getCast.getType.getString.getTypeVariationReference == 21)
    }
  }

  private def scanLeaf(): (AttributeReference, AttributeReference, SparkPlan) = {
    // Mark the string column as physical StringView so the marker-driven rule treats it as SV and
    // inserts the boundary cast. Unmarked StringType is VARCHAR (closed default) and is never cast.
    val s = AttributeReference(
      "s",
      StringType,
      nullable = true,
      metadata = StringViewToOmniVarcharCast.stringViewMetadata(Metadata.empty))()
    val id = AttributeReference("id", IntegerType)()
    (s, id, LocalTableScanExec(Seq(s, id), Nil))
  }

  private def scanTwoStringLeaf(
      leftName: String,
      rightName: String): (AttributeReference, AttributeReference, SparkPlan) = {
    def sv(name: String): AttributeReference =
      AttributeReference(
        name,
        StringType,
        nullable = true,
        metadata = StringViewToOmniVarcharCast.stringViewMetadata(Metadata.empty))()
    val left = sv(leftName)
    val right = sv(rightName)
    (left, right, LocalTableScanExec(Seq(left, right), Nil))
  }

  private def withFallbackSmokeEnabled[T](f: => T): T = {
    val conf = new SQLConf
    conf.setConfString(GlutenConfig.ENABLE_OMNI_STRING_VIEW.key, "true")
    SQLConf.withExistingConf(conf)(f)
  }

  private def withExpandEnabled[T](f: => T): T = {
    val conf = new SQLConf
    conf.setConfString(GlutenConfig.ENABLE_OMNI_STRING_VIEW.key, "true")
    conf.setConfString("spark.omni.stringview.expand.enabled", "true")
    SQLConf.withExistingConf(conf)(f)
  }

  private def withWriteEnabled[T](f: => T): T = {
    val conf = new SQLConf
    conf.setConfString(GlutenConfig.ENABLE_OMNI_STRING_VIEW.key, "true")
    conf.setConfString("spark.omni.stringview.write.enabled", "true")
    SQLConf.withExistingConf(conf)(f)
  }

  // Batch HashAggregate: master switch plus the aggregate flag (default true; explicit here for
  // readability at call sites that want to be explicit about testing the "on" behavior).
  private def withHashAggregateEnabled[T](f: => T): T = {
    val conf = new SQLConf
    conf.setConfString(GlutenConfig.ENABLE_OMNI_STRING_VIEW.key, "true")
    conf.setConfString("spark.omni.stringview.hashAggregate.enabled", "true")
    SQLConf.withExistingConf(conf)(f)
  }
}
