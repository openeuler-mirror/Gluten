/*
 * Copyright (c) Huawei Technologies Co., Ltd. 2026-2026. All rights reserved.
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

import org.apache.spark.SparkFunSuite
import org.apache.gluten.execution.LimitExecTransformer
import org.apache.spark.sql.catalyst.expressions.{AttributeReference, StringViewToOmniVarcharCast}
import org.apache.spark.sql.execution.{ColumnarToRowExec, LeafExecNode, ProjectExec, ReusedSubqueryExec, RowToColumnarExec, SubqueryExec}
import org.apache.spark.sql.types.{Metadata, StringType}
import org.json4s._
import org.json4s.jackson.JsonMethods._

class StringViewAuditSuite extends SparkFunSuite {
  private val valid = parse("""{"native":{"schema_version":1,"mode":"strict","edges":[
    {"edge":"scan/output","expected":[{"id":26}],"actual":[{"id":26}],
     "status":"PASS","rows":1,"batches":1,"errors":[]}]}}""")

  test("with the audit off the per-batch gate is closed and checkBatch is a no-op") {
    // Outside a task the mode comes from the (default, off) SQLConf. A null batch handle would fail
    // any real check, so returning cleanly proves the per-batch hook does nothing.
    assert(StringViewAudit.batchMode == "off")
    assert(!StringViewAudit.enabled)
    StringViewAudit.checkBatch(0L, "shuffle/write/0")
    StringViewAudit.observeEmptyOutput(0L)
  }

  test("complete strict runtime evidence passes; missing evidence cannot pass") {
    assert(StringViewAudit.runtimeFailures(Seq(valid)).isEmpty)
    assert(StringViewAudit.runtimeFailures(Nil).nonEmpty)
    assert(StringViewAudit.runtimeFailures(Seq(JObject())).nonEmpty)
  }

  test("unobserved, mismatch, report-only and incompatible evidence fail closed") {
    val raw = compact(render(valid))
    Seq(raw.replace("PASS", "UNOBSERVED"), raw.replace("PASS", "FAIL"),
      raw.replace("strict", "report"), raw.replace("\"schema_version\":1", "\"schema_version\":0"),
      raw.replace("\"expected\":[{\"id\":26}]", "\"expected\":null")).foreach { json =>
      assert(StringViewAudit.runtimeFailures(Seq(parse(json))).nonEmpty, json)
    }
  }

  test("an empty partition does not erase an edge observed in another successful task") {
    val empty = parse(compact(render(valid)).replace("PASS", "UNOBSERVED")
      .replace("\"actual\":[{\"id\":26}]", "\"actual\":null").replace("\"rows\":1", "\"rows\":0"))
    assert(StringViewAudit.runtimeFailures(Seq(empty)).nonEmpty)
    assert(StringViewAudit.runtimeFailures(Seq(empty, valid)).isEmpty)
  }

  test("native VARCHAR and audit errors cannot be hidden by a success status") {
    val error = valid transformField {
      case ("errors", _) => "errors" -> JArray(List(JString("actual VARCHAR")))
    }
    assert(StringViewAudit.runtimeFailures(Seq(error)).exists(_.contains("VARCHAR")))
    val varchar = compact(render(valid)).replace("\"actual\":[{\"id\":26}]", "\"actual\":[{\"id\":15}]")
    assert(StringViewAudit.runtimeFailures(Seq(parse(varchar))).exists(_.contains("PHYSICAL_TYPE")))
  }

  test("superseded stage attempts cannot contribute coverage") {
    val old = parse("""{"stage":1,"stage_attempt":0,"attempt":2}""")
    val current = parse("""{"stage":1,"stage_attempt":1,"attempt":3}""")
    val other = parse("""{"stage":2,"stage_attempt":0,"attempt":4}""")
    assert(StringViewAudit.latestStageAttempts(Seq(old, current, other)).toSet == Set(current, other))
  }

  test("native task without boundary evidence is incomplete") {
    val native = parse("""{"attempt":7,"native":{},"mapping":{"spark_root_id":1}}""")
    val boundary = parse("""{"attempt":7,"boundary":{}}""")
    assert(StringViewAudit.coverageFailures(null, Seq(native)).nonEmpty)
    assert(StringViewAudit.coverageFailures(null, Seq(native, boundary)).isEmpty)
  }

  test("reached but empty JNI output is UNOBSERVED, never fabricated type coverage") {
    val edge = StringViewAudit.exhaustedOutputEdge("jni/output/42")
    assert((edge \ "status") == JString("UNOBSERVED"))
    assert((edge \ "actual") == JNull)
    val empty = JObject("attempt" -> JInt(7), "boundary" -> JObject(
      "schema_version" -> JInt(1), "mode" -> JString("strict"), "edges" -> JArray(List(edge))))
    assert(StringViewAudit.runtimeFailures(Seq(empty)).exists(_.startsWith("UNOBSERVED:")))
    val observed = parse("""{"attempt":8,"boundary":{"schema_version":1,"mode":"strict",
      "edges":[{"edge":"jni/output/99","actual":[{"id":26}],"expected":null,
      "status":"PASS","rows":1,"batches":1,"errors":[]}]}}""")
    assert(StringViewAudit.runtimeFailures(Seq(empty, observed)).isEmpty)
    val bad = parse(compact(render(observed)).replace("\"id\":26", "\"id\":15"))
    assert(StringViewAudit.runtimeFailures(Seq(empty, bad)).nonEmpty)
    val native = parse("""{"attempt":7,"native":{},"mapping":{"spark_root_id":1}}""")
    assert(StringViewAudit.coverageFailures(null, Seq(native)).nonEmpty)
    assert(StringViewAudit.coverageFailures(null, Seq(native, empty)).isEmpty)
    assert(StringViewAudit.runtimeFailures(Seq(native, empty)).nonEmpty)
  }

  test("TopN fused kernel lineage covers retained nodes, not missing or independent stages") {
    val leaf = OmniAuditLeaf(sv = true)
    val original = LimitExecTransformer(leaf, 0, 100)
    val replacement = LimitExecTransformer(original, 0, 10)
    val ids = OmniMetricsApiImpl.kernelNodeIds(replacement)
    assert(ids == Seq(replacement.id, original.id))
    assert(!ids.contains(leaf.id)) // non-TransformSupport is an execution boundary
    val record = parse(s"""{"native":{},"mapping":{"spark_root_id":${replacement.id},
      "spark_kernel_node_ids":[${ids.mkString(",")}]}}""")
    assert(StringViewAudit.kernelCoverageFailures(Set(original.id), Seq(record)).isEmpty)
    assert(StringViewAudit.kernelCoverageFailures(Set(leaf.id), Seq(record)).nonEmpty)
    assert(StringViewAudit.kernelCoverageFailures(Set(original.id), Nil).nonEmpty)
    assert(StringViewAudit.runtimeFailures(Seq(record)).nonEmpty) // lineage is NOT type evidence
    val detached = LimitExecTransformer(RowToColumnarExec(original), 0, 5)
    assert(OmniMetricsApiImpl.kernelNodeIds(detached) == Seq(detached.id))
  }

  private case class OmniAuditLeaf(sv: Boolean) extends LeafExecNode {
    override val output = Seq(AttributeReference("s", StringType, metadata =
      if (sv) StringViewToOmniVarcharCast.stringViewMetadata(Metadata.empty) else Metadata.empty)())
    override def supportsColumnar: Boolean = true
    override protected def doExecute() = throw new UnsupportedOperationException("plan-only test")
  }

  test("final result C2R is allowed; internal row fallback is rejected") {
    val leaf = OmniAuditLeaf(sv = true)
    assert(StringViewAudit.planFailures(ColumnarToRowExec(leaf)).isEmpty)
    val rowProject = ProjectExec(leaf.output, ColumnarToRowExec(leaf))
    assert(StringViewAudit.planFailures(RowToColumnarExec(rowProject)).nonEmpty)
    assert(StringViewAudit.planFailures(OmniAuditLeaf(sv = false)).exists(_.contains("VARCHAR")))
  }

  test("scalar and reused subquery result sinks do not hide internal row fallback") {
    val leaf = OmniAuditLeaf(sv = true)
    val result = ColumnarToRowExec(leaf)
    val scalar = SubqueryExec("scalar-result", result)
    assert(StringViewAudit.planFailures(scalar).isEmpty)
    assert(StringViewAudit.planFailures(ReusedSubqueryExec(scalar)).isEmpty)
    val internal = SubqueryExec("not-a-result-boundary",
      RowToColumnarExec(ProjectExec(leaf.output, result)))
    assert(StringViewAudit.planFailures(internal).exists(_.contains("internal row boundary")))
    assert(StringViewAudit.planFailures(ReusedSubqueryExec(internal)).nonEmpty)
    assert(StringViewAudit.planFailures(SubqueryExec("bad-types", ColumnarToRowExec(
      OmniAuditLeaf(sv = false)))).exists(_.contains("VARCHAR")))
  }

  private class DriverProbe(var evidence: JValue = valid \ "native")
      extends StringViewAudit.DriverValidator {
    var checks = 0
    var closes = 0
    var failCheck = false
    var failSnapshot = false
    var failClose = false
    override def check(batch: Long, edge: String): Unit = {
      checks += 1
      require(batch == 42L)
      if (failCheck) throw new IllegalStateException("actual VARCHAR")
    }
    override def snapshot(): JValue = {
      if (failSnapshot) throw new IllegalStateException("snapshot failed")
      evidence
    }
    override def close(): Unit = {
      closes += 1
      if (failClose) throw new IllegalStateException("close failed")
    }
  }

  test("driver boundary records real checked evidence with no invented task attempt") {
    val run = new StringViewAudit.DriverRun("q12:test", "strict")
    val probe = new DriverProbe
    val boundary = new StringViewAudit.DriverBoundary(Some(run), "broadcast/rows/7", "24", probe)
    boundary.check(42L)
    boundary.finish(success = true)
    val records = run.seal()
    assert(records.size == 1 && probe.checks == 1 && probe.closes == 1)
    assert((records.head \ "scope") == JString("driver"))
    assert((records.head \ "query_token") == JString("q12:test"))
    assert((records.head \ "attempt") == JNothing)
    assert(StringViewAudit.runtimeFailures(records).isEmpty)
    assert(StringViewAudit.latestStageAttempts(records) == records)
    intercept[IllegalArgumentException](boundary.check(42L))
    intercept[IllegalArgumentException](boundary.finish(success = true))
    assert(probe.closes == 1)
  }

  test("empty driver invocation is UNOBSERVED and cannot borrow another invocation's coverage") {
    val run = new StringViewAudit.DriverRun("q12:empty", "strict")
    val empty = new DriverProbe(parse("""{"schema_version":1,"mode":"strict","edges":[]}"""))
    new StringViewAudit.DriverBoundary(Some(run), "broadcast/rows/7", "24", empty)
      .finish(success = true)
    val probe = new DriverProbe
    val observed = new StringViewAudit.DriverBoundary(Some(run), "broadcast/rows/7", "24", probe)
    observed.check(42L)
    observed.finish(success = true)
    val records = run.seal()
    assert(StringViewAudit.runtimeFailures(records).exists(_.startsWith("UNOBSERVED:driver:")))
    assert(((records.head \ "boundary" \ "edges")(0) \ "actual") == JNull)
    assert(empty.closes == 1 && probe.closes == 1)
  }

  test("driver invocation without completion or provenance fails closed") {
    val run = new StringViewAudit.DriverRun("q12:missing", "strict")
    run.start("broadcast/rows/7", "24")
    assert(StringViewAudit.runtimeFailures(run.seal()).contains("DRIVER_BOUNDARY_NOT_COMPLETED"))
    intercept[IllegalArgumentException](run.start("broadcast/rows/7", "24"))
    val other = new StringViewAudit.DriverRun("q12:other", "strict")
    intercept[IllegalArgumentException](other.start("broadcast/rows/7", ""))
    intercept[IllegalStateException] {
      StringViewAudit.withDriverBoundary("q12:unknown-token", "24", "broadcast/rows/7")(_ => ())
    }
    val probe = new DriverProbe
    new StringViewAudit.DriverBoundary(Some(other), "broadcast/rows/7", "24", probe)
      .finish(success = true)
    val missing = other.seal().head transformField { case ("query_token", _) => "query_token" -> JNull }
    assert(StringViewAudit.runtimeFailures(Seq(missing)).exists(_.startsWith("DRIVER_PROVENANCE")))
  }

  test("driver type failures and snapshot errors release JNI state and cannot pass") {
    val run = new StringViewAudit.DriverRun("q12:error", "strict")
    val probe = new DriverProbe
    probe.failCheck = true
    val bad = new StringViewAudit.DriverBoundary(Some(run), "broadcast/rows/7", "24", probe)
    intercept[IllegalStateException](bad.check(42L))
    // Even if a caller catches the validation error, success=true cannot erase it.
    bad.finish(success = true)
    assert(StringViewAudit.runtimeFailures(run.seal()).contains("DRIVER_BOUNDARY_NOT_COMPLETED"))
    assert(probe.closes == 1)
    val snapshotRun = new StringViewAudit.DriverRun("q12:snapshot", "strict")
    val failedSnapshot = new DriverProbe
    failedSnapshot.failSnapshot = true
    val boundary = new StringViewAudit.DriverBoundary(Some(snapshotRun), "broadcast/rows/8", "24", failedSnapshot)
    intercept[IllegalStateException](boundary.finish(success = true))
    assert(failedSnapshot.closes == 1)
    assert(StringViewAudit.runtimeFailures(snapshotRun.seal()).nonEmpty)
    val closeRun = new StringViewAudit.DriverRun("q12:close", "strict")
    val failedClose = new DriverProbe
    failedClose.failClose = true
    val closing = new StringViewAudit.DriverBoundary(Some(closeRun), "broadcast/rows/9", "24", failedClose)
    closing.check(42L)
    intercept[IllegalStateException](closing.finish(success = true))
    assert(failedClose.closes == 1)
    assert(StringViewAudit.runtimeFailures(closeRun.seal()).contains("DRIVER_BOUNDARY_NOT_COMPLETED"))
  }

  test("driver records cannot substitute for task boundary or native kernel evidence") {
    val run = new StringViewAudit.DriverRun("q12:separate", "strict")
    val probe = new DriverProbe
    val boundary = new StringViewAudit.DriverBoundary(Some(run), "broadcast/rows/7", "24", probe)
    boundary.check(42L)
    boundary.finish(success = true)
    // A colliding/malformed task attempt on a driver record must not cover task 7.
    val driver = run.seal().head merge parse("""{"attempt":7}""")
    val native = parse("""{"attempt":7,"native":{},"mapping":{"spark_root_id":1}}""")
    assert(StringViewAudit.coverageFailures(null, Seq(native, driver))
      .contains("NATIVE_TASK_BOUNDARY_EVIDENCE_MISSING"))
    assert(StringViewAudit.kernelCoverageFailures(Set(1), Seq(driver)).nonEmpty)
  }

  test("aborted driver query rejects late publication but invocation still releases state") {
    val run = new StringViewAudit.DriverRun("q12:aborted", "strict")
    val probe = new DriverProbe
    val boundary = new StringViewAudit.DriverBoundary(Some(run), "broadcast/rows/7", "24", probe)
    run.seal()
    intercept[IllegalArgumentException](boundary.check(42L))
    intercept[IllegalArgumentException](boundary.finish(success = true))
    assert(probe.checks == 0 && probe.closes == 1)
  }
}
