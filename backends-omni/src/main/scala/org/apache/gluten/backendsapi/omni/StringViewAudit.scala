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

import org.apache.gluten.metrics.{IMetrics, Metrics}
import org.apache.gluten.vectorized.StringViewBatchAuditJni
import org.apache.spark.{SparkContext, TaskContext}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.StringViewToOmniVarcharCast
import org.apache.spark.sql.execution.{ExecSubqueryExpression, ReusedSubqueryExec, SparkPlan, SubqueryExec}
import org.apache.spark.sql.execution.adaptive.{AdaptiveSparkPlanExec, QueryStageExec}
import org.apache.spark.sql.execution.exchange.ReusedExchangeExec
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.StringType
import org.apache.spark.util.CollectionAccumulator
import org.json4s._
import org.json4s.JsonDSL._
import org.json4s.jackson.JsonMethods._

import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import scala.collection.JavaConverters._
import scala.collection.mutable.ArrayBuffer

/** Shared plan gate and successful-task runtime evidence. No dependency from the
 * benchmark harness to a particular Omni binary: it invokes begin/finish reflectively. */
object StringViewAudit {
  val ModeKey = "spark.gluten.sql.columnar.backend.omni.stringViewAudit.mode"
  val TokenKey = "gluten.stringview.audit.token"
  private val runs = new ConcurrentHashMap[String, CollectionAccumulator[String]]()
  private val tasks = new ConcurrentHashMap[Long, BoundaryState]()
  private val driverRuns = new ConcurrentHashMap[String, DriverRun]()
  implicit private val formats: Formats = DefaultFormats

  private val ValidModes = Set("off", "report", "strict")
  // Audit mode per task attempt for the per-batch hooks below. Resolving it from SQLConf on every
  // batch (ThreadLocal lookup, two conf reads, validation) cost TPC-DS q49 about 10% executor CPU
  // with the audit off, mostly in broadcast-relation reads that every task repeats batch by batch.
  private val taskModes = new ConcurrentHashMap[Long, String]()

  def mode: String = {
    val conf = SQLConf.get
    val value = conf.getConfString(ModeKey,
      if (conf.getConfString("spark.tpcds.strict_sv_physical", "false") == "true") "strict" else "off")
    require(ValidModes.contains(value), s"Invalid StringView audit mode: $value")
    value
  }

  /** [[mode]] resolved once per task attempt (a task's SQLConf does not change). */
  private[omni] def batchMode: String = {
    val tc = TaskContext.get()
    if (tc == null) return mode
    val id = tc.taskAttemptId()
    val cached = taskModes.get(id)
    if (cached != null) return cached
    val resolved = mode
    if (taskModes.putIfAbsent(id, resolved) == null) {
      tc.addTaskCompletionListener[Unit]((_: TaskContext) => taskModes.remove(id))
    }
    resolved
  }

  def begin(spark: SparkSession, qid: String): String = {
    val selected = mode
    spark.conf.set(ModeKey, selected) // forward the legacy benchmark flag to native SQLConf
    val token = qid + ":" + UUID.randomUUID().toString
    runs.put(token, spark.sparkContext.collectionAccumulator[String]("StringView audit " + token))
    driverRuns.put(token, new DriverRun(token, selected))
    spark.sparkContext.setLocalProperty(TokenKey, token)
    token
  }

  def collector(sc: SparkContext): Option[CollectionAccumulator[String]] =
    Option(sc.getLocalProperty(TokenKey)).flatMap(t => Option(runs.get(t)))

  /** Capture in the broadcast creator, whose SQLExecution restores query local properties.
   * DPP's driver Future does not necessarily retain the benchmark's local token. */
  def driverToken(sc: SparkContext): String = {
    if (mode == "off") return ""
    val token = Option(sc.getLocalProperty(TokenKey)).getOrElse("")
    val run = Option(driverRuns.get(token)).getOrElse(
      throw new IllegalStateException("STRINGVIEW_DRIVER_QUERY_SCOPE_MISSING"))
    run.requireOpen()
    token
  }

  private[omni] trait DriverValidator {
    def check(batch: Long, edge: String): Unit
    def snapshot(): JValue
    def close(): Unit
  }

  private class NativeDriverValidator(selected: String) extends DriverValidator {
    private var handle = 0L
    override def check(batch: Long, edge: String): Unit = {
      if (handle == 0L) handle = StringViewBatchAuditJni.create(selected)
      StringViewBatchAuditJni.check(handle, batch, edge)
    }
    override def snapshot(): JValue = if (handle == 0L)
      JObject("schema_version" -> JInt(1), "mode" -> JString(selected), "edges" -> JArray(Nil))
    else parse(StringViewBatchAuditJni.snapshot(handle))
    override def close(): Unit = if (handle != 0L) {
      try StringViewBatchAuditJni.close(handle) finally handle = 0L
    }
  }

  private[omni] class DriverRun(val token: String, val selected: String) {
    private var sealedRun = false
    private val records = scala.collection.mutable.LinkedHashMap.empty[String, JValue]
    def requireOpen(): Unit = synchronized {
      require(!sealedRun, "STRINGVIEW_DRIVER_QUERY_ALREADY_CLOSED")
    }
    def start(edge: String, executionId: String): String = synchronized {
      requireOpen()
      require(edge.nonEmpty && executionId.nonEmpty, "STRINGVIEW_DRIVER_PROVENANCE_MISSING")
      val id = UUID.randomUUID().toString
      records.put(id, envelope(id, edge, executionId, "INCOMPLETE", JNull))
      id
    }
    private def envelope(id: String, edge: String, executionId: String,
        completion: String, evidence: JValue): JValue =
      ("scope" -> "driver") ~ ("query_token" -> token) ~ ("execution_id" -> executionId) ~
        ("driver_invocation" -> id) ~ ("driver_edge" -> edge) ~
        ("completion" -> completion) ~ ("boundary" -> evidence)
    def complete(id: String, edge: String, executionId: String,
        success: Boolean, evidence: JValue): Unit = synchronized {
      requireOpen()
      require(records.contains(id), "STRINGVIEW_DRIVER_INVOCATION_MISSING")
      records.update(id, envelope(id, edge, executionId,
        if (success) "COMPLETE" else "FAILED", evidence))
    }
    def seal(): Seq[JValue] = synchronized {
      requireOpen()
      sealedRun = true
      records.values.toVector
    }
  }

  /** Invocation-owned JNI state: never owns batches and never fabricates a task attempt. */
  class DriverBoundary private[omni](run: Option[DriverRun], edge: String,
      executionId: String, validator: DriverValidator) {
    private val id = run.map(_.start(edge, executionId)).getOrElse("")
    private var failed = false
    private var closed = false
    def check(batch: Long): Unit = if (run.nonEmpty) {
      require(!closed, "STRINGVIEW_DRIVER_BOUNDARY_CLOSED")
      run.get.requireOpen()
      try validator.check(batch, edge) catch {
        case error: Throwable => failed = true; throw error
      }
    }
    private[omni] def finish(success: Boolean): Unit = {
      require(!closed, "STRINGVIEW_DRIVER_BOUNDARY_CLOSED")
      closed = true
      var completed = Option.empty[(DriverRun, JValue)]
      try run.foreach { query =>
        val raw = validator.snapshot()
        // A reached empty driver edge is UNOBSERVED, not absent and not type coverage.
        val evidence = (raw \ "edges") match {
          case JArray(Nil) => raw transformField {
            case ("edges", _) => "edges" -> JArray(List(exhaustedOutputEdge(edge) transformField {
              case ("observation", _) => "observation" ->
                JString("driver-invocation-completed-without-batch")
            }))
          }
          case _ => raw
        }
        completed = Some(query -> evidence)
      } finally validator.close()
      // Publish only after snapshot AND native cleanup succeeded. A cleanup error
      // leaves the registered invocation INCOMPLETE even if its caller catches it.
      completed.foreach { case (query, evidence) =>
        query.complete(id, edge, executionId, success && !failed, evidence)
      }
    }
  }

  def withDriverBoundary[T](token: String, executionId: String, edge: String)
      (body: DriverBoundary => T): T = {
    require(TaskContext.get() == null, "STRINGVIEW_DRIVER_BOUNDARY_USED_IN_TASK")
    val run = if (token.isEmpty && mode == "off") None else Some(
      Option(driverRuns.get(token)).getOrElse(
        throw new IllegalStateException("STRINGVIEW_DRIVER_QUERY_SCOPE_MISSING")))
    val selected = run.map(_.selected).getOrElse("off")
    val boundary = new DriverBoundary(run, edge, executionId, new NativeDriverValidator(selected))
    var error: Throwable = null
    try body(boundary) catch { case thrown: Throwable => error = thrown; throw thrown }
    finally {
      try boundary.finish(error == null) catch {
        case cleanup: Throwable => if (error != null) error.addSuppressed(cleanup) else throw cleanup
      }
    }
  }

  private class BoundaryState(val context: TaskContext, selected: String) {
    var acc: Option[CollectionAccumulator[String]] = None
    private var handle = 0L
    private val checkedEdges = scala.collection.mutable.Set.empty[String]
    private val emptyOutputs = scala.collection.mutable.Set.empty[String]
    context.addTaskCompletionListener[Unit] { tc =>
      try {
        if ((handle != 0L || emptyOutputs.nonEmpty) && !tc.isFailed()) {
          val native = if (handle != 0L) parse(StringViewBatchAuditJni.snapshot(handle)) else
            JObject("schema_version" -> JInt(1), "mode" -> JString(selected), "edges" -> JArray(Nil))
          val edges = (native \ "edges").extract[List[JValue]] ++
            emptyOutputs.toList.sorted.map(exhaustedOutputEdge)
          val evidence = native transformField { case ("edges", _) => "edges" -> JArray(edges) }
          acc match {
            case Some(a) => a.add(compact(render(("stage" -> tc.stageId()) ~
              ("stage_attempt" -> tc.stageAttemptNumber()) ~ ("partition" -> tc.partitionId()) ~
              ("attempt" -> tc.taskAttemptId()) ~ ("boundary" -> evidence))))
            case None if selected == "strict" =>
              throw new IllegalStateException("STRINGVIEW_BOUNDARY_COLLECTOR_MISSING")
            case _ =>
          }
        }
      } finally {
        if (handle != 0L) StringViewBatchAuditJni.close(handle)
        tasks.remove(tc.taskAttemptId())
      }
    }
    def check(batch: Long, edge: String): Unit = {
      if (handle == 0L) handle = StringViewBatchAuditJni.create(selected)
      StringViewBatchAuditJni.check(handle, batch, edge)
      checkedEdges += edge
      emptyOutputs -= edge
    }
    def exhausted(edge: String): Unit = if (!checkedEdges.contains(edge)) emptyOutputs += edge
  }

  // An actual nativeHasNext=false is evidence that this JNI output was reached but
  // never crossed by a batch. It is NOT type coverage: actual remains null and the
  // edge stays UNOBSERVED. A query with only empty observations must still fail.
  private[omni] def exhaustedOutputEdge(edge: String): JValue =
    ("edge" -> edge) ~ ("expected" -> JNull) ~ ("actual" -> JNull) ~
      ("rows" -> 0L) ~ ("batches" -> 0L) ~ ("status" -> "UNOBSERVED") ~
      ("observation" -> "native-output-exhausted-without-batch") ~
      ("errors" -> List.empty[String])

  private def taskState(): BoundaryState = {
    val tc = TaskContext.get()
    require(tc != null, "StringView batch audit must run inside a Spark task")
    tasks.computeIfAbsent(tc.taskAttemptId(), _ => new BoundaryState(tc, mode))
  }

  def attach(acc: Option[CollectionAccumulator[String]]): Unit =
    if (mode != "off") taskState().acc = acc

  /** Cheap per-batch gate: callers check it before building an edge name or a batch view. */
  def enabled: Boolean = batchMode != "off"

  def checkBatch(batch: Long, edge: String): Unit =
    if (enabled) taskState().check(batch, edge)

  def observeEmptyOutput(iterator: Long): Unit =
    if (enabled) taskState().exhausted("jni/output/" + iterator)

  def publish(acc: CollectionAccumulator[String], metrics: IMetrics, mapping: String): Unit = {
    attach(Some(acc))
    val tc = TaskContext.get()
    val raw = metrics.asInstanceOf[Metrics].getStringViewAudit
    val evidence = if (raw == null) JObject("error" -> JString("NATIVE_EVIDENCE_MISSING")) else parse(raw)
    val envelope = ("stage" -> tc.stageId()) ~ ("stage_attempt" -> tc.stageAttemptNumber()) ~
      ("partition" -> tc.partitionId()) ~ ("attempt" -> tc.taskAttemptId()) ~
      ("mapping" -> parse(mapping)) ~ ("native" -> evidence)
    // A task accumulator is merged only for a successful attempt. Keep the
    // attempt id as evidence and deduplicate identical kernel records at finish.
    acc.add(compact(render(envelope)))
  }

  def planFailures(plan: SparkPlan): Seq[String] = {
    if (plan == null) return Seq("FINAL_PLAN_MISSING")
    val failures = ArrayBuffer.empty[String]
    val seenResult = java.util.Collections.newSetFromMap(
      new java.util.IdentityHashMap[SparkPlan, java.lang.Boolean]())
    val seenInternal = java.util.Collections.newSetFromMap(
      new java.util.IdentityHashMap[SparkPlan, java.lang.Boolean]())
    def walk(node: SparkPlan, atResult: Boolean): Unit = {
      if (!(if (atResult) seenResult else seenInternal).add(node)) return
      val op = node.getClass.getSimpleName
      val native = op.contains("Transformer") || op.startsWith("Omni")
      val rowToColumn = op.contains("RowToColumnar") || op.contains("RowToOmni")
      val columnToRow = op.contains("ColumnarToRow")
      if (rowToColumn || (columnToRow && !atResult)) failures += s"internal row boundary $op"
      val vanilla = op.matches("(Project|Filter|HashAggregate|SortAggregate|ObjectHashAggregate|" +
        "BroadcastHashJoin|ShuffledHashJoin|SortMergeJoin|BroadcastNestedLoopJoin|Window|Expand|" +
        "Union|Sort|Generate|Sample|TakeOrderedAndProject|GlobalLimit|LocalLimit|CollectLimit)Exec")
      val attrs = node.children.flatMap(_.output) ++ node.output
      if (vanilla && attrs.exists(_.dataType == StringType)) failures += s"non-columnar operator $op"
      if (native && !columnToRow) {
        attrs.filter(_.dataType == StringType).foreach { a =>
          if (!StringViewToOmniVarcharCast.isPhysicalStringView(a))
            failures += s"$op ${a.name}#${a.exprId.id} declares VARCHAR"
        }
      }
      if (node.expressions.exists(_.find(e => e.isInstanceOf[StringViewToOmniVarcharCast]).isDefined))
        failures += s"explicit SV-to-VARCHAR cast at $op"
      val extra = node match {
        case a: AdaptiveSparkPlanExec => Seq(a.executedPlan)
        case s: QueryStageExec => Seq(s.plan)
        case r: ReusedExchangeExec => Seq(r.child)
        case r: ReusedSubqueryExec => Seq(r.child)
        case _ => Nil
      }
      // Only output wrappers may precede the final C2R. Once an actual data
      // operator was crossed, another C2R is an internal fallback.
      val wrapper = op.contains("Adaptive") || op.contains("WholeStage") ||
        op.contains("InputAdapter") || op.contains("QueryStage") || op.contains("Result") ||
        node.isInstanceOf[SubqueryExec] || node.isInstanceOf[ReusedSubqueryExec]
      (node.children ++ extra).foreach(walk(_, atResult && wrapper))
      node.expressions.flatMap(_.collect { case s: ExecSubqueryExpression => s.plan })
        .foreach(walk(_, atResult = true))
    }
    walk(plan, atResult = true)
    failures.distinct.toSeq
  }

  def runtimeFailures(records: Seq[JValue]): Seq[String] = {
    val failures = ArrayBuffer.empty[String]
    val observed = scala.collection.mutable.Map.empty[String, Boolean]
    if (records.isEmpty) failures += "NATIVE_EVIDENCE_MISSING"
    records.foreach { record =>
      if ((record \ "scope") == JString("driver")) {
        if ((record \ "completion") != JString("COMPLETE"))
          failures += "DRIVER_BOUNDARY_NOT_COMPLETED"
        Seq("query_token", "execution_id", "driver_invocation", "driver_edge").foreach { key =>
          if ((record \ key).extractOpt[String].forall(_.isEmpty))
            failures += "DRIVER_PROVENANCE_MISSING:" + key
        }
      }
      val boundary = (record \ "boundary") != JNothing
      val native = if (boundary) record \ "boundary" else record \ "native"
      if ((native \ "schema_version") != JInt(1)) failures += "NATIVE_EVIDENCE_VERSION_OR_MISSING"
      if ((native \ "mode") != JString("strict")) failures += "NATIVE_STRICT_MODE_NOT_APPLIED"
      (native \ "edges") match {
        case JArray(edges) if edges.nonEmpty => edges.foreach { edge =>
          val status = edge \ "status"
          val name = (edge \ "edge").extractOpt[String].getOrElse("MISSING")
          val key = if ((record \ "scope") == JString("driver"))
            "driver:" + compact(render(record \ "driver_invocation")) + ":" + name
          else if (boundary) "boundary:" + name.replaceFirst("^(jni/(?:input|output)|shuffle/read)/[0-9]+$", "$1")
            else (record \ "mapping" \ "spark_root_id").extractOpt[Int].map(_.toString)
              .getOrElse("MISSING_ROOT") + ":" + name
          observed.update(key, observed.getOrElse(key, false) || status == JString("PASS"))
          if (status != JString("PASS") && status != JString("UNOBSERVED"))
            failures += s"${compact(render(edge \ "edge"))}: ${compact(render(edge \ "status"))}"
          if (status == JString("PASS") && ((edge \ "rows").extractOpt[Long].forall(_ <= 0L) ||
              (edge \ "batches").extractOpt[Long].forall(_ <= 0L))) failures += "INVALID_COVERAGE_COUNTS"
          (edge \ "errors") match {
            case JArray(errors) => errors.foreach(e => failures += compact(render(e)))
            case _ => failures += "NATIVE_ERRORS_FIELD_MISSING"
          }
          if (!boundary && ((edge \ "expected") == JNull || (edge \ "expected") == JNothing))
            failures += "NATIVE_DECLARATION_MISSING"
          val actual = edge \ "actual"
          if (status == JString("PASS") && (actual == JNothing || actual == JNull))
            failures += "NATIVE_ACTUAL_TYPE_MISSING"
          def inspect(value: JValue): Unit = value match {
            case JObject(fields) =>
              fields.collect { case ("id", JInt(id)) => id.toInt }.foreach { id =>
                if (Set(0, 15, 16, 33, 35).contains(id)) failures += s"INVALID_ACTUAL_PHYSICAL_TYPE:$id"
              }
              fields.foreach(p => inspect(p._2))
            case JArray(values) => values.foreach(inspect)
            case _ =>
          }
          inspect(actual)
        }
        case _ => failures += "NATIVE_EDGES_MISSING"
      }
    }
    observed.foreach { case (edge, passed) => if (!passed) failures += s"UNOBSERVED:$edge" }
    failures.distinct.toSeq
  }

  def abort(token: String, error: String): String = {
    runs.remove(token)
    Option(driverRuns.remove(token)).foreach(_.seal())
    compact(render(("schema_version" -> 1) ~ ("token" -> token) ~
      ("status" -> "FAIL") ~ ("error" -> error)))
  }

  def latestStageAttempts(all: Seq[JValue]): Seq[JValue] = {
    val (driver, task) = all.partition(r => (r \ "scope") == JString("driver"))
    driver ++ task.groupBy(_ \ "stage").values.toSeq.flatMap { stage =>
      val latest = stage.map(r => (r \ "stage_attempt").extract[Int]).max
      stage.filter(r => (r \ "stage_attempt").extract[Int] == latest)
    }
  }

  private[omni] def kernelCoverageFailures(expected: Set[Int], records: Seq[JValue]): Seq[String] = {
    val observed = records.filter(r => (r \ "native") != JNothing).flatMap { r =>
      val mapping = r \ "mapping"
      (mapping \ "spark_root_id").extractOpt[Int].toSeq ++
        (mapping \ "spark_kernel_node_ids").extractOpt[Seq[Int]].getOrElse(Nil)
    }.toSet
    (expected -- observed).toSeq.map(id => s"NATIVE_KERNEL_EVIDENCE_MISSING:$id")
  }

  def coverageFailures(plan: SparkPlan, records: Seq[JValue]): Seq[String] = {
    val expected = scala.collection.mutable.Set.empty[Int]
    val seen = java.util.Collections.newSetFromMap(
      new java.util.IdentityHashMap[SparkPlan, java.lang.Boolean]())
    def visit(node: SparkPlan): Unit = {
      if (!seen.add(node)) return
      if (node.getClass.getSimpleName == "WholeStageTransformer")
        node.children.headOption.foreach(c => expected += c.id)
      val extra = node match {
        case a: AdaptiveSparkPlanExec => Seq(a.executedPlan)
        case s: QueryStageExec => Seq(s.plan)
        case r: ReusedExchangeExec => Seq(r.child)
        case r: ReusedSubqueryExec => Seq(r.child)
        case _ => Nil
      }
      (node.children ++ extra).foreach(visit)
      node.expressions.flatMap(_.collect { case s: ExecSubqueryExpression => s.plan }).foreach(visit)
    }
    if (plan != null) visit(plan)
    val native = records.filter(r => (r \ "native") != JNothing)
    val boundaryAttempts = records.filter(r => (r \ "boundary") != JNothing &&
      (r \ "scope") != JString("driver")).map(_ \ "attempt").toSet
    kernelCoverageFailures(expected.toSet, records) ++
      native.filter { r =>
        (r \ "native" \ "edges") match {
          case JArray(edges) => edges.exists(e => (e \ "rows").extractOpt[Long].exists(_ > 0L))
          case _ => true
        }
      }.filterNot(r => boundaryAttempts.contains(r \ "attempt"))
        .map(_ => "NATIVE_TASK_BOUNDARY_EVIDENCE_MISSING")
  }

  /** Return JSON even on failure so the harness can save evidence before failing. */
  def finish(spark: SparkSession, token: String, plan: SparkPlan): String = {
    val acc = Option(runs.remove(token)).getOrElse(
      throw new IllegalStateException("Missing StringView audit session: " + token))
    val driver = Option(driverRuns.remove(token)).getOrElse(
      throw new IllegalStateException("Missing StringView driver audit session: " + token)).seal()
    require(driver.forall(r => (r \ "query_token") == JString(token)),
      "STRINGVIEW_DRIVER_QUERY_TOKEN_MISMATCH")
    val all = acc.value.asScala.distinct.map(parse(_)).toSeq ++ driver
    // Spark can retain successful tasks from a stage attempt subsequently retried.
    // Only the latest completed stage attempt contributes query coverage.
    val records = latestStageAttempts(all)
    val planning = planFailures(plan)
    val runtime = runtimeFailures(records) ++ coverageFailures(plan, records)
    val failures = planning ++ runtime
    compact(render(("schema_version" -> 1) ~ ("token" -> token) ~
      ("status" -> (if (failures.isEmpty) "PASS" else "FAIL")) ~
      ("plan_status" -> (if (planning.isEmpty) "PASS" else "FAIL")) ~
      ("runtime_status" -> (if (runtime.isEmpty) "PASS" else "FAIL")) ~
      ("plan_failures" -> planning) ~ ("runtime_failures" -> runtime.distinct) ~
      ("failures" -> failures.distinct) ~ ("final_plan" -> Option(plan).map(_.treeString).getOrElse("MISSING")) ~
      ("runtime" -> records)))
  }
}
