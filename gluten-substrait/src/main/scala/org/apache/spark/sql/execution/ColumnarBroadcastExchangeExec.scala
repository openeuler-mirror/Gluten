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
package org.apache.spark.sql.execution

import org.apache.gluten.backendsapi.BackendsApiManager
import org.apache.gluten.execution.{BroadcastResourceLifecycle, ValidatablePlan}
import org.apache.gluten.extension.columnar.transition.Convention
import org.apache.gluten.metrics.GlutenTimeMetric
import org.apache.gluten.sql.shims.SparkShimLoader

import org.apache.spark.{broadcast, SparkException}
import org.apache.spark.launcher.SparkLauncher
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.Attribute
import org.apache.spark.sql.catalyst.plans.logical.Statistics
import org.apache.spark.sql.catalyst.plans.physical.{BroadcastMode, BroadcastPartitioning, Partitioning}
import org.apache.spark.sql.execution.exchange.{BroadcastExchangeExec, BroadcastExchangeLike}
import org.apache.spark.sql.execution.metric.{SQLMetric, SQLMetrics}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.util.SparkFatalException

import java.util.UUID
import java.util.concurrent.{CancellationException, Future => JFuture, TimeoutException, TimeUnit}
import java.util.concurrent.atomic.AtomicInteger

import scala.concurrent.Promise
import scala.util.control.NonFatal

case class ColumnarBroadcastExchangeExec(mode: BroadcastMode, child: SparkPlan)
  extends BroadcastExchangeLike
  with ValidatablePlan {

  // Note: "metrics" is made transient to avoid sending driver-side metrics to tasks.
  @transient override lazy val metrics: Map[String, SQLMetric] =
    BackendsApiManager.getMetricsApiInstance.genColumnarBroadcastExchangeMetrics(sparkContext)

  @transient
  private lazy val promise = Promise[broadcast.Broadcast[Any]]()

  @transient
  lazy val completionFuture: scala.concurrent.Future[broadcast.Broadcast[Any]] =
    promise.future

  // Cleanup must not access relationFuture: doing so can start a broadcast on an unused plan
  // or on an executor, where the transient SparkSession is null after task deserialization.
  @transient @volatile
  private var relationFutureForCleanup: JFuture[broadcast.Broadcast[Any]] = _

  @transient
  override lazy val relationFuture: JFuture[broadcast.Broadcast[Any]] = {
    val future = ColumnarBroadcastExchangeExec.launchBroadcast(
      promise,
      body =>
        SQLExecution.withThreadLocalCaptured[broadcast.Broadcast[Any]](
          session,
          BroadcastExchangeExec.executionContext)(body),
      () => {
        SparkShimLoader.getSparkShims.setJobDescriptionOrTagForBroadcastExchange(sparkContext, this)
        GlutenTimeMetric.millis(longMetric("collectTime")) {
          _ =>
            // this created relation ignore HashedRelationBroadcastMode isNullAware, because we
            // cannot get child output rows, then compare the hash key is null, if not null,
            // compare the isNullAware, so gluten will not generate HashedRelationWithAllNullKeys
            // or EmptyHashedRelation, this difference will cause performance regression in some
            // cases.
            // For the above reason, the same implementation can be used for both
            // HashedRelationBroadcastMode as well as IdentityBroadcastMode.
            BackendsApiManager.getSparkPlanExecApiInstance.createBroadcastRelation(
              mode,
              child,
              longMetric("numOutputRows"),
              longMetric("dataSize"),
              broadcastCacheKey)
        }
      },
      relation =>
        GlutenTimeMetric.millis(longMetric("broadcastTime")) {
          _ =>
            SparkShimLoader.getSparkShims.broadcastInternal(
              sparkContext,
              relation.asInstanceOf[Any])
        },
      () => {
        val executionId = sparkContext.getLocalProperty(SQLExecution.EXECUTION_ID_KEY)
        SQLMetrics.postDriverMetricUpdates(sparkContext, executionId, metrics.values.toSeq)
      }
    )
    relationFutureForCleanup = future
    future
  }

  override val runId: UUID = UUID.randomUUID

  // A single materialized exchange has one identity through AQE/reuse wrappers.
  // The SQL execution scope prevents a later action from adopting old native
  // cache entries. Calls outside a SQL execution leave caching disabled.
  def broadcastCacheKey: String = {
    Option(sparkContext.getLocalProperty(SQLExecution.EXECUTION_ID_KEY))
      .map(id => s"omni-bhj:${sparkContext.applicationId}:$id:$runId")
      .getOrElse("")
  }

  @transient
  private val timeout: Long = SQLConf.get.broadcastTimeout

  override def output: Seq[Attribute] = child.output

  override def outputPartitioning: Partitioning = BroadcastPartitioning(mode)

  override def batchType(): Convention.BatchType = BackendsApiManager.getSettings.primaryBatchType

  override def rowType0(): Convention.RowType = Convention.RowType.None

  override def doCanonicalize(): SparkPlan = {
    val canonicalized =
      BackendsApiManager.getSparkPlanExecApiInstance.doCanonicalizeForBroadcastMode(mode)
    ColumnarBroadcastExchangeExec(canonicalized, child.canonicalized)
  }

  override def doPrepare(): Unit = {
    // Materialize the future.
    relationFuture
  }

  override def doExecute(): RDD[InternalRow] = {
    throw new UnsupportedOperationException(
      "ColumnarBroadcastExchange does not support the execute() code path.")
  }

  override protected[sql] def doExecuteBroadcast[T](): broadcast.Broadcast[T] = {
    try {
      relationFuture.get(timeout, TimeUnit.SECONDS).asInstanceOf[broadcast.Broadcast[T]]
    } catch {
      case ex: TimeoutException =>
        logError(s"Could not execute broadcast in $timeout secs.", ex)
        if (relationFuture.cancel(true)) {
          SparkShimLoader.getSparkShims.cancelJobGroupForBroadcastExchange(sparkContext, this)
        }
        throw new SparkException(
          s"""
             |Could not execute broadcast in $timeout secs.
             |You can increase the timeout for broadcasts via
             |${SQLConf.BROADCAST_TIMEOUT.key} or disable broadcast join
             |by setting ${SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key} to -1
            """.stripMargin,
          ex
        )
    }
  }

  /**
   * Release native resources associated with this broadcast exchange when the query cleans up.
   * This notifies backend implementations (e.g., OmniOperator BHJ hash table cache) to free
   * executor-level cached hash tables.
   */
  override def cleanupResources(): Unit = {
    val future = relationFutureForCleanup
    try {
      if (future != null && future.isDone) {
        val broadcastVal = future.get()
        broadcastVal.value match {
          case relation: org.apache.spark.sql.execution.joins.BuildSideRelation =>
            relation.reset()
          case _ =>
        }
      }
    } catch {
      case NonFatal(_) => // best-effort; ignore errors during cleanup
    } finally {
      super.cleanupResources()
    }
  }

  override protected def withNewChildInternal(newChild: SparkPlan): ColumnarBroadcastExchangeExec =
    copy(child = newChild)

  // Ported from BroadcastExchangeExec
  override def runtimeStatistics: Statistics = {
    val dataSize = metrics("dataSize").value
    val rowCount = metrics("numOutputRows").value
    Statistics(dataSize, Some(rowCount))
  }
}

object ColumnarBroadcastExchangeExec {
  private val PUBLICATION_ACTIVE = 0
  private val PUBLICATION_COMMITTED = 1
  private val PUBLICATION_CANCELLED = 2
  private val PUBLICATION_FAILED = 3

  private[execution] def launchBroadcast(
      promise: Promise[broadcast.Broadcast[Any]],
      submit: (=> broadcast.Broadcast[Any]) => JFuture[broadcast.Broadcast[Any]],
      createRelation: () => Any,
      publishBroadcast: Any => broadcast.Broadcast[Any],
      postMetrics: () => Unit,
      onBeforeCommit: () => Unit = () => (),
      onAfterCommit: () => Unit = () => ()): JFuture[broadcast.Broadcast[Any]] = {
    val state = new AtomicInteger(PUBLICATION_ACTIVE)
    def cancelledError: CancellationException =
      new CancellationException("Broadcast creation cancelled")
    def completeCancellation(): Nothing = {
      val cancelled = cancelledError
      promise.tryFailure(cancelled)
      throw cancelled
    }
    def completeFailure(cause: Throwable): Nothing = {
      if (state.compareAndSet(PUBLICATION_ACTIVE, PUBLICATION_FAILED)) {
        promise.tryFailure(cause)
        throw cause
      } else if (state.get() == PUBLICATION_CANCELLED) {
        completeCancellation()
      } else {
        throw cause
      }
    }
    val worker = try {
      submit {
        val cancelledException = new InterruptedException("Shared broadcast creation cancelled")
        try {
          if (state.get() == PUBLICATION_CANCELLED) throw cancelledException
          var lifecycle: BroadcastResourceLifecycle = null
          var published: broadcast.Broadcast[Any] = null
          def rejectCancelledPublication(): Unit = {
            if (state.get() == PUBLICATION_CANCELLED ||
                (lifecycle != null && Thread.currentThread().isInterrupted)) {
              throw cancelledException
            }
          }
          val committed = try {
            val relation = createRelation()
            relation match {
              case tracked: BroadcastResourceLifecycle => lifecycle = tracked
              case _ =>
            }
            rejectCancelledPublication()
            published = publishBroadcast(relation)
            if (lifecycle != null) lifecycle.onBroadcastCreated(published.id)

            postMetrics()
            onBeforeCommit()
            rejectCancelledPublication()
            if (!state.compareAndSet(PUBLICATION_ACTIVE, PUBLICATION_COMMITTED)) {
              throw cancelledException
            }
            promise.trySuccess(published)
            published
          } catch {
            case failure: Throwable =>
              if (lifecycle != null) {
                try lifecycle.onBroadcastCreationFailed()
                catch { case cleanup: Throwable => failure.addSuppressed(cleanup) }
                if (published != null) {
                  try published.destroy()
                  catch { case cleanup: Throwable => failure.addSuppressed(cleanup) }
                }
              }
              throw failure
          }
          onAfterCommit()
          committed
        } catch {
          // SPARK-24294: To bypass scala bug: https://github.com/scala/bug/issues/9554, we throw
          // SparkFatalException, which is a subclass of Exception. ThreadUtils.awaitResult
          // will catch this exception and re-throw the wrapped fatal throwable.
          case oe: OutOfMemoryError =>
            if (state.get() == PUBLICATION_CANCELLED) completeCancellation()
            val ex = new SparkFatalException(
              new OutOfMemoryError(
                "Not enough memory to build and broadcast the table to all " +
                  "worker nodes. As a workaround, you can either disable broadcast by setting " +
                  s"${SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key} to -1 or increase the spark " +
                  s"driver memory by setting ${SparkLauncher.DRIVER_MEMORY} to a higher value.")
                .initCause(oe.getCause))
            completeFailure(ex)
          case e if !NonFatal(e) =>
            if (state.get() == PUBLICATION_CANCELLED) completeCancellation()
            completeFailure(new SparkFatalException(e))
          case e: Throwable =>
            completeFailure(e)
        }
      }
    } catch {
      case failure: Throwable =>
        state.compareAndSet(PUBLICATION_ACTIVE, PUBLICATION_FAILED)
        val wrapped = if (NonFatal(failure)) failure else new SparkFatalException(failure)
        promise.tryFailure(wrapped)
        throw wrapped
    }
    new JFuture[broadcast.Broadcast[Any]] {
      private def awaitWorker(call: => broadcast.Broadcast[Any]): broadcast.Broadcast[Any] = {
        if (state.get() == PUBLICATION_CANCELLED) throw cancelledError
        try call
        catch {
          case _: java.util.concurrent.ExecutionException
              if state.get() == PUBLICATION_CANCELLED =>
            throw cancelledError
        }
      }

      override def cancel(mayInterruptIfRunning: Boolean): Boolean = {
        if (state.compareAndSet(PUBLICATION_ACTIVE, PUBLICATION_CANCELLED)) {
          promise.tryFailure(cancelledError)
          worker.cancel(mayInterruptIfRunning)
          true
        } else false
      }

      override def isCancelled: Boolean = state.get() == PUBLICATION_CANCELLED
      override def isDone: Boolean = state.get() == PUBLICATION_CANCELLED || worker.isDone
      override def get(): broadcast.Broadcast[Any] = awaitWorker(worker.get())
      override def get(timeout: Long, unit: TimeUnit): broadcast.Broadcast[Any] =
        awaitWorker(worker.get(timeout, unit))
    }
  }
}
