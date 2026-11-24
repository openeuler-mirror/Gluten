/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.gluten.extension

import org.apache.spark.network.util.JavaUtils
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.AttributeReference
import org.apache.spark.sql.catalyst.optimizer.BuildRight
import org.apache.spark.sql.catalyst.plans.Inner
import org.apache.spark.sql.catalyst.plans.logical.{Join, JoinHint, Project}
import org.apache.spark.sql.catalyst.plans.physical.{BroadcastDistribution, HashPartitioning}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.execution.{ProjectExec, SparkPlan, UnionExec}
import org.apache.spark.sql.execution.exchange.{
  BroadcastExchangeExec,
  ENSURE_REQUIREMENTS,
  ShuffleExchangeExec,
  ValidateRequirements
}
import org.apache.spark.sql.execution.joins.{BroadcastHashJoinExec, ShuffledHashJoinExec}

/** Broadcasts a small inner-join build side before the probe-side UNION is shuffled. */
case class OmniEarlyBroadcastJoin(session: SparkSession) extends Rule[SparkPlan] {
  override def apply(plan: SparkPlan): SparkPlan = {
    // The limit applies to planning estimates, which may differ from the broadcast relation size.
    val maxBuildBytes = session.conf
      .getOption("spark.gluten.sql.columnar.backend.omni.earlyBroadcastJoin.maxBuildBytes")
      .map(JavaUtils.byteStringAsBytes)
      .getOrElse(0L)
    if (maxBuildBytes <= 0) {
      return plan
    }

    val rewritten = plan.transformUp {
      case project @ ProjectExec(_, join: ShuffledHashJoinExec)
          if join.joinType == Inner && join.buildSide == BuildRight && !join.isSkewJoin &&
            join.condition.exists(_.deterministic) &&
            project.projectList.forall(_.isInstanceOf[AttributeReference]) =>
        rewrite(project, join, maxBuildBytes)
    }
    if ((rewritten eq plan) || ValidateRequirements.validate(rewritten)) rewritten else plan
  }

  private def rewrite(
      project: ProjectExec,
      join: ShuffledHashJoinExec,
      maxBuildBytes: Long): SparkPlan = {
    (join.left, join.right, join.logicalLink, project.logicalLink) match {
      case (probe: ShuffleExchangeExec, build: ShuffleExchangeExec,
            Some(logicalJoin: Join), Some(logicalProject: Project))
          if probe.child.isInstanceOf[UnionExec] &&
            probe.shuffleOrigin == ENSURE_REQUIREMENTS &&
            build.shuffleOrigin == ENSURE_REQUIREMENTS && logicalJoin.hint == JoinHint.NONE &&
            logicalProject.output == project.output &&
            preservesPartitioning(probe, project) && canBroadcast(logicalJoin, maxBuildBytes) =>
        val broadcastJoin = BroadcastHashJoinExec(
          join.leftKeys,
          join.rightKeys,
          Inner,
          BuildRight,
          join.condition,
          probe.child,
          build.child)
        val mode = broadcastJoin.requiredChildDistribution(1).asInstanceOf[BroadcastDistribution].mode
        val exchange = BroadcastExchangeExec(mode, build.child)

        val joined = broadcastJoin.copy(right = exchange)
        joined.copyTagsFrom(join)
        val projected = project.copy(child = joined)
        projected.copyTagsFrom(project)
        val repartitioned = probe.copy(child = projected)
        // AQE must associate the moved shuffle with the projection it now materializes.
        repartitioned.copyTagsFrom(project)
        repartitioned
      case _ => project
    }
  }

  private def preservesPartitioning(probe: ShuffleExchangeExec, project: ProjectExec): Boolean = {
    probe.outputPartitioning match {
      case hash: HashPartitioning => hash.references.subsetOf(project.outputSet)
      case _ => false
    }
  }

  private def canBroadcast(join: Join, maxBuildBytes: Long): Boolean = {
    val buildBytes = join.right.stats.sizeInBytes
    buildBytes > 0 && buildBytes <= maxBuildBytes && buildBytes < join.left.stats.sizeInBytes
  }
}
