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
package org.apache.gluten.extension

import org.apache.gluten.backendsapi.omni.OmniBackend
import org.apache.gluten.columnarbatch.OmniBatch
import org.apache.gluten.config.GlutenConfig
import org.apache.gluten.execution.{HashAggregateExecTransformer, OmniColumnarPartialGenerateExec, ProjectExecTransformer}
import org.apache.gluten.extension.columnar.FallbackTags
import org.apache.gluten.extension.columnar.offload.OffloadSingleNode
import org.apache.gluten.extension.columnar.transition.{Convention, ConventionReq}

import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, AttributeSet, Generator, Literal, SortArray}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.execution.{GenerateExec, SparkPlan}
import org.apache.spark.sql.hive.OmniHiveUdfUtil
import org.apache.spark.sql.internal.SQLConf

/** Used both by the native validation attempt and by the actual legacy offload pass. */
object OmniOffloadGenerate extends OffloadSingleNode {
  val prefix: String = OmniBackend.CONF_PREFIX + ".partialGenerate"
  def enabled: Boolean =
    SQLConf.get.getConfString(prefix + ".enabled", "false").toBoolean &&
      GlutenConfig.get.enableColumnarGenerate

  override def offload(plan: SparkPlan): SparkPlan = plan match {
    case g: GenerateExec
        if enabled && FallbackTags.maybeOffloadable(g) && OmniHiveUdfUtil.isHiveUdtf(g.generator) =>
      OmniColumnarPartialGenerateExec(
        g.generator, g.requiredChildOutput, g.outer, g.generatorOutput, g.child)
    case other => other
  }
}

/**
 * Check actual neighbours after partial projects and exchanges have been decided. The early
 * offload pass cannot inspect child conventions. Never discard tags from other validators.
 */
case class OmniPartialGenerateRule(outputsColumnar: Boolean) extends Rule[SparkPlan] {
  private def columnar(plan: SparkPlan): Boolean = Convention.get(plan).batchType == OmniBatch

  private def usable(child: SparkPlan): Boolean = child match {
    case agg: HashAggregateExecTransformer if agg.mixedOutputEnabled => false
    case _ => columnar(child)
  }

  private def restore(g: OmniColumnarPartialGenerateExec): GenerateExec = {
    val row = GenerateExec(g.generator, g.requiredChildOutput, g.outer, g.generatorOutput, g.child)
    row.copyTagsFrom(g)
    FallbackTags.add(row, "Partial Generate requires an Omni columnar input and consumer")
    row
  }

  override def apply(plan: SparkPlan): SparkPlan = {
    if (!plan.exists(_.isInstanceOf[OmniColumnarPartialGenerateExec])) return plan
    // Propagate non-columnar inputs up a chain of generators, then row consumers down it.
    val checked = plan.transformUp {
      case g: OmniColumnarPartialGenerateExec
          if !usable(g.child) || FallbackTags.nonEmpty(g) || !OmniOffloadGenerate.enabled =>
        restore(g)
    }
    val root = checked match {
      case g: OmniColumnarPartialGenerateExec if !outputsColumnar => restore(g)
      case other => other
    }
    root.transformDown {
      case parent if parent.children.exists(_.isInstanceOf[OmniColumnarPartialGenerateExec]) =>
        val requirements = ConventionReq.get(parent)
        parent.withNewChildren(parent.children.zip(requirements).map {
          case (g: OmniColumnarPartialGenerateExec, req)
              if req.requiredBatchType != ConventionReq.BatchType.Is(OmniBatch) =>
            restore(g)
          case (child, _) => child
        })
    }.transformUp {
      case g: OmniColumnarPartialGenerateExec => preProject(g)
    }
  }

  // Keep literals (including Hive constant inspectors) and nondeterministic arguments intact.
  // Compute a supported sort_array exactly once, without also sending its unused input to the JVM.
  private def preProject(g: OmniColumnarPartialGenerateExec): SparkPlan = {
    if (!GlutenConfig.get.enableColumnarProject) return g
    val projected = Seq.newBuilder[Alias]
    val args = g.generator.children.map {
      case sort @ SortArray(_: Attribute, _: Literal) =>
        val alias = Alias(sort, "_omni_udtf_arg")()
        projected += alias
        alias.toAttribute
      case other => other
    }
    val aliases = projected.result()
    if (aliases.isEmpty) return g
    val refs = AttributeSet(g.requiredChildOutput ++ args.flatMap(_.references))
    val project = ProjectExecTransformer(g.child.output.filter(refs.contains) ++ aliases, g.child)
    if (!project.doValidate().ok()) return g
    val bound = g.generator.withNewChildren(args).asInstanceOf[Generator]
    g.copy(generator = bound, child = project)
  }
}
