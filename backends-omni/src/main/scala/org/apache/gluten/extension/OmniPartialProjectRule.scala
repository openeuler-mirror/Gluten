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

import org.apache.gluten.execution.{
  OmniColumnarPartialProjectExec,
  OmniPartialProjectSplit,
  ProjectExecTransformer
}

import org.apache.spark.internal.Logging
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.execution.{ProjectExec, SparkPlan}

case class OmniPartialProjectRule(session: SparkSession) extends Rule[SparkPlan] with Logging {

  override def apply(plan: SparkPlan): SparkPlan = {
    plan.transformUp {
      case partial: OmniColumnarPartialProjectExec =>
        val validation = partial.doValidate()
        if (validation.ok()) {
          partial
        } else {
          logWarning(s"Omni partial project fallback: ${reasonOf(validation)}")
          // A later child rewrite may invalidate an already split project.
          partial.child match {
            case project: ProjectExecTransformer =>
              ProjectExec(partial.original.projectList, project.child)
            case _ => ProjectExec(partial.original.projectList, partial.child)
          }
        }
      case p: ProjectExec if OmniPartialProjectSplit.projectListNeedsPartialSplit(p.projectList) =>
        val partial = OmniColumnarPartialProjectExec.create(p)
        val partialValidation = partial.doValidate()
        // Validate the JVM inputs, outputs and all passthrough columns before JNI
        // validation. Unsupported complex types must remain on Spark's row path.
        if (!partialValidation.ok()) {
          logWarning(s"Omni partial project fallback: ${reasonOf(partialValidation)}")
          p
        } else {
          val transformer = partial.child.asInstanceOf[ProjectExecTransformer]
          val projectValidation = transformer.doValidate()
          if (projectValidation.ok()) {
            partial
          } else {
            logWarning(s"Omni partial project fallback: ${reasonOf(projectValidation)}")
            p
          }
        }
      case o => o
    }
  }

  private def reasonOf(result: ValidationResult): String =
    if (result.ok()) "OK" else result.reason()

}
