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
package org.apache.gluten.execution

import org.apache.spark.SparkConf
import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.catalyst.expressions.RLike
import org.apache.spark.sql.test.SharedSparkSession

class OmniRLikeSuite extends SharedSparkSession {
  override protected def sparkConf: SparkConf = super.sparkConf
    .set("spark.plugins", "org.apache.gluten.GlutenPlugin")
    .set("spark.memory.offHeap.enabled", "true")
    .set("spark.memory.offHeap.size", "256m")
    .set("spark.sql.adaptive.enabled", "false")
    .set("spark.gluten.sql.columnar.backend.omni.preferVectorizationExpression", "true")

  private def offloadsRLike(query: DataFrame): Boolean = {
    query.queryExecution.executedPlan.exists {
      case project: ProjectExecTransformer =>
        project.projectList.exists(_.exists(_.isInstanceOf[RLike]))
      case _ => false
    }
  }

  test("RLIKE offloads column patterns and validates constant patterns") {
    withSQLConf(
      "spark.sql.optimizer.excludedRules" -> Seq(
        "org.apache.spark.sql.catalyst.optimizer.ConvertToLocalRelation",
        "org.apache.spark.sql.catalyst.optimizer.ConstantFolding").mkString(",")) {
      import testImplicits._
      val input = Seq(
        (1, "好", "(?<!不)好"),
        (2, "不好", "(?<!不)好"),
        (3, null, "好"),
        (4, "a\n", "a"),
        (5, "\r", "a"),
        (6, "\u000b", "a"),
        (7, "K", "k"),
        (8, "a", "a"),
        (9, ".", "a"),
        (12, "123", null),
        (11, "123 ", "a")).toDF("id", "text", "pattern")
      val cases = Seq(
        "'好'" -> true,
        "concat('好', '|优')" -> true,
        "'[.$]'" -> true,
        "r'\\Q.\\E'" -> true,
        "r'^\\d+$'" -> true,
        "'.*'" -> true,
        "r'a\\s'" -> true,
        "r'\\ba\\b'" -> true,
        "'(?i)a'" -> true,
        "'(?<!不)好'" -> false,
        "'[a&&[b]]'" -> false,
        "pattern" -> true,
        "id" -> true)
      cases.foreach { case (pattern, shouldOffload) =>
        def query = input.selectExpr("id", s"text rlike $pattern as matched")
        var expected = Seq.empty[Row]
        withSQLConf("spark.gluten.enabled" -> "false") {
          val sparkQuery = query
          assert(!offloadsRLike(sparkQuery))
          expected = sparkQuery.collect().sortBy(_.getInt(0)).toSeq
        }
        val omni = query
        assert(
          offloadsRLike(omni) == shouldOffload,
          s"Unexpected plan for $pattern:\n${omni.queryExecution}")
        assert(omni.collect().sortBy(_.getInt(0)).toSeq == expected)
      }
      val filtered = input.filter("regexp(text, pattern) OR regexp_like(text, id)")
      assert(filtered.queryExecution.executedPlan.exists {
        case filter: FilterExecTransformerBase => filter.cond.exists(_.isInstanceOf[RLike])
        case _ => false
      })
      assert(filtered.collect().map(_.getInt(0)).sorted.toSeq == Seq(1, 4, 8, 12))
    }
  }
}
