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
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.expressions.ArraySort
import org.apache.spark.sql.test.SharedSparkSession

class OmniArraySortSuite extends SharedSparkSession {
  override protected def sparkConf: SparkConf = {
    super.sparkConf
      .set("spark.plugins", "org.apache.gluten.GlutenPlugin")
      .set("spark.gluten.sql.columnar.libpath", "/opt/Adaptor/lib/libspark_columnar_plugin.so")
      .set("spark.memory.offHeap.enabled", "true")
      .set("spark.memory.offHeap.size", "256m")
      .set("spark.sql.adaptive.enabled", "false")
      .set("spark.gluten.sql.columnar.backend.omni.preferVectorizationExpression", "true")
  }

  private def project(expressions: String*): DataFrame = {
    import testImplicits._
    Seq((2, 1), (0, 3)).toDF("a", "b").selectExpr(expressions: _*)
  }

  private def offloadedSorts(df: DataFrame): Int = {
    df.queryExecution.executedPlan.collect {
      case project: ProjectExecTransformer =>
        project.projectList.count(_.exists(_.isInstanceOf[ArraySort]))
    }.sum
  }

  test("array_sort default and CASE comparator offload and match Spark") {
    withSQLConf(
      "spark.sql.optimizer.excludedRules" ->
        "org.apache.spark.sql.catalyst.optimizer.ConvertToLocalRelation") {
      val input = "array(a, CAST(NULL AS INT), b)"
      val comparator = "(l, r) -> CASE WHEN l <=> r THEN 0 WHEN l IS NULL THEN -1 " +
        "WHEN r IS NULL THEN 1 WHEN l > r THEN -1 ELSE 1 END"
      def query: DataFrame = project("a", s"array_sort($input)", s"array_sort($input, $comparator)")
      val expected = withSQLConf("spark.gluten.enabled" -> "false") {
        query.collect().sortBy(_.getInt(0)).toSeq
      }
      val omni = query
      assert(offloadedSorts(omni) == 2, s"Expected both sorts to offload:\n${omni.queryExecution}")
      assert(omni.collect().sortBy(_.getInt(0)).toSeq == expected)
    }
  }

  test("array_sort comparator capturing an input column stays on Spark") {
    withSQLConf(
      "spark.sql.optimizer.excludedRules" ->
        "org.apache.spark.sql.catalyst.optimizer.ConvertToLocalRelation") {
      val omni = project("a", "array_sort(array(a, b), (l, r) -> CASE " +
        "WHEN l = r THEN 0 WHEN l = a THEN -1 WHEN r = a THEN 1 WHEN l < r THEN -1 ELSE 1 END)")
      assert(offloadedSorts(omni) == 0, s"Expected Spark fallback:\n${omni.queryExecution}")
      assert(
        omni.collect().map(row => row.getInt(0) -> row.getSeq[Int](1)).toMap ==
          Map(2 -> Seq(2, 1), 0 -> Seq(0, 3)))
    }
  }
}
