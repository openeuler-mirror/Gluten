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
import org.apache.spark.sql.{QueryTest, Row}
import org.apache.spark.sql.catalyst.expressions.Cast
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.MapType

import java.sql.Timestamp

class OmniMeituanCastSuite extends QueryTest with SharedSparkSession {
  override protected def sparkConf: SparkConf = super.sparkConf
    .set("spark.plugins", "org.apache.gluten.GlutenPlugin")
    .set("spark.memory.offHeap.enabled", "true")
    .set("spark.memory.offHeap.size", "512m")
    .set("spark.gluten.ui.enabled", "false")

  test("map to string offloads the default format and falls back for the Spark legacy format") {
    import testImplicits._
    withTempPath { path =>
      val data = Seq[Map[String, String]](Map("k" -> "v"), Map("k" -> null), Map.empty, null)
      withSQLConf("spark.gluten.enabled" -> "false") {
        data.map(Tuple1(_)).toDF("m").write.parquet(path.toString)
      }
      Seq(false, true).foreach { legacy =>
        withSQLConf(
          "spark.sql.adaptive.enabled" -> "false",
          "spark.sql.legacy.castComplexTypesToString.enabled" -> legacy.toString) {
          def query = spark.read.parquet(path.toString).selectExpr("cast(m as string)")
          var expected = Seq.empty[Row]
          withSQLConf("spark.gluten.enabled" -> "false") { expected = query.collect().toSeq }
          val result = query
          val plan = result.queryExecution.executedPlan
          val offloaded = plan.exists {
            case project: ProjectExecTransformer =>
              project.projectList.exists(_.exists {
                case cast: Cast => cast.child.dataType.isInstanceOf[MapType]
                case _ => false
              })
            case _ => false
          }
          assert(offloaded == !legacy, plan.toString)
          checkAnswer(result, expected)
        }
      }
    }
  }

  test("ANSI timestamp cast from from_unixtime offloads with the session timezone") {
    withSQLConf(
      "spark.sql.ansi.enabled" -> "true",
      "spark.sql.session.timeZone" -> "Asia/Shanghai",
      "spark.sql.timestampType" -> "TIMESTAMP_LTZ",
      "spark.sql.adaptive.enabled" -> "false") {
      val result = spark.range(2).selectExpr("cast(from_unixtime(id) as timestamp)")
      val plan = result.queryExecution.executedPlan
      assert(plan.exists(_.isInstanceOf[ProjectExecTransformer]), plan.toString)
      checkAnswer(result, Seq(Row(new Timestamp(0L)), Row(new Timestamp(1000L))))

      val timeOnly = spark.range(2).selectExpr("cast(from_unixtime(id, 'HH:mm:ss') as timestamp)")
      val timeOnlyPlan = timeOnly.queryExecution.executedPlan
      assert(!timeOnlyPlan.exists(_.isInstanceOf[ProjectExecTransformer]), timeOnlyPlan.toString)
    }
  }
}
