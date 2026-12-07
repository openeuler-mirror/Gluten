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
package org.apache.gluten.sql

import org.apache.gluten.config.GlutenConfig
import org.apache.gluten.execution.{ProjectExecTransformer, WholeStageTransformerSuite}
import org.apache.gluten.utils.{BackendTestUtils, SystemParameters}

import org.apache.spark.{SPARK_VERSION_SHORT, SparkConf}
import org.apache.spark.sql.DataFrame

class OmniSplitPartSuite extends WholeStageTransformerSuite {
  override protected val resourcePath: String = null
  override protected val fileFormat: String = "parquet"
  override protected def needCheckFallback: Boolean = false

  override protected def sparkConf: SparkConf =
    if (BackendTestUtils.isOmniBackendLoaded()) {
      super.sparkConf.set(GlutenConfig.GLUTEN_LIB_PATH, SystemParameters.getOmniLibPath)
    } else {
      super.sparkConf
    }

  private def hasNativeProjection(df: DataFrame, names: String*): Boolean =
    collect(df.queryExecution.executedPlan) {
      case project: ProjectExecTransformer => project.output.map(_.name)
    }.contains(names)

  if (BackendTestUtils.isOmniBackendLoaded() && !SPARK_VERSION_SHORT.startsWith("3.2")) {
    test("split_part evaluates a file-backed projection in Omni") {
      withTable("split_part_input") {
        sql("""CREATE TABLE split_part_input USING parquet AS
              |SELECT * FROM VALUES
              |  ('a.b.', '.', -1), ('a.b', '.', -2), ('a.b', '.', 3),
              |  ('aaa', 'aa', -1), ('ab', '', -1), ('', '', 1),
              |  ('a..b', '.', 2), ('a', CAST(NULL AS STRING), 2),
              |  (CAST(NULL AS STRING), '.', 0), ('a', '.', CAST(NULL AS INT)),
              |  ('zero.data', '.', 0), ('min.data', '.', CAST(-2147483648 AS INT))
              |AS v(s, d, i)""".stripMargin)
        val validOrdinals = "i NOT IN (0, -2147483648) OR i IS NULL"
        val validInput = s"split_part_input WHERE $validOrdinals OR s IS NULL"
        runQueryAndCompare(
          s"SELECT split_part(s, d, i) AS part, split_part(s, '.', i) AS literal_part " +
            s"FROM $validInput") {
          df => assert(hasNativeProjection(df, "part", "literal_part"))
        }
        runQueryAndCompare(
          "SELECT split_part('a.b', '.', i) AS folded_part FROM split_part_input " +
            s"WHERE $validOrdinals") {
          df => assert(!hasNativeProjection(df, "folded_part"))
        }
        Seq("zero.data" -> "INVALID_INDEX_OF_ZERO", "min.data" -> "Array index out of bounds")
          .foreach {
            case (input, message) =>
              val invalid = sql(
                s"SELECT split_part(s, d, i) AS part FROM split_part_input WHERE s = '$input'")
              assert(hasNativeProjection(invalid, "part"))
              val error = intercept[Exception](invalid.collect())
              assert(Option(error.getMessage).exists(_.contains(message)))
          }
      }
    }
  }
}
