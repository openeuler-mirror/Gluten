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

package org.apache.gluten.backendsapi.omni

import org.apache.gluten.execution.WholeStageTransformContext
import org.apache.gluten.expression.ConverterUtils
import org.apache.gluten.substrait.SubstraitContext
import org.apache.gluten.substrait.plan.PlanBuilder
import org.apache.gluten.substrait.rel.RelNode
import org.apache.gluten.substrait.`type`.{StructNode, TypeBuilder}
import org.apache.gluten.vectorized.OmniColumnVector

import org.apache.spark.sql.types._

import java.io.{ByteArrayInputStream, ByteArrayOutputStream, ObjectInputStream, ObjectOutputStream}
import java.util.Collections

import scala.collection.JavaConverters._

import org.scalatest.funsuite.AnyFunSuite

class OmniIntervalOutputSuite extends AnyFunSuite {
  test("native output preserves nested interval qualifiers with and without a scan") {
    val months = YearMonthIntervalType(YearMonthIntervalType.MONTH)
    val hours = DayTimeIntervalType(DayTimeIntervalType.HOUR, DayTimeIntervalType.MINUTE)
    val fields = Seq(
      new StructField("m", months, true),
      new StructField("d", hours, true))
    val row = TypeBuilder.makeStruct(false, Collections.singletonList(
      ConverterUtils.getTypeNode(ArrayType(StructType(fields)), nullable = true)))
    val root = PlanBuilder.makePlan(
      new SubstraitContext, Collections.emptyList[RelNode](), Collections.emptyList[String](),
      row, null)
    val partition = new OmniIteratorApiImpl()
      .genPartitions(WholeStageTransformContext(root), Seq(Nil), Nil).head
    val bytes = new ByteArrayOutputStream()
    val out = new ObjectOutputStream(bytes)
    try out.writeObject(partition) finally out.close()
    val in = new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray))
    val scanSchema = try in.readObject().asInstanceOf[OmniGlutenPartition].outputSchema finally in.close()

    for (schema <- Seq(root.getOutputSchema, scanSchema)) {
      val types = schema.asInstanceOf[StructNode].getFieldTypes.asScala.toArray
      val vector = OmniColumnVector.allocateColumns(1, types, false).head
      try {
        val element = vector.getChild(0)
        assert(element.getChild(0).dataType() == months)
        assert(element.getChild(1).dataType() == hours)
      } finally vector.close()
    }
  }
}
