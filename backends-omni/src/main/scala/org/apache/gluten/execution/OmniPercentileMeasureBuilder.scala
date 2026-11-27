/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.gluten.execution

import org.apache.gluten.exception.GlutenNotSupportException
import org.apache.gluten.expression.{AggregateFunctionsBuilder, ExpressionConverter, OmniIntervalTypeSupport}
import org.apache.gluten.substrait.`type`.TypeBuilder
import org.apache.gluten.substrait.expression.OmniPercentileFunctionNode

import org.apache.spark.sql.catalyst.expressions.{Attribute, Cast, Expression, Literal}
import org.apache.spark.sql.catalyst.expressions.aggregate._
import org.apache.spark.sql.catalyst.util.ArrayData
import org.apache.spark.sql.types._

import scala.collection.JavaConverters._

private[execution] object OmniPercentileMeasureBuilder {
  def supports(p: Percentile): Boolean = {
    val value = p.child.dataType match {
      case ByteType | ShortType | IntegerType | LongType | FloatType | DoubleType => true
      case _: DecimalType => true
      case t => OmniIntervalTypeSupport.isInterval(t)
    }
    val frequency = p.frequencyExpression.dataType match {
      case ByteType | ShortType | IntegerType | LongType => true
      case _ => false
    }
    value && frequency && p.percentageExpression.foldable
  }

  def build(args: Object, p: Percentile, mode: AggregateMode, phase: String,
      attrs: Seq[Attribute]): OmniPercentileFunctionNode = {
    if (!supports(p)) {
      throw new GlutenNotSupportException("Unsupported Spark percentile signature")
    }
    val returnArray = p.percentageExpression.dataType.isInstanceOf[ArrayType]
    val points = p.percentageExpression.eval() match {
      case a: ArrayData if returnArray && !(0 until a.numElements()).exists(a.isNullAt) =>
        a.toDoubleArray()
      case d: Double if !returnArray => Array(d)
      case _ => throw new GlutenNotSupportException("Invalid Spark percentile parameters")
    }
    if (points.exists(p => p < 0.0 || p > 1.0)) {
      throw new GlutenNotSupportException("Spark percentile parameter is out of range")
    }
    val inputs = mode match {
      case Partial | Complete =>
        val f = p.frequencyExpression
        val weight = if (f.dataType == LongType) f
        else if (f.foldable) {
          val value = f.eval()
          Literal.create(if (value == null) null else Long.box(value.asInstanceOf[Number].longValue()), LongType)
        } else Cast(f, LongType)
        Seq(p.child, weight)
      case PartialMerge | Final => p.inputAggBufferAttributes
      case _ => throw new GlutenNotSupportException(s"Unsupported percentile mode $mode")
    }
    val nodes = inputs.map {
      case l: Literal if OmniIntervalTypeSupport.isInterval(l.dataType) =>
        OmniIntervalTypeSupport.literalNode(l)
      case e: Expression =>
        ExpressionConverter.replaceWithExpressionTransformer(e, attrs).doTransform(args)
    }
    val output = mode match {
      case Partial | PartialMerge =>
        val buffers = p.inputAggBufferAttributes
        TypeBuilder.makeStruct(false,
          buffers.map(a => OmniIntervalTypeSupport.typeNode(a.dataType, a.nullable)).asJava,
          buffers.map(_.name).asJava)
      case _ => OmniIntervalTypeSupport.typeNode(p.dataType, p.nullable)
    }
    val functionId = AggregateFunctionsBuilder.createWithName(args, "percentile", Seq.empty)
    new OmniPercentileFunctionNode(functionId, nodes.asJava, phase, output,
      OmniIntervalTypeSupport.typeNode(p.child.dataType, p.child.nullable), points, returnArray, p.reverse)
  }
}
