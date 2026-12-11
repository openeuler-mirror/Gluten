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
package org.apache.gluten.expression

import org.apache.gluten.substrait.`type`.{TypeBuilder, TypeNode}
import org.apache.gluten.substrait.expression.ExpressionNode
import org.apache.spark.sql.catalyst.expressions.Literal
import org.apache.spark.sql.types._

import io.substrait.proto.{Expression => SubstraitExpression, Type => SubstraitType}

final class OmniIntervalTypeNode private[expression] (val dataType: DataType, nullable: Boolean)
  extends TypeNode
  with Serializable {
  override def toProtobuf: SubstraitType = {
    val nullability = if (nullable) SubstraitType.Nullability.NULLABILITY_NULLABLE
    else SubstraitType.Nullability.NULLABILITY_REQUIRED
    dataType match {
      case _: YearMonthIntervalType => TypeBuilder.makeIntervalYear(nullable).toProtobuf
      case _: DayTimeIntervalType =>
        SubstraitType.newBuilder().setIntervalDay(
          SubstraitType.IntervalDay.newBuilder().setNullability(nullability)).build()
      case _ => throw new IllegalArgumentException("Expected ANSI interval type")
    }
  }
}

object OmniIntervalTypeSupport {
  def isInterval(t: DataType): Boolean = t match {
    case _: YearMonthIntervalType | _: DayTimeIntervalType => true
    case _ => false
  }

  def isIntervalResult(t: DataType): Boolean = t match {
    case a: ArrayType => isInterval(a.elementType)
    case _ => isInterval(t)
  }

  def typeNode(t: DataType, nullable: Boolean): TypeNode = t match {
    case _: YearMonthIntervalType | _: DayTimeIntervalType => new OmniIntervalTypeNode(t, nullable)
    case a: ArrayType if isInterval(a.elementType) =>
      TypeBuilder.makeList(nullable, typeNode(a.elementType, a.containsNull))
    case _ => ConverterUtils.getTypeNode(t, nullable)
  }

  def literalNode(input: Literal): ExpressionNode = new ExpressionNode with Serializable {
    override def toProtobuf: SubstraitExpression = {
      val literal = SubstraitExpression.Literal.newBuilder()
      if (input.value == null) {
        literal.setNull(typeNode(input.dataType, nullable = true).toProtobuf)
      } else {
        input.dataType match {
          case _: YearMonthIntervalType =>
            val months = input.value.asInstanceOf[Int]
            literal.setIntervalYearToMonth(SubstraitExpression.Literal.IntervalYearToMonth
              .newBuilder().setYears(months / 12).setMonths(months % 12))
          case _: DayTimeIntervalType =>
            val micros = input.value.asInstanceOf[Long]
            val microsPerDay = 86400000000L
            val remainder = micros % microsPerDay
            literal.setIntervalDayToSecond(SubstraitExpression.Literal.IntervalDayToSecond
              .newBuilder().setDays((micros / microsPerDay).toInt)
              .setSeconds((remainder / 1000000L).toInt)
              .setMicroseconds((remainder % 1000000L).toInt))
          case _ => throw new IllegalArgumentException("Expected ANSI interval literal")
        }
      }
      SubstraitExpression.newBuilder().setLiteral(literal).build()
    }
  }
}
