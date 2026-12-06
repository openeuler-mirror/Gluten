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
package org.apache.gluten.utils

import org.apache.spark.sql.catalyst.expressions.{Attribute, Expression, NamedExpression}
import org.apache.spark.sql.catalyst.expressions.aggregate.AggregateExpression
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.aggregate.BaseAggregateExec

/**
 * Spark 3.2.0 aggregate exec has 7 constructor fields. Spark 3.2.4 inserts
 * `isStreaming` and `numShufflePartitions`. A `copy` compiled against one of
 * those layouts throws NoSuchMethodError on the other, so copy by arity.
 */
object SparkAggregateExecCompat {

  def copy(
      agg: BaseAggregateExec,
      requiredChildDistributionExpressions: Option[Seq[Expression]] = null,
      groupingExpressions: Seq[NamedExpression] = null,
      aggregateExpressions: Seq[AggregateExpression] = null,
      aggregateAttributes: Seq[Attribute] = null,
      initialInputBufferOffset: Option[Int] = None,
      resultExpressions: Seq[NamedExpression] = null,
      child: SparkPlan = null): BaseAggregateExec = {
    val args = agg.productIterator.toArray
    val (
      requiredIndex,
      groupingIndex,
      aggregateIndex,
      attributesIndex,
      offsetIndex,
      resultIndex,
      childIndex) = agg.productArity match {
      case 7 => (0, 1, 2, 3, 4, 5, 6)
      case 9 => (0, 3, 4, 5, 6, 7, 8)
      case arity =>
        throw new IllegalStateException(
          s"Unsupported aggregate exec arity $arity for ${agg.getClass.getName}")
    }
    def keep[T <: AnyRef](index: Int, value: T): Unit = {
      if (value != null) {
        args(index) = value
      }
    }
    keep(requiredIndex, requiredChildDistributionExpressions)
    keep(groupingIndex, groupingExpressions)
    keep(aggregateIndex, aggregateExpressions)
    keep(attributesIndex, aggregateAttributes)
    initialInputBufferOffset.foreach(offset => args(offsetIndex) = Int.box(offset))
    keep(resultIndex, resultExpressions)
    keep(childIndex, child)

    val copyMethod = agg.getClass.getDeclaredMethods.find { method =>
      method.getName == "copy" && method.getParameterCount == args.length
    }.getOrElse {
      throw new IllegalStateException(
        s"copy(${args.length}) not found on ${agg.getClass.getName}")
    }
    copyMethod.setAccessible(true)
    copyMethod.invoke(agg, args.map(box): _*).asInstanceOf[BaseAggregateExec]
  }

  private def box(value: Any): AnyRef = value match {
    case number: Int => Int.box(number)
    case flag: Boolean => Boolean.box(flag)
    case other => other.asInstanceOf[AnyRef]
  }
}
