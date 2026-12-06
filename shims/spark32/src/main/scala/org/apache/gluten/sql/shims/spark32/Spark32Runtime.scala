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
package org.apache.gluten.sql.shims.spark32

import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeSet, Expression, NamedExpression}
import org.apache.spark.sql.catalyst.expressions.aggregate.AggregateExpression
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.internal.SQLConf.LegacyBehaviorPolicy
import org.apache.spark.sql.types.StructType

import java.lang.reflect.Constructor

/**
 * Spark 3.2.0 and 3.2.4 disagree on aggregate and Parquet reader constructors.
 * This object is compiled against the 3.2.0 classpath and picks the runtime
 * constructor so one bundle can run on both.
 */
object Spark32Runtime {

  def newHashAggregate(
      requiredChildDistributionExpressions: Option[Seq[Expression]],
      isStreaming: Boolean,
      numShufflePartitions: Option[Int],
      groupingExpressions: Seq[NamedExpression],
      aggregateExpressions: Seq[AggregateExpression],
      aggregateAttributes: Seq[Attribute],
      initialInputBufferOffset: Int,
      resultExpressions: Seq[NamedExpression],
      child: SparkPlan): AnyRef = {
    newAggregate(
      "org.apache.spark.sql.execution.aggregate.HashAggregateExec",
      requiredChildDistributionExpressions,
      isStreaming,
      numShufflePartitions,
      groupingExpressions,
      aggregateExpressions,
      aggregateAttributes,
      initialInputBufferOffset,
      resultExpressions,
      child)
  }

  def newObjectHashAggregate(
      requiredChildDistributionExpressions: Option[Seq[Expression]],
      isStreaming: Boolean,
      numShufflePartitions: Option[Int],
      groupingExpressions: Seq[NamedExpression],
      aggregateExpressions: Seq[AggregateExpression],
      aggregateAttributes: Seq[Attribute],
      initialInputBufferOffset: Int,
      resultExpressions: Seq[NamedExpression],
      child: SparkPlan): AnyRef = {
    newAggregate(
      "org.apache.spark.sql.execution.aggregate.ObjectHashAggregateExec",
      requiredChildDistributionExpressions,
      isStreaming,
      numShufflePartitions,
      groupingExpressions,
      aggregateExpressions,
      aggregateAttributes,
      initialInputBufferOffset,
      resultExpressions,
      child)
  }

  def newSortAggregate(
      requiredChildDistributionExpressions: Option[Seq[Expression]],
      isStreaming: Boolean,
      numShufflePartitions: Option[Int],
      groupingExpressions: Seq[NamedExpression],
      aggregateExpressions: Seq[AggregateExpression],
      aggregateAttributes: Seq[Attribute],
      initialInputBufferOffset: Int,
      resultExpressions: Seq[NamedExpression],
      child: SparkPlan): AnyRef = {
    newAggregate(
      "org.apache.spark.sql.execution.aggregate.SortAggregateExec",
      requiredChildDistributionExpressions,
      isStreaming,
      numShufflePartitions,
      groupingExpressions,
      aggregateExpressions,
      aggregateAttributes,
      initialInputBufferOffset,
      resultExpressions,
      child)
  }

  def newProjectionOverSchema(schema: StructType, output: Seq[Attribute]): AnyRef = {
    val module = companion("org.apache.spark.sql.catalyst.expressions.ProjectionOverSchema")
    val applies = module.getClass.getMethods.filter(_.getName == "apply")
    applies.find(_.getParameterCount == 2) match {
      case Some(apply) => apply.invoke(module, schema, AttributeSet(output))
      case None =>
        applies
          .find(_.getParameterCount == 1)
          .getOrElse(throw new IllegalStateException("ProjectionOverSchema.apply not found"))
          .invoke(module, schema)
    }
  }

  def newParquetFilters(
      schema: AnyRef,
      pushDownDate: Boolean,
      pushDownTimestamp: Boolean,
      pushDownDecimal: Boolean,
      pushDownStringStartWith: Boolean,
      pushDownInFilterThreshold: Int,
      caseSensitive: Boolean,
      rebaseMode: LegacyBehaviorPolicy.Value): AnyRef = {
    val cls = Class.forName("org.apache.spark.sql.execution.datasources.parquet.ParquetFilters")
    val ctor = cls.getConstructors.maxBy(_.getParameterCount)
    val rebase = rebaseArgument(ctor.getParameterTypes.last, rebaseMode)
    invoke(ctor,
      schema,
      Boolean.box(pushDownDate),
      Boolean.box(pushDownTimestamp),
      Boolean.box(pushDownDecimal),
      Boolean.box(pushDownStringStartWith),
      Int.box(pushDownInFilterThreshold),
      Boolean.box(caseSensitive),
      rebase)
  }

  def newVectorizedParquetRecordReader(
      convertTz: AnyRef,
      datetimeRebaseMode: String,
      int96RebaseMode: String,
      offHeap: Boolean,
      capacity: Int): AnyRef = {
    val cls = Class.forName(
      "org.apache.spark.sql.execution.datasources.parquet.VectorizedParquetRecordReader")
    val seven = cls.getConstructors.find(_.getParameterCount == 7)
    seven match {
      case Some(ctor) =>
        invoke(ctor,
          convertTz,
          datetimeRebaseMode,
          sessionTimeZone,
          int96RebaseMode,
          sessionTimeZone,
          Boolean.box(offHeap),
          Int.box(capacity))
      case None =>
        invoke(constructor(cls, 5),
          convertTz,
          datetimeRebaseMode,
          int96RebaseMode,
          Boolean.box(offHeap),
          Int.box(capacity))
    }
  }

  def newParquetReadSupport(
      convertTz: AnyRef,
      datetimeRebaseMode: LegacyBehaviorPolicy.Value,
      int96RebaseMode: LegacyBehaviorPolicy.Value): AnyRef = {
    val cls = Class.forName("org.apache.spark.sql.execution.datasources.parquet.ParquetReadSupport")
    val ctor = cls.getConstructors.maxBy(_.getParameterCount)
    val wantsSpec = ctor.getParameterTypes.exists(_.getName.contains("RebaseSpec"))
    if (wantsSpec) {
      invoke(ctor,
        convertTz,
        Boolean.box(false),
        rebaseArgument(ctor.getParameterTypes()(2), datetimeRebaseMode),
        rebaseArgument(ctor.getParameterTypes()(3), int96RebaseMode))
    } else {
      invoke(ctor,
        convertTz,
        Boolean.box(false),
        datetimeRebaseMode,
        int96RebaseMode)
    }
  }

  private def newAggregate(
      className: String,
      requiredChildDistributionExpressions: Option[Seq[Expression]],
      isStreaming: Boolean,
      numShufflePartitions: Option[Int],
      groupingExpressions: Seq[NamedExpression],
      aggregateExpressions: Seq[AggregateExpression],
      aggregateAttributes: Seq[Attribute],
      initialInputBufferOffset: Int,
      resultExpressions: Seq[NamedExpression],
      child: SparkPlan): AnyRef = {
    val module = companion(className)
    val apply = module.getClass.getMethods
      .filter(method => method.getName == "apply" && method.getParameterCount >= 7)
      .maxBy(_.getParameterCount)
    val args =
      if (apply.getParameterCount >= 9) {
        Seq(
          requiredChildDistributionExpressions,
          Boolean.box(isStreaming),
          numShufflePartitions,
          groupingExpressions,
          aggregateExpressions,
          aggregateAttributes,
          Int.box(initialInputBufferOffset),
          resultExpressions,
          child)
      } else {
        Seq(
          requiredChildDistributionExpressions,
          groupingExpressions,
          aggregateExpressions,
          aggregateAttributes,
          Int.box(initialInputBufferOffset),
          resultExpressions,
          child)
      }
    apply.invoke(module, args.map(_.asInstanceOf[AnyRef]): _*)
  }

  private def companion(className: String): AnyRef = {
    val module = Class.forName(className + "$")
    module.getField("MODULE$").get(null)
  }

  private def invoke(ctor: Constructor[_], args: AnyRef*): AnyRef = {
    ctor.asInstanceOf[Constructor[AnyRef]].newInstance(args: _*)
  }

  private def constructor(cls: Class[_], parameterCount: Int): Constructor[_] = {
    cls.getConstructors
      .find(_.getParameterCount == parameterCount)
      .getOrElse(throw new IllegalStateException(
        s"${cls.getName} constructor($parameterCount) not found"))
  }

  private def rebaseArgument(parameterType: Class[_], mode: LegacyBehaviorPolicy.Value): AnyRef = {
    if (!parameterType.getName.contains("RebaseSpec")) {
      mode
    } else {
      val ctor = parameterType.getConstructors.maxBy(_.getParameterCount)
      invoke(ctor, mode.asInstanceOf[AnyRef], None)
    }
  }

  private def sessionTimeZone: String = {
    java.util.TimeZone.getDefault.getID
  }
}
