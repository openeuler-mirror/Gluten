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

import org.apache.gluten.backendsapi.{BackendsApiManager, TransformerApi}
import org.apache.gluten.execution.WriteFilesExecTransformer
import org.apache.gluten.expression.{ConverterUtils, OmniIntervalTypeSupport}
import org.apache.gluten.substrait.`type`.TypeNode
import org.apache.gluten.substrait.expression.{ExpressionBuilder, ExpressionNode}
import org.apache.gluten.utils.InputPartitionsUtil
import org.apache.gluten.runtime.OmniRuntimes
import org.apache.gluten.vectorized.OmniPlanEvaluatorJniWrapper

import org.apache.spark.internal.Logging
import org.apache.spark.sql.catalyst.expressions.{Attribute, Expression, Literal}
import org.apache.spark.sql.catalyst.optimizer.OmniFloatingPointArrayKey
import org.apache.spark.sql.connector.read.InputPartition
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, PartitionDirectory}
import org.apache.spark.sql.sources.DataSourceRegister
import org.apache.spark.sql.types.{
  ArrayType,
  CalendarIntervalType,
  DataType,
  DecimalType,
  IntegerType,
  LongType,
  MapType,
  StructType,
  TimestampNTZType,
  TimestampType}
import org.apache.spark.util.collection.BitSet
import org.apache.spark.task.TaskResources

import com.google.protobuf
import com.google.protobuf.{Any, Message, StringValue}

class OmniTransformerApi extends TransformerApi with Logging {

  override def rewriteOrderingKey(key: Expression, input: Seq[Attribute]): Expression =
    OmniFloatingPointArrayKey.rewrite(key, input)

  override def ansiIntervalTypeNode(dataType: DataType, nullable: Boolean): Option[TypeNode] =
    Some(OmniIntervalTypeSupport.typeNode(dataType, nullable))

  override def ansiIntervalLiteralNode(literal: Literal): Option[ExpressionNode] =
    Some(OmniIntervalTypeSupport.literalNode(literal))

  override def extraTypeNode(dataType: DataType, nullable: Boolean): Option[TypeNode] =
    OmniStorageTypes.leafOverride(dataType).map(ConverterUtils.getTypeNode(_, nullable))

  /** Generate Seq[InputPartition] for FileSourceScanExecTransformer. */
  override def genInputPartitionSeq(
      relation: HadoopFsRelation,
      requiredSchema: StructType,
      selectedPartitions: Array[PartitionDirectory],
      output: Seq[Attribute],
      bucketedScan: Boolean,
      optionalBucketSet: Option[BitSet],
      optionalNumCoalescedBuckets: Option[Int],
      disableBucketedScan: Boolean,
      filterExprs: Seq[Expression]): Seq[InputPartition] = {
    InputPartitionsUtil(
      relation,
      requiredSchema,
      selectedPartitions,
      output,
      bucketedScan,
      optionalBucketSet,
      optionalNumCoalescedBuckets,
      disableBucketedScan)
      .genInputPartitionSeq()
  }

  override def createCheckOverflowExprNode(
      args: Object,
      substraitExprName: String,
      childNode: ExpressionNode,
      childResultType: DataType,
      dataType: DecimalType,
      nullable: Boolean,
      nullOnOverflow: Boolean): ExpressionNode = {
    if (childResultType.equals(dataType)) {
      childNode
    } else {
      val typeNode = ConverterUtils.getTypeNode(dataType, nullable)
      ExpressionBuilder.makeCast(typeNode, childNode, !nullOnOverflow)
    }
  }

  override def getNativePlanString(substraitPlan: Array[Byte], details: Boolean): String = {
    TaskResources.runUnsafe {
      val jniWrapper = OmniPlanEvaluatorJniWrapper.create(
        OmniRuntimes.contextInstance(
          BackendsApiManager.getBackendName,
          "OmniTransformerApi#getNativePlanString"))
      jniWrapper.nativePlanString(substraitPlan, details)
    }
  }

  override def packPBMessage(message: Message): protobuf.Any = Any.pack(message, "")

  override def genWriteParameters(write: WriteFilesExecTransformer): protobuf.Any = {

    val fileFormatStr = write.fileFormat match {
      case register: DataSourceRegister =>
        register.shortName
      case _ => "UnknownFileFormat"
    }
    val compressionCodec =
      WriteFilesExecTransformer.getCompressionCodec(write.caseInsensitiveOptions).capitalize
    val writeParametersStr = new StringBuffer("WriteParameters:")
    writeParametersStr.append("is").append(compressionCodec).append("=1")
    writeParametersStr.append(";format=").append(fileFormatStr).append("\n")

    packPBMessage(
      StringValue
        .newBuilder()
        .setValue(writeParametersStr.toString)
        .build())
  }
}

private[gluten] object OmniStorageTypes {
  val calendar: StructType = new StructType()
    .add("months", IntegerType, nullable = false)
    .add("days", IntegerType, nullable = false)
    .add("micros", LongType, nullable = false)

  def leafOverride(dataType: DataType): Option[DataType] = dataType match {
    case TimestampNTZType => Some(TimestampType)
    case CalendarIntervalType => Some(calendar)
    case _ => None
  }

  def hasOverride(dataType: DataType): Boolean = dataType match {
    case ArrayType(element, _) => hasOverride(element)
    case MapType(key, value, _) => hasOverride(key) || hasOverride(value)
    case StructType(fields) => fields.exists(field => hasOverride(field.dataType))
    case leaf => leafOverride(leaf).isDefined
  }

  def physical(dataType: DataType): DataType = dataType match {
    case array: ArrayType => array.copy(elementType = physical(array.elementType))
    case map: MapType =>
      map.copy(keyType = physical(map.keyType), valueType = physical(map.valueType))
    case StructType(fields) =>
      StructType(fields.map(field => field.copy(dataType = physical(field.dataType))))
    case leaf => leafOverride(leaf).getOrElse(leaf)
  }
}
