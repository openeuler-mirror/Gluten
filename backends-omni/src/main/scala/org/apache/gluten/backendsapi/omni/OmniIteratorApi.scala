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

import org.apache.gluten.backendsapi.{BackendsApiManager, IteratorApi}
import org.apache.gluten.config.{GlutenConfig, GlutenNumaBindingInfo}
import org.apache.gluten.datasources.text.OmniTextOptionsAdapter
import org.apache.gluten.execution._
import org.apache.gluten.iterator.Iterators
import org.apache.gluten.metrics.{IMetrics, OmniIteratorMetricsJniWrapper}
import org.apache.gluten.sql.shims.SparkShimLoader
import org.apache.gluten.substrait.plan.PlanNode
import org.apache.gluten.substrait.rel.LocalFilesNode.ReadFileFormat
import org.apache.gluten.substrait.rel.{LocalFilesBuilder, LocalFilesNode, SplitInfo}
import org.apache.gluten.utils._
import org.apache.gluten.vectorized.{ColumnarBatchInIterator, OmniColumnarBatchInIterator, OmniColumnarBatchOutIterator, OmniNativePlanEvaluator, VectorTransferUtils}
import org.apache.hadoop.conf.Configuration
import org.apache.spark.internal.Logging
import org.apache.spark.softaffinity.SoftAffinity
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.catalog.ExternalCatalogUtils
import org.apache.spark.sql.catalyst.util.{DateFormatter, TimestampFormatter}
import org.apache.spark.sql.connector.read.InputPartition
import org.apache.spark.sql.execution.datasources.{FilePartition, PartitionedFile}
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.types._
import org.apache.spark.sql.utils.SparkInputMetricsUtil.InputMetricsWrapper
import org.apache.spark.sql.vectorized.ColumnarBatch
import org.apache.spark.util.{ExecutorManager, SparkDirectoryUtil}
import org.apache.spark.{SparkConf, TaskContext}

import java.lang.{Long => JLong}
import java.nio.charset.StandardCharsets
import java.time.ZoneOffset
import java.util.{UUID, ArrayList => JArrayList, HashMap => JHashMap, Map => JMap}
import scala.collection.JavaConverters._
import scala.util.Try

class OmniIteratorApiImpl extends IteratorApi with Logging {

  private def setLazySimpleFileSchema(
      localFilesNode: LocalFilesNode,
      scan: BasicScanExecTransformer): Unit = {
    val properties = scan.getProperties
    if (scan.fileFormat == ReadFileFormat.TextReadFormat &&
        properties.get(OmniTextOptionsAdapter.CodecKindKey)
          .exists(codec => codec == OmniTextOptionsAdapter.LazySimpleCodec ||
            codec == OmniTextOptionsAdapter.CsvCodec)) {
      val fileSchema = properties
        .get(OmniTextOptionsAdapter.FileSchemaKey)
        .flatMap(value => Try(DataType.fromJson(value)).toOption)
        .collect { case schema: StructType => schema }
        .getOrElse(scan.getDataSchema)
      localFilesNode.setFileSchema(fileSchema)
    }
  }

  private def serializeLocalFiles(
      localFilesNode: LocalFilesNode,
      scan: BasicScanExecTransformer): Array[Byte] = {
    setLazySimpleFileSchema(localFilesNode, scan)
    val localFiles = localFilesNode.toProtobuf
    if (scan.fileFormat != ReadFileFormat.TextReadFormat) {
      return localFiles.toByteArray
    }
    val builder = localFiles.toBuilder
    val paths = (0 until builder.getItemsCount).map(builder.getItems(_).getUriFile)
    val conf = scan.serializableHadoopConf.value
    val compression = OmniTextOptionsAdapter
      .resolveInputCompression(paths, conf)
      .fold(reason => throw new IllegalArgumentException(reason), identity)
    (0 until builder.getItemsCount).foreach { itemIndex =>
      val item = builder.getItemsBuilder(itemIndex)
      if (item.hasText) {
        item.setText(item.getText.toBuilder.setCompressionCodec(compression))
      }
    }
    builder.build().toByteArray
  }

  override def genSplitInfo(
      partition: InputPartition,
      partitionSchema: StructType,
      fileFormat: ReadFileFormat,
      metadataColumnNames: Seq[String],
      properties: Map[String, String]): SplitInfo = {
    partition match {
      case f: FilePartition =>
        if (SparkSession.active.sessionState.conf.getConf(GlutenConfig.ENABLE_DRIVER_TASK_SPLIT_DEBUG)) {
          val hadoopConf = SparkSession.active.sessionState.newHadoopConf()
          f.files.zipWithIndex.foreach {
            case (file, splitIndex) =>
              val path = file.filePath.toString
              val (authority, nameService, namenodeAddresses) =
                getNameServiceInfo(path, hadoopConf)
              val end = file.start + file.length
              logWarning(
                s"GLUTEN_DRIVER_TASK_SPLIT " +
                  s"taskPartitionIndex=${f.index} " +
                  s"splitIndex=$splitIndex " +
                  s"path=$path " +
                  s"authority=$authority " +
                  s"nameService=$nameService " +
                  s"configuredNameNodes=${namenodeAddresses.mkString("[", ",", "]")} " +
                  s"start=${file.start} " +
                  s"end=$end " +
                  s"length=${file.length}")
          }
        }
        val (
          paths,
          starts,
          lengths,
          fileSizes,
          modificationTimes,
          partitionColumns,
          metadataColumns) =
          constructSplitInfo(partitionSchema, f.files, metadataColumnNames)
        val preferredLocations =
          SoftAffinity.getFilePartitionLocations(f)
        LocalFilesBuilder.makeLocalFiles(
          f.index,
          paths,
          starts,
          lengths,
          fileSizes,
          modificationTimes,
          partitionColumns,
          metadataColumns,
          fileFormat,
          preferredLocations.toList.asJava,
          mapAsJavaMap(properties)
        )
      case _ =>
        throw new UnsupportedOperationException(s"Unsupported input partition.")
    }
  }

  private def getNameServiceInfo(
      path: String,
      hadoopConf: Configuration): (String, String, Seq[String]) = {
    try {
      val uri = new java.net.URI(path)
      val authority = Option(uri.getAuthority).getOrElse("<no-authority>")
      val nameService = Option(uri.getHost).getOrElse(authority)
      val namenodeIds =
        Option(hadoopConf.get(s"dfs.ha.namenodes.$nameService"))
          .toSeq
          .flatMap(_.split(","))
          .map(_.trim)
          .filter(_.nonEmpty)
      val namenodeAddresses = namenodeIds.flatMap { nnId =>
        val key = s"dfs.namenode.rpc-address.$nameService.$nnId"
        Option(hadoopConf.get(key)).map(value => s"$nnId=$value")
      }
      (authority, nameService, namenodeAddresses)
    } catch {
      case _: java.net.URISyntaxException =>
        ("<invalid-uri>", "<invalid-uri>", Seq.empty)
    }
  }

  /** Generate native row partition. */
  override def genPartitions(
      wsCtx: WholeStageTransformContext,
      splitInfos: Seq[Seq[SplitInfo]],
      scans: Seq[BasicScanExecTransformer]): Seq[BaseGlutenPartition] = {
    // Only serialize plan once, save lots time when plan is complex.
    val planByteArray = wsCtx.root.toProtobuf.toByteArray

    splitInfos.zipWithIndex.map {
      case (splitInfos, index) =>
        GlutenPartition(
          index,
          planByteArray,
          splitInfos.zipWithIndex.map {
            case (split, scanIndex) =>
              val localFilesNode = split.asInstanceOf[LocalFilesNode]
              scans.lift(scanIndex)
                .map(scan => serializeLocalFiles(localFilesNode, scan))
                .getOrElse(localFilesNode.toProtobuf.toByteArray)
          }.toArray,
          splitInfos.flatMap(_.preferredLocations().asScala).toArray
        )
    }
  }

  private def constructSplitInfo(
      schema: StructType,
      files: Array[PartitionedFile],
      metadataColumnNames: Seq[String]) = {
    val paths = new JArrayList[String]()
    val starts = new JArrayList[JLong]
    val lengths = new JArrayList[JLong]()
    val fileSizes = new JArrayList[JLong]()
    val modificationTimes = new JArrayList[JLong]()
    val partitionColumns = new JArrayList[JMap[String, String]]
    val metadataColumns = new JArrayList[JMap[String, String]]
    files.foreach {
      file =>
        // The "file.filePath" in PartitionedFile is not the original encoded path, so the decoded
        // path is incorrect in some cases and here fix the case of ' ' by using GlutenURLDecoder
        paths.add(
          GlutenURLDecoder
            .decode(file.filePath.toString, StandardCharsets.UTF_8.name()))
        starts.add(JLong.valueOf(file.start))
        lengths.add(JLong.valueOf(file.length))
        val (fileSize, modificationTime) =
          SparkShimLoader.getSparkShims.getFileSizeAndModificationTime(file)
        (fileSize, modificationTime) match {
          case (Some(size), Some(time)) =>
            fileSizes.add(JLong.valueOf(size))
            modificationTimes.add(JLong.valueOf(time))
          case _ => // Do nothing
        }
        val metadataColumn =
          SparkShimLoader.getSparkShims.generateMetadataColumns(file, metadataColumnNames)
        metadataColumns.add(metadataColumn)
        val partitionColumn = new JHashMap[String, String]()
        for (i <- 0 until file.partitionValues.numFields) {
          val partitionColumnValue = if (file.partitionValues.isNullAt(i)) {
            ExternalCatalogUtils.DEFAULT_PARTITION_NAME
          } else {
            val pn = file.partitionValues.get(i, schema.fields(i).dataType)
            schema.fields(i).dataType match {
              case _: BinaryType =>
                new String(pn.asInstanceOf[Array[Byte]], StandardCharsets.UTF_8)
              case _: DateType =>
                DateFormatter.apply().format(pn.asInstanceOf[Integer])
              case _: DecimalType =>
                pn.asInstanceOf[Decimal].toString
              case _: TimestampType =>
                TimestampFormatter
                  .getFractionFormatter(ZoneOffset.UTC)
                  .format(pn.asInstanceOf[java.lang.Long])
              case _ => pn.toString
            }
          }
          partitionColumn.put(schema.names(i), partitionColumnValue)
        }
        partitionColumns.add(partitionColumn)
    }
    (paths, starts, lengths, fileSizes, modificationTimes, partitionColumns, metadataColumns)
  }

  def injectWriteFilesTempPath(path: String): Unit = {
    throw new UnsupportedOperationException("Not currently supported injectWriteFilesTempPath")
  }

  // scalastyle:on argcount
//
//  /** Generate Native FileScanRDD. */
//  override def genNativeFileScanRDD(
//      sparkContext: SparkContext,
//      wsCxt: WholeStageTransformContext,
//      splitInfos: Seq[SplitInfo],
//      numOutputRows: SQLMetric,
//      numOutputBatches: SQLMetric,
//      scanTime: SQLMetric): RDD[ColumnarBatch] = {
//    new OmniNativeFileScanColumnarRDD(
//      sparkContext,
//      wsCxt,
//      splitInfos,
//      numOutputRows,
//      numOutputBatches,
//      scanTime)
//  }
//

  /**
   * Generate Iterator[ColumnarBatch] for first stage. ("first" means it does not depend on other
   * SCAN inputs)
   */
  override def genFirstStageIterator(
      inputPartition: BaseGlutenPartition,
      context: TaskContext,
      pipelineTime: SQLMetric,
      updateInputMetrics: InputMetricsWrapper => Unit,
      updateNativeMetrics: IMetrics => Unit,
      partitionIndex: Int,
      inputIterators: Seq[Iterator[ColumnarBatch]]): Iterator[ColumnarBatch] = {

    assert(
      inputPartition.isInstanceOf[GlutenPartition],
      "Omni backend only accept GlutenPartition.")
    val columnarNativeIterator =
      new JArrayList[ColumnarBatchInIterator](inputIterators.map {
        iter => new OmniColumnarBatchInIterator(BackendsApiManager.getBackendName, iter.asJava)
      }.asJava)

    val transKernel = OmniNativePlanEvaluator.create(BackendsApiManager.getBackendName)

    val splitInfoByteArray = inputPartition
      .asInstanceOf[GlutenPartition]
      .splitInfosByteArray
    val spillDirPath = SparkDirectoryUtil
      .get()
      .namespace("gluten-spill")
      .mkChildDirRoundRobin(UUID.randomUUID.toString)
      .getAbsolutePath

    val outputSchemaStruct = io.substrait.proto.Plan.parseFrom(inputPartition
      .asInstanceOf[GlutenPartition].plan).getRelations(0).getRoot.getOutputSchema
    val typeNodes = VectorTransferUtils.getStructNodeFromProto(outputSchemaStruct)

    val resIter: OmniColumnarBatchOutIterator =
      transKernel.createKernelWithBatchIterator(
        inputPartition.plan,
        splitInfoByteArray,
        columnarNativeIterator,
        partitionIndex,
        BackendsApiManager.getSparkPlanExecApiInstance.rewriteSpillPath(spillDirPath),
        typeNodes
      )

    val itrMetrics = OmniIteratorMetricsJniWrapper.create()
    Iterators
      .wrap(resIter.asScala)
      .protectInvocationFlow()
      .recycleIterator {
        updateNativeMetrics(itrMetrics.fetch(resIter))
        updateInputMetrics(TaskContext.get().taskMetrics().inputMetrics)
        resIter.close()
      }
      //.recyclePayload(batch => batch.close())
      .collectLifeMillis(millis => pipelineTime += millis)
      .asInterruptible(context)
      .create()

  }

  /**
   * Generate Iterator[ColumnarBatch] for final stage. ("Final" means it depends on other SCAN
   * inputs, maybe it was a mistake to use the word "final")
   */
  override def genFinalStageIterator(
      context: TaskContext,
      inputIterators: Seq[Iterator[ColumnarBatch]],
      numaBindingInfo: GlutenNumaBindingInfo,
      sparkConf: SparkConf,
      rootNode: PlanNode,
      pipelineTime: SQLMetric,
      updateNativeMetrics: IMetrics => Unit,
      partitionIndex: Int,
      materializeInput: Boolean): Iterator[ColumnarBatch] = {
    ExecutorManager.tryTaskSet(numaBindingInfo)

  val transKernel = OmniNativePlanEvaluator.create(BackendsApiManager.getBackendName)
  val columnarNativeIterator =
    new JArrayList[ColumnarBatchInIterator](inputIterators.map {
      iter => new OmniColumnarBatchInIterator(BackendsApiManager.getBackendName, iter.asJava)
    }.asJava)
  val spillDirPath = SparkDirectoryUtil
    .get()
    .namespace("gluten-spill")
    .mkChildDirRoundRobin(UUID.randomUUID.toString)
    .getAbsolutePath
  val nativeResultIterator =
    transKernel.createKernelWithBatchIterator(
      rootNode.toProtobuf.toByteArray,
      // Final iterator does not contain scan split, so pass empty split info to native here.
      new Array[Array[Byte]](0),
      columnarNativeIterator,
      partitionIndex,
      BackendsApiManager.getSparkPlanExecApiInstance.rewriteSpillPath(spillDirPath),
      rootNode.getOutputSchema()
    )
  val itrMetrics = OmniIteratorMetricsJniWrapper.create()
  Iterators
    .wrap(nativeResultIterator.asScala)
    .protectInvocationFlow()
    .recycleIterator {
      updateNativeMetrics(itrMetrics.fetch(nativeResultIterator))
      nativeResultIterator.close()
    }
//    .recyclePayload(batch => batch.close())
    .collectLifeMillis(millis => pipelineTime += millis)
    .create()
  }

}
