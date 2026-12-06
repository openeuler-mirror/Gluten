/*
 * Copyright (c) Huawei Technologies Co., Ltd. 2026-2026. All rights reserved.
 */
package org.apache.gluten.execution

import com.huawei.boostkit.spark.jni.{OrcPushFilterBuilder, ParquetPushFilterBuilder}
import com.huawei.boostkit.spark.timestamp.TimestampUtil
import org.apache.gluten.config.GlutenConfig.COLUMNAR_OMNI_ENABLE_VEC_PREDICATE_FILTER
import org.apache.gluten.sql.shims.SparkShimLoader
import org.apache.gluten.substrait.rel.LocalFilesNode.ReadFileFormat

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeReference, DynamicPruningExpression, Expression, Literal}
import org.apache.spark.sql.catalyst.plans.QueryPlan
import org.apache.spark.sql.connector.catalog.Table
import org.apache.spark.sql.connector.read.Scan
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.datasources.FilterConverter
import org.apache.spark.sql.execution.datasources.v2.BatchScanExec
import org.apache.spark.sql.execution.ProjectExec
import org.apache.spark.sql.internal.SQLConf

/**
 * Omni Paimon scan: extends [[PaimonScanTransformer]] to inject ORC/Parquet push-filter JSON
 * so the native reader can do stripe/row-group level skipping.
 */
class OmniPaimonScanExecTransformer(
    override val output: Seq[AttributeReference],
    @transient override val scan: Scan,
    override val runtimeFilters: Seq[Expression],
    @transient override val table: Table,
    override val keyGroupedPartitioning: Option[Seq[Expression]] = None,
    override val commonPartitionValues: Option[Seq[(InternalRow, Int)]] = None)
  extends PaimonScanTransformer(
    output = output,
    scan = scan,
    runtimeFilters = runtimeFilters,
    table = table,
    keyGroupedPartitioning = keyGroupedPartitioning,
    commonPartitionValues = commonPartitionValues) {

  override def copy(
      output: Seq[AttributeReference] = this.output,
      scan: Scan = this.scan,
      runtimeFilters: Seq[Expression] = this.runtimeFilters,
      table: Table = this.table,
      keyGroupedPartitioning: Option[Seq[Expression]] = this.keyGroupedPartitioning,
      commonPartitionValues: Option[Seq[(InternalRow, Int)]] = this.commonPartitionValues)
    : OmniPaimonScanExecTransformer = {
    new OmniPaimonScanExecTransformer(
      output, scan, runtimeFilters, table, keyGroupedPartitioning, commonPartitionValues)
  }

  override protected def mergePushFilterJson(fileReadJson: String): String = {
    val merged = super.mergePushFilterJson(fileReadJson)
    if (fileFormat == ReadFileFormat.OrcReadFormat && spark32OrcCalendar && merged.endsWith("}")) {
      // Spark 3.2 ORC shows pre-1582 timestamps on the hybrid calendar: the wall
      // clock stays, and the date moves by whole days (1200-03-25 -> 1200-04-01).
      appendSpark32LmtRemainder(merged)
    } else {
      merged
    }
  }

  private def appendSpark32LmtRemainder(json: String): String = {
    val dayMicros = 86400000000L
    val rebase = TimestampUtil.getInstance().getJulianObject(SQLConf.get.sessionLocalTimeZone)
    val withFlag = json.dropRight(1) + ""","orc gregorian to julian":true"""
    if (rebase == null || rebase.getDiffs == null || rebase.getDiffs.isEmpty ||
      rebase.getSwitches == null || rebase.getSwitches.isEmpty) {
      return withFlag + "}"
    }
    var subDay = rebase.getDiffs.head % dayMicros
    if (subDay > dayMicros / 2) {
      subDay -= dayMicros
    } else if (subDay < -(dayMicros / 2)) {
      subDay += dayMicros
    }
    val untilMicros = rebase.getSwitches.last
    withFlag + s""","orc lmt remainder micros":$subDay,"orc lmt until micros":$untilMicros}"""
  }

  private def spark32OrcCalendar: Boolean = {
    try {
      Class.forName("org.apache.spark.sql.catalyst.expressions.Empty2Null")
      false
    } catch {
      case _: ClassNotFoundException => true
    }
  }

  override protected def buildPushFilterJson: String = {
    // Partition columns are not stored inside the ORC/Parquet data files, so filters that
    // reference partition columns (e.g. IsNotNull(sr_returned_date_sk) on a partitioned table)
    // must not be pushed down to the native file-level reader. They are handled by partition
    // pruning instead. Stripping them avoids "Field X does not exist" errors in
    // OrcPushFilterBuilder/ParquetPushFilterBuilder, whose schema (getDataSchema) excludes
    // partition columns.
    val partitionNames = getPartitionSchema.fieldNames.toSet
    val dataOnlyFilters = filterExprs().filterNot { expr =>
      expr.references.exists(attr => partitionNames.contains(attr.name))
    }
    val sourceFilter = FilterConverter.toSourceFilters(dataOnlyFilters).orNull
    fileFormat match {
      case ReadFileFormat.OrcReadFormat =>
        new OrcPushFilterBuilder(getDataSchema, getDataSchema).buildPushFilterJson(
          sourceFilter,
          session.sessionState.conf.getConf(COLUMNAR_OMNI_ENABLE_VEC_PREDICATE_FILTER),
          session.sessionState.conf.orcFilterPushDown)
      case ReadFileFormat.ParquetReadFormat =>
        val datetimeRebaseModeStr =
          session.sessionState.conf.getConf(SQLConf.PARQUET_REBASE_MODE_IN_READ)
        val int96RebaseModeStr =
          session.sessionState.conf.getConf(SQLConf.PARQUET_INT96_REBASE_MODE_IN_READ)
        new ParquetPushFilterBuilder(getDataSchema, getDataSchema, datetimeRebaseModeStr, int96RebaseModeStr)
          .buildPushFilterJson(
            sourceFilter,
            session.sessionState.conf.getConf(COLUMNAR_OMNI_ENABLE_VEC_PREDICATE_FILTER),
            session.sessionState.conf.parquetFilterPushDown)
      case _ => "{}"
    }
  }

  override def doCanonicalize(): OmniPaimonScanExecTransformer = {
    copy(
      output = output.map(QueryPlan.normalizeExpressions(_, output)),
      runtimeFilters = QueryPlan.normalizePredicates(
        runtimeFilters.filterNot(_ == DynamicPruningExpression(Literal.TrueLiteral)),
        output))
  }
}

object OmniPaimonScanExecTransformer {
  def apply(batchScan: BatchScanExec): OmniPaimonScanExecTransformer = {
    new OmniPaimonScanExecTransformer(
      batchScan.output,
      batchScan.scan,
      batchScan.runtimeFilters,
      table = SparkShimLoader.getSparkShims.getBatchScanExecTable(batchScan),
      keyGroupedPartitioning = SparkShimLoader.getSparkShims.getKeyGroupedPartitioning(batchScan),
      commonPartitionValues = SparkShimLoader.getSparkShims.getCommonPartitionValues(batchScan))
  }

  def supportsBatchScan(batchScan: BatchScanExec): Boolean =
    PaimonScanTransformer.supportsBatchScan(batchScan)

  def hasUnsupportedPaimonMetadataColumns(output: Seq[Attribute]): Boolean =
    PaimonScanTransformer.hasUnsupportedPaimonMetadataColumns(output)

  def offload(batchScan: BatchScanExec): SparkPlan = {
    val nativeOutput = PaimonScanTransformer.nativeOutputFor(batchScan)
    val scan = apply(batchScan, nativeOutput)
    if (nativeOutput.map(_.exprId) == batchScan.output.map(_.exprId)) {
      scan
    } else {
      new ProjectExec(PaimonScanTransformer.projectListFor(batchScan.output, nativeOutput), scan)
    }
  }

  private def apply(
      batchScan: BatchScanExec,
      output: Seq[AttributeReference]): OmniPaimonScanExecTransformer = {
    new OmniPaimonScanExecTransformer(
      output,
      batchScan.scan,
      batchScan.runtimeFilters,
      table = SparkShimLoader.getSparkShims.getBatchScanExecTable(batchScan),
      keyGroupedPartitioning = SparkShimLoader.getSparkShims.getKeyGroupedPartitioning(batchScan),
      commonPartitionValues = SparkShimLoader.getSparkShims.getCommonPartitionValues(batchScan))
  }
}
