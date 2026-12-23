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

package org.apache.spark.sql.execution.datasources
import org.apache.gluten.backendsapi.BackendsApiManager
import org.apache.gluten.config.GlutenConfig
import org.apache.gluten.execution.{ColumnarToRowExecBase}
import org.apache.gluten.execution.datasource.GlutenFormatFactory
import org.apache.gluten.logging.LogLevelUtil
import org.apache.gluten.sql.shims.SparkShimLoader
import org.apache.gluten.datasources.text.OmniTextOptionsAdapter

import org.apache.spark.internal.Logging
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.Attribute
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.execution._
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanExec
import org.apache.spark.sql.execution.command.{CreateDataSourceTableAsSelectCommand, DataWritingCommand, DataWritingCommandExec}
import org.apache.spark.sql.execution.datasources.v2.{AppendDataExec, OverwriteByExpressionExec}
import org.apache.spark.sql.hive.execution.{
  CreateHiveTableAsSelectCommand,
  InsertIntoHiveTable,
  OmniHiveFileFormat,
  OmniInsertIntoHiveTable
}
import org.apache.spark.sql.sources.DataSourceRegister
import org.apache.spark.sql.execution.datasources.text.TextFileFormat
import org.apache.spark.sql.execution.datasources.csv.CSVFileFormat
import org.apache.spark.sql.types.StringType

import java.util.Locale

object OmniGlutenWriterColumnarRules extends Logging with LogLevelUtil {
  // TODO: support ctas in Spark3.4, see https://github.com/apache/spark/pull/39220
  // TODO: support dynamic partition and bucket write
  //  1. pull out `Empty2Null` and required ordering to `WriteFilesExec`, see Spark3.4 `V1Writes`
  //  2. support detect partition value, partition path, bucket value, bucket path at native side,
  //     see `BaseDynamicPartitionDataWriter`
  private val formatMapping = Map(
    "org.apache.hadoop.hive.ql.io.orc.OrcOutputFormat" -> "orc",
    "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat" -> "parquet"
  )

  private val hiveTextOutputFormat =
    "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat"

  private def nativeHiveTableFormat(
      outputFormat: Option[String],
      serde: Option[String]): Option[String] = {
    outputFormat.flatMap(formatMapping.get).orElse {
      if (outputFormat.contains(hiveTextOutputFormat) &&
          serde.exists(OmniTextOptionsAdapter.isSupportedHiveSerde) &&
          GlutenFormatFactory.isRegistered("text")) {
        Some("text")
      } else {
        None
      }
    }.filter(GlutenFormatFactory.isRegistered)
  }

  private def supportsNativeTextWrite(
      fileFormat: FileFormat,
      options: Map[String, String],
      dataColumns: Seq[Attribute]): Boolean = fileFormat match {
    case _: CSVFileFormat =>
      OmniTextOptionsAdapter.validateCsv(OmniTextOptionsAdapter.fromSparkCsv(
        options, dataColumns.toStructType, dataColumns.toStructType, writing = true),
        writing = true).ok()
    case _: TextFileFormat =>
      dataColumns.length == 1 &&
        dataColumns.head.dataType == StringType &&
        OmniTextOptionsAdapter.validateWriteOptions(options).ok()
    case _ => true
  }

  private def isTextWrite(cmd: DataWritingCommand): Boolean = cmd match {
    case command: CreateDataSourceTableAsSelectCommand =>
      command.table.provider.exists(value => value.equalsIgnoreCase("text") || value.equalsIgnoreCase("csv"))
    case command: InsertIntoHadoopFsRelationCommand =>
      command.fileFormat.isInstanceOf[TextFileFormat] || command.fileFormat.isInstanceOf[CSVFileFormat]
    case command: OmniInsertIntoHadoopFsRelationCommand =>
      command.fileFormat.isInstanceOf[TextFileFormat] || command.fileFormat.isInstanceOf[CSVFileFormat]
    case command: InsertIntoHiveTable =>
      command.table.storage.serde.exists(OmniTextOptionsAdapter.isSupportedHiveSerde)
    case command: OmniInsertIntoHiveTable =>
      command.table.storage.serde.exists(OmniTextOptionsAdapter.isSupportedHiveSerde)
    case _ => false
  }

  private[datasources] def resolveWriteValidationOutput(
      child: SparkPlan,
      textWrite: Boolean): Seq[Attribute] = {
    if (!textWrite) {
      child.output
    } else {
      child match {
        // ColumnarWriteFilesExec deliberately exposes an empty output because it is a terminal
        // write node. Text's one-String-column gate must inspect the actual input instead.
        case write: ColumnarWriteFilesExec => write.left.output
        case _ => child.output
      }
    }
  }

  // Same message shape and log level policy as GlutenFallbackReporter so that
  // native-write fallbacks are greppable alongside validation fallbacks.
  private def logFallback(session: SparkSession, nodeName: String, reason: String): Unit = {
    val executionIdInfo = Option(
      session.sparkContext.getLocalProperty(SQLExecution.EXECUTION_ID_KEY))
      .map(id => s"[QueryId=$id]")
      .getOrElse("")
    logOnLevel(
      GlutenConfig.get.validationLogLevel,
      s"Validation failed for plan: $nodeName$executionIdInfo, due to: $reason.")
  }

  private def getNativeFormat(
      session: SparkSession,
      cmd: DataWritingCommand,
      output: Seq[Attribute]): Option[String] = {
    if (!BackendsApiManager.getSettings.enableNativeWriteFiles() ||
        (isTextWrite(cmd) && !GlutenConfig.get.enableOmniText)) {
      val reason =
        if (!BackendsApiManager.getSettings.enableNativeWriteFiles()) {
          "spark.gluten.sql.native.writer.enabled is false"
        } else {
          "omni text write is disabled"
        }
      logFallback(session, cmd.getClass.getSimpleName, reason)
      return None
    }

    cmd match {
      case command: CreateDataSourceTableAsSelectCommand
        if !BackendsApiManager.getSettings.skipNativeCtas(command) =>
        // Spark keeps the provider string exactly as written in the SQL (e.g. "ORC"
        // for `USING ORC`), while GlutenFormatFactory keys are lowercase.
        val format = command.table.provider
          .map(_.toLowerCase(Locale.ROOT))
          .filter(GlutenFormatFactory.isRegistered)
          .filter {
            case "csv" =>
              val partitions = command.table.partitionColumnNames.toSet
              val schema = output.filterNot(attr => partitions.contains(attr.name)).toStructType
              OmniTextOptionsAdapter.validateCsv(OmniTextOptionsAdapter.fromSparkCsv(
                command.table.storage.properties, schema, schema, writing = true),
                writing = true).ok()
            case "text" =>
              val partitionNames = command.table.partitionColumnNames.toSet
              val dataColumns = output.filterNot(attr => partitionNames.contains(attr.name))
              dataColumns.length == 1 &&
                dataColumns.head.dataType == StringType &&
                OmniTextOptionsAdapter
                  .validateWriteOptions(command.table.storage.properties)
                  .ok()
            case _ => true
          }
        if (format.isEmpty) {
          logFallback(
            session,
            command.getClass.getSimpleName,
            s"provider=${command.table.provider} of table ${command.table.identifier} " +
              "is not eligible for native write")
        }
        format
      case command: InsertIntoHadoopFsRelationCommand
        if !BackendsApiManager.getSettings.skipNativeInsertInto(command) =>
        val partitionIds = command.partitionColumns.map(_.exprId).toSet
        val dataColumns = output.filterNot(attr => partitionIds.contains(attr.exprId))
        val format = command.fileFormat match {
          case register: DataSourceRegister
            if GlutenFormatFactory.isRegistered(register.shortName()) &&
              supportsNativeTextWrite(command.fileFormat, command.options, dataColumns) =>
            Some(register.shortName())
          case other =>
            logFallback(
              session,
              command.getClass.getSimpleName,
              s"fileFormat=${other.getClass.getSimpleName} is not a registered native format")
            None
        }
        format
      case command: OmniInsertIntoHadoopFsRelationCommand =>
        val partitionIds = command.partitionColumns.map(_.exprId).toSet
        val dataColumns = output.filterNot(attr => partitionIds.contains(attr.exprId))
        val format = command.fileFormat match {
          case register: DataSourceRegister
            if GlutenFormatFactory.isRegistered(register.shortName()) &&
              supportsNativeTextWrite(command.fileFormat, command.options, dataColumns) =>
            Some(register.shortName())
          case other =>
            logFallback(
              session,
              command.getClass.getSimpleName,
              s"fileFormat=${other.getClass.getSimpleName} is not a registered native format")
            None
        }
        format
      case command: OmniInsertIntoHiveTable =>
        val candidate = nativeHiveTableFormat(
          command.table.storage.outputFormat,
          command.table.storage.serde)
        val format = candidate.filter {
          case "text" =>
            val partitionIds = command.partitionColumns.map(_.exprId).toSet
            val dataSchema = output.filterNot(attr => partitionIds.contains(attr.exprId)).toStructType
            command.fileFormat match {
              case hive: OmniHiveFileFormat => hive.validateNativeLazySimpleText(dataSchema).ok()
              case _ => false
            }
          case _ => true
        }
        if (format.isEmpty) {
          logFallback(
            session,
            command.getClass.getSimpleName,
            s"outputFormat=${command.table.storage.outputFormat} of table " +
              s"${command.table.identifier} is not eligible for native write")
        }
        format
      case command: CreateHiveTableAsSelectCommand =>
        val format = command.tableDesc.storage.outputFormat
          .flatMap(formatMapping.get)
          .filter(GlutenFormatFactory.isRegistered)
        if (format.isEmpty) {
          logFallback(
            session,
            command.getClass.getSimpleName,
            s"outputFormat=${command.tableDesc.storage.outputFormat} of table " +
              s"${command.tableDesc.identifier} is not a registered native format")
        }
        format
      case other =>
        val format = SparkShimLoader.getSparkShims.getNativeWriteFormatForHiveCommand(
          cmd,
          formatMapping,
          GlutenFormatFactory.isRegistered(_))
        if (format.isEmpty) {
          logFallback(
            session,
            other.getClass.getSimpleName,
            "command or output format is not eligible for native write")
        }
        format
    }
  }

  case class NativeWritePostRule(session: SparkSession) extends Rule[SparkPlan] {

    private val NOOP_WRITE = "org.apache.spark.sql.execution.datasources.noop.NoopWrite$"

    override def apply(p: SparkPlan): SparkPlan = p match {
      case rc @ AppendDataExec(_, _, write)
        if write.getClass.getName == NOOP_WRITE &&
          BackendsApiManager.getSettings.enableNativeWriteFiles() =>
        injectFakeRowAdaptor(rc, rc.child)
      case rc @ OverwriteByExpressionExec(_, _, write)
        if write.getClass.getName == NOOP_WRITE &&
          BackendsApiManager.getSettings.enableNativeWriteFiles() =>
        injectFakeRowAdaptor(rc, rc.child)
      case rc @ DataWritingCommandExec(cmd, child) =>
        // The same thread can set these properties in the last query submission.
        val validationOutput = resolveWriteValidationOutput(child, isTextWrite(cmd))
        val fields = validationOutput.toStructType.fields
        val schemaSupported = BackendsApiManager.getSettings.supportNativeWrite(fields)
        if (!schemaSupported) {
          logFallback(
            session,
            cmd.getClass.getSimpleName,
            "unsupported schema: " +
              fields.map(f => s"${f.name}:${f.dataType.simpleString}").mkString(", "))
        }
        val format =
          if (schemaSupported) getNativeFormat(session, cmd, validationOutput) else None
        injectSparkLocalProperty(session, format)
        format match {
          case Some(_) =>
            injectFakeRowAdaptor(rc, child)
          case None =>
            rc.withNewChildren(rc.children.map(apply))
        }

      case plan: SparkPlan => plan.withNewChildren(plan.children.map(apply))
    }

    private def injectFakeRowAdaptor(command: SparkPlan, child: SparkPlan): SparkPlan = {
      child match {
        // OmniFileFormatWriter wraps this terminal node's input before executing the write.
        case _: OmniColumnarWriteFilesExec => command
        // if the child is columnar, we can just wrap&transfer the columnar data
        case c2r: ColumnarToRowExecBase =>
          command.withNewChildren(Array(FakeRowAdaptor(c2r.child)))
        // If the child is aqe, we make aqe "support columnar",
        // then aqe itself will guarantee to generate columnar outputs.
        // So FakeRowAdaptor will always consumes columnar data,
        // thus avoiding the case of c2r->aqe->r2c->writer
        case aqe: AdaptiveSparkPlanExec =>
          command.withNewChildren(
            Array(
              FakeRowAdaptor(
                AdaptiveSparkPlanExec(
                  aqe.inputPlan,
                  aqe.context,
                  aqe.preprocessingRules,
                  aqe.isSubquery,
                  supportsColumnar = true
                ))))
        case other =>
          logFallback(
            session,
            command.nodeName,
            s"unexpected child plan ${other.getClass.getSimpleName} under the write command, " +
              "expect ColumnarToRowExecBase or AdaptiveSparkPlanExec")
          command
      }
    }
  }

  def injectSparkLocalProperty(spark: SparkSession, format: Option[String]): Unit = {
    if (format.isDefined) {
      spark.sparkContext.setLocalProperty("isNativeApplicable", true.toString)
      spark.sparkContext.setLocalProperty("nativeFormat", format.get)
      spark.sparkContext.setLocalProperty(
        "staticPartitionWriteOnly",
        BackendsApiManager.getSettings.staticPartitionWriteOnly().toString)
    } else {
      spark.sparkContext.setLocalProperty("isNativeApplicable", null)
      spark.sparkContext.setLocalProperty("nativeFormat", null)
      spark.sparkContext.setLocalProperty("staticPartitionWriteOnly", null)
    }
  }
}
