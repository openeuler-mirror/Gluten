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

import org.apache.gluten.GlutenBuildInfo._
import org.apache.gluten.backendsapi._
import org.apache.gluten.columnarbatch.OmniBatch
import org.apache.gluten.component.Component.BuildInfo
import org.apache.gluten.config.GlutenConfig
import org.apache.gluten.datasources.orc.OmniOrcFileFormat
import org.apache.gluten.datasources.parquet.OmniParquetFileFormat
import org.apache.gluten.execution.{JoinUtils, OmniWindowGroupLimitExecTransformer, ProjectExecTransformerBase, SortExecTransformer, WindowExecTransformer}
import org.apache.gluten.expression.OmniExpressionAdaptor
import org.apache.gluten.datasources.text.{OmniCsvFileFormat, OmniTextFileFormat, OmniTextOptionsAdapter}
import org.apache.gluten.extension.ValidationResult
import org.apache.gluten.extension.columnar.transition.{Convention, ConventionFunc}
import org.apache.gluten.sql.shims.SparkShimLoader
import org.apache.gluten.substrait.plan.PlanNode
import org.apache.gluten.substrait.rel.LocalFilesNode
import org.apache.gluten.substrait.rel.LocalFilesNode.ReadFileFormat
import org.apache.gluten.validate.NativePlanValidationInfo
import org.apache.gluten.vectorized.OmniNativePlanEvaluator
import org.apache.hadoop.hive.ql.plan.FileSinkDesc
import org.apache.spark.shuffle.OmniShuffleUtil
import org.apache.spark.sql.catalyst.catalog.BucketSpec
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Average, Count, First, Last, Max, Min, StddevSamp, StddevPop, VarianceSamp, VariancePop, Sum}
import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, CurrentRow, CumeDist, DenseRank, Expression, Lag, Lead, Literal, NamedExpression, NthValue, NTile, ParseUrl, Rank, PercentRank, RowNumber, SpecifiedWindowFrame, UnboundedFollowing, UnboundedPreceding, WindowExpression}
import org.apache.spark.sql.catalyst.expressions.{And, AttributeReference, BoundReference, CaseWhen, Cast, Coalesce, ElementAt, If, Or}
import org.apache.spark.sql.catalyst.plans.physical.Partitioning
import org.apache.spark.sql.connector.read.{InputPartition, Scan}
import org.apache.spark.sql.execution.{OmniColumnarCachedBatchSerializer, OmniColumnarToRowExec, SparkPlan}
import org.apache.spark.sql.execution.columnar.InMemoryTableScanExec
import org.apache.spark.sql.execution.datasources.FileFormat
import org.apache.spark.sql.execution.datasources.csv.CSVFileFormat
import org.apache.spark.sql.execution.datasources.parquet.ParquetFileFormat
import org.apache.spark.sql.execution.datasources.orc.OrcFileFormat
import org.apache.spark.sql.execution.datasources.text.TextFileFormat
import org.apache.spark.sql.execution.datasources.v2.text.TextScan
import org.apache.spark.sql.execution.datasources.v2.csv.CSVScan
import org.apache.spark.sql.hive.execution.{HiveFileFormat, OmniHiveFileFormat}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.task.TaskResources
import org.apache.spark.unsafe.types.UTF8String
import org.apache.spark.util.SerializableConfiguration

import scala.collection.JavaConverters._
import scala.collection.Seq
import scala.collection.mutable.ArrayBuffer

class OmniBackend extends SubstraitBackend {
//  import OmniBackend._

  override def name(): String = OmniBackend.BACKEND_NAME
  override def buildInfo(): BuildInfo =
    BuildInfo("Omni", OMNI_BRANCH, OMNI_REVISION, OMNI_REVISION_TIME)
  override def iteratorApi(): IteratorApi = new OmniIteratorApiImpl
  override def sparkPlanExecApi(): SparkPlanExecApi = new OmniSparkPlanExecApi
  override def transformerApi(): TransformerApi = new OmniTransformerApi
  override def validatorApi(): ValidatorApi = new OmniValidatorApi
  override def metricsApi(): MetricsApi = new OmniMetricsApiImpl
  override def listenerApi(): ListenerApi = new OmniListenerApi
  override def ruleApi(): RuleApi = new OmniRuleApi
  override def settings(): BackendSettingsApi = OmniBackendSettings

  override def convFuncOverride(): ConventionFunc.Override = new ConventionFunc.Override {
    override def batchTypeOf: PartialFunction[SparkPlan, Convention.BatchType] = {
      case i: InMemoryTableScanExec
          if i.supportsColumnar &&
            i.relation.cacheBuilder.serializer.isInstanceOf[OmniColumnarCachedBatchSerializer] =>
        OmniBatch
    }
  }
}

object OmniBackend {
  val BACKEND_NAME: String = "omni"
  val CONF_PREFIX: String = GlutenConfig.prefixOf(BACKEND_NAME)
}

object DataTypeUtils {
  def isPrimitiveType(dataType: DataType): Boolean = {
    dataType match {
      case BooleanType | ByteType | ShortType | IntegerType | LongType | DoubleType | FloatType | StringType |
           _: DecimalType | DateType | TimestampType | NullType | BinaryType =>
        true
      case _ => false
    }
  }
}

object OmniBackendSettings extends BackendSettingsApi {
  val SHUFFLE_SUPPORTED_CODEC = Set("lz4", "zstd", "snappy", "zlib")
  val GLUTEN_OMNI_UDF_LIB_PATHS = OmniBackend.CONF_PREFIX + ".udfLibraryPaths"
  val GLUTEN_OMNI_DRIVER_UDF_LIB_PATHS = OmniBackend.CONF_PREFIX + ".driver.udfLibraryPaths"
  val GLUTEN_OMNI_INTERNAL_UDF_LIB_PATHS = OmniBackend.CONF_PREFIX + ".internal.udfLibraryPaths"
  val GLUTEN_OMNI_UDF_ALLOW_TYPE_CONVERSION = OmniBackend.CONF_PREFIX + ".udfAllowTypeConversion"

  /** The columnar-batch type this backend is by default using. */
  override def primaryBatchType: Convention.BatchType = OmniBatch

  override def enableJoinKeysRewrite(): Boolean = false

  override def validateScanExec(
      format: ReadFileFormat,
      fields: Array[StructField],
      rootPaths: Seq[String],
      properties: Map[String, String],
      serializableHadoopConf: Option[SerializableConfiguration] = None): ValidationResult = {
    def checkUnsupportedDataTypes: ValidationResult = {
      //Collect unsupported types
      val unsupportedDataTypes = fields.map(_.dataType).collect {
        case t if OmniStorageTypes.hasOverride(t) => s"$t requires a Spark reader"
        case m: MapType
          if (!DataTypeUtils.isPrimitiveType(m.keyType) || !DataTypeUtils.isPrimitiveType(m.valueType)) => "nested MapType"
        case a: ArrayType
          if (!DataTypeUtils.isPrimitiveType(a.elementType)) => "nested ArrayType"
      }
      for (unsupportedDataType <- unsupportedDataTypes) {
        return ValidationResult.failed(s"Validation failed for ${this.getClass.toString}"
          + s"deu to: data type $unsupportedDataType in file schema.")
      }
      ValidationResult.succeeded
    }
    format match {
      case ReadFileFormat.ParquetReadFormat => checkUnsupportedDataTypes
      case ReadFileFormat.OrcReadFormat => checkUnsupportedDataTypes
      case ReadFileFormat.TextReadFormat if !GlutenConfig.get.enableOmniText =>
        ValidationResult.failed("Native Text datasource support is disabled")
      case ReadFileFormat.TextReadFormat => OmniTextOptionsAdapter.validateRead(properties)
      case _ => ValidationResult.failed(s"Unsupported file format $format")
    }
  }

  override def needOutputSchemaForPlan(): Boolean = true

  override def getSubstraitReadFileFormatV1(
      fileFormat: FileFormat): LocalFilesNode.ReadFileFormat = {
    fileFormat.getClass.getSimpleName match {
      case "OrcFileFormat" => ReadFileFormat.OrcReadFormat
      case "ParquetFileFormat" => ReadFileFormat.ParquetReadFormat
      case "OmniOrcFileFormat" => ReadFileFormat.OrcReadFormat
      case "OmniParquetFileFormat" => ReadFileFormat.ParquetReadFormat
      case "TextFileFormat" => ReadFileFormat.TextReadFormat
      // Delta Lake and other workflows scan JSON (e.g. _delta_log); Omni has no native JSON scan —
      // map to a concrete ReadFileFormat so validation fails cleanly and the scan falls back to JVM.
      case "JsonFileFormat" | "JSONFileFormat" => ReadFileFormat.JsonReadFormat
      case "CSVFileFormat" => ReadFileFormat.TextReadFormat
      case _ => ReadFileFormat.UnknownFormat
    }
  }

  override def getSubstraitReadFileFormatV2(scan: Scan): LocalFilesNode.ReadFileFormat = {
    scan.getClass.getSimpleName match {
      case "OrcScan" => ReadFileFormat.OrcReadFormat
      case "ParquetScan" => ReadFileFormat.ParquetReadFormat
      case "DwrfScan" => ReadFileFormat.DwrfReadFormat
      case "TextScan" | "CSVScan" => ReadFileFormat.TextReadFormat
      case _ => ReadFileFormat.UnknownFormat
    }
  }

  override def getSubstraitReadFilePropertiesV2(scan: Scan): Map[String, String] = scan match {
    case csv: CSVScan =>
      OmniTextOptionsAdapter.fromSparkCsv(
        csv.options.asCaseSensitiveMap().asScala.toMap, csv.dataSchema, csv.readDataSchema)
    case textScan: TextScan =>
      val options = textScan.options.asCaseSensitiveMap().asScala.toMap
      // Spark 3.2/3.3 TextScan does not expose dataSchema; Spark Text's file schema is fixed.
      val textFileSchema = new StructType().add("value", StringType)
      OmniTextOptionsAdapter
        .fromSparkText(options, textFileSchema, textScan.readDataSchema)
        .toProperties
    case _ => Map.empty
  }

  override def supportNativeScanFilter(format: ReadFileFormat): Boolean =
    format != ReadFileFormat.TextReadFormat

  override def validateScanInputPartitions(
      format: ReadFileFormat,
      partitions: => Seq[InputPartition],
      properties: Map[String, String],
      serializableHadoopConf: Option[SerializableConfiguration]): ValidationResult = {
    val supportedTextCombination =
      (properties.get(OmniTextOptionsAdapter.SourceKindKey),
        properties.get(OmniTextOptionsAdapter.CodecKindKey)) match {
        case (Some(OmniTextOptionsAdapter.SparkTextSource),
              Some(OmniTextOptionsAdapter.RawLineCodec)) => true
        case (Some(OmniTextOptionsAdapter.HiveTextSource),
              Some(OmniTextOptionsAdapter.LazySimpleCodec)) => true
        case (Some(OmniTextOptionsAdapter.SparkCsvSource),
              Some(OmniTextOptionsAdapter.CsvCodec)) => true
        case (Some(OmniTextOptionsAdapter.HiveTextSource),
              Some(OmniTextOptionsAdapter.CsvCodec)) => true
        case _ => false
      }
    if (format == ReadFileFormat.TextReadFormat && supportedTextCombination) {
      OmniTextOptionsAdapter.validateInputPartitions(partitions, serializableHadoopConf)
    } else {
      ValidationResult.succeeded
    }
  }

  override def supportNativeWrite(fields: Array[StructField]): Boolean = {
    fields.map {
      field =>
        field.dataType match {
          case _: YearMonthIntervalType => return false
          case _ =>
        }
    }
    true
  }

  override def supportWriteFilesExec(
                                      format: FileFormat,
                                      fields: Array[StructField],
                                      bucketSpec: Option[BucketSpec],
                                      options: Map[String, String]): ValidationResult = {

    def validateHiveFileFormat(hiveFileFormat: FileFormat): Option[String] = {
      val fileSinkConfField = hiveFileFormat.getClass.getDeclaredField("fileSinkConf")
      fileSinkConfField.setAccessible(true)
      val fileSinkConf = fileSinkConfField.get(hiveFileFormat).asInstanceOf[FileSinkDesc]
      val tableInfo = fileSinkConf.getTableInfo
      val outputFileFormatClassName = tableInfo.getOutputFileFormatClassName

      outputFileFormatClassName match {
        case "org.apache.hadoop.hive.ql.io.orc.OrcOutputFormat" =>
          None
        case "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat" =>
          None
        case "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat"
          if OmniTextOptionsAdapter.isSupportedHiveSerde(
            tableInfo.getDeserializerClass.getName) =>
          if (!GlutenConfig.get.enableOmniText) {
            return Some("Native Text datasource support is disabled")
          }
          // WriteFiles includes directory partition columns, unlike the file's data schema.
          // Hive encodes their names as a slash-separated list (V1WritesHiveUtils).
          val partitionNames = Option(tableInfo.getProperties.getProperty("partition_columns"))
            .map(_.split("/").filter(_.nonEmpty)).getOrElse(Array.empty[String])
          val dataFields = fields.filterNot(field => partitionNames.exists(name =>
            SQLConf.get.resolver(name, field.name)))
          OmniHiveFileFormat.nativeTextWriteOptions(fileSinkConf, StructType(dataFields))
            .fold(Some(_), _ => None)
        case _ =>
          Some(
            "HiveFileFormat is supported only with ORC, Parquet, or supported Text SerDes " +
              "and compression codecs as the output file type"
          ) // Unsupported format
      }
    }

    // Validate if all types are supported.
    def validateDataTypes(): Option[String] = {
      val unsupportedTypes: Seq[String] = format match {
        case _: OrcFileFormat | _: OmniOrcFileFormat =>
          fields.flatMap {
            case StructField(_, _: YearMonthIntervalType, _, _) =>
              Some("YearMonthIntervalType")
            case _ => None
          }
        case _ => Seq.empty
      }
      if (unsupportedTypes.nonEmpty) {
        Some(unsupportedTypes.mkString("Found unsupported type:", ",", ""))
      } else {
        None
      }
    }

    def validateFileFormat(): Option[String] = {
      format match {
        case _: TextFileFormat | _: CSVFileFormat | _: OmniTextFileFormat
            if !GlutenConfig.get.enableOmniText =>
          Some("Native Text datasource support is disabled")
        case _: CSVFileFormat | _: OmniCsvFileFormat =>
          val properties = OmniTextOptionsAdapter.fromSparkCsv(
            options, StructType(fields), StructType(fields), writing = true)
          val result = OmniTextOptionsAdapter.validateCsv(properties, writing = true)
          if (result.ok()) None else Some(result.reason())
        case _: OrcFileFormat => None // Orc is directly supported
        case _: ParquetFileFormat => None // Parquet is directly supported
        case _: OmniOrcFileFormat => None // Omni native Orc writer
        case _: OmniParquetFileFormat => None // Omni native Parquet writer
        case _: TextFileFormat | _: OmniTextFileFormat =>
          // WriteFilesExec fields may also contain partition columns. Spark Text validates the
          // actual data schema in prepareWrite, where partition columns have already been removed.
          val result = OmniTextOptionsAdapter.validateWriteOptions(options)
          if (result.ok()) None else Some(result.reason())
        case h: HiveFileFormat if GlutenConfig.get.enableHiveFileFormatWriter =>
          validateHiveFileFormat(h) // Orc via Hive SerDe
        case h: OmniHiveFileFormat if GlutenConfig.get.enableHiveFileFormatWriter =>
          validateHiveFileFormat(h)
        case _ =>
          Some(
            "Only OrcFileFormat, ParquetFileFormat, CSVFileFormat, TextFileFormat, " +
              "OmniOrcFileFormat, OmniParquetFileFormat, OmniCsvFileFormat, " +
              "OmniTextFileFormat and HiveFileFormat are supported."
          ) // Unsupported format
      }
    }
    validateFileFormat().orElse(validateDataTypes()) match {
      case Some(reason) => ValidationResult.failed(reason)
      case _ => ValidationResult.succeeded
    }
  }

  override def shuffleSupportedCodec(): Set[String] = SHUFFLE_SUPPORTED_CODEC

  override def enableNativeWriteFiles(): Boolean = {
    GlutenConfig.get.enableNativeWriter.getOrElse(
      SparkShimLoader.getSparkShims.enableNativeWriteFilesByDefault()
    )
  }

  /** Omni supports AppendDataExec (Iceberg append write uses columnar offload). */
  override def supportAppendDataExec(): Boolean = true

  override def supportSortExec(): Boolean = true
  override def supportTopKOffset(): Boolean = true

  override def supportExpandExec(): Boolean = true
  
  override def supportCartesianProductExec(): Boolean = true

  override def supportWindowGroupLimitExec(rankLikeFunction: Expression): Boolean =
    rankLikeFunction.isInstanceOf[DenseRank] || super.supportWindowGroupLimitExec(rankLikeFunction)

  override def supportWindowExec(windowFunctions: Seq[NamedExpression]): Boolean = {
    var isSupport: Boolean  = true
    windowFunctions.foreach {
      windowExpr =>
        val aliasExpr = windowExpr.asInstanceOf[Alias]
        aliasExpr.child match {
          case wExpression: WindowExpression =>
            val isOffsetFunc = wExpression.windowFunction match {
              case RowNumber() | Rank(_) | PercentRank(_) | CumeDist() | DenseRank(_) =>
                false
              case _: NTile =>
                false
              case _: NthValue =>
                false
              case _: Lead | _: Lag =>
                true
              case AggregateExpression(aggFunction, _, false, _, _) =>
                aggFunction match {
                  case _: Sum =>
                  case _: Max =>
                  case _: Average =>
                  case _: Min =>
                  case _: StddevSamp =>
                  case _: StddevPop =>
                  case _: VarianceSamp =>
                  case _: VariancePop =>
                  case Count(Literal(1, IntegerType) :: Nil) | Count(ArrayBuffer(Literal(1, IntegerType))) =>
                  case Count(_) if aggFunction.children.size == 1 =>
                  case _: First =>
                  case _: Last =>
                  case _ => isSupport = false
                }
                false
              case _ =>
                isSupport = false
                false
            }
            if (!isOffsetFunc) {
              wExpression.windowSpec.frameSpecification match {
                case swf: SpecifiedWindowFrame =>
                  if (swf.lower != UnboundedPreceding && swf.lower != CurrentRow) {
                    isSupport = false
                  }
                  if (swf.upper != UnboundedFollowing && swf.upper != CurrentRow) {
                    isSupport = false
                  }
                case _ =>
              }
            }
          case _ =>
            isSupport = false
        }
    }
    isSupport
  }

  override def supportColumnarShuffleExec(): Boolean = {
    val conf = GlutenConfig.get
    conf.enableColumnarShuffle && (conf.isUseGlutenShuffleManager
      || conf.isUseColumnarShuffleManager
      || conf.isUseCelebornShuffleManager
      || conf.isUseUniffleShuffleManager)
  }

  override def transformCheckOverflow: Boolean = false
}

class OmniValidatorApi extends ValidatorApi {

  import OmniSparkPlanExecApi.hasCustomConverter

  override def doExprValidate(substraitExprName: String, expr: Expression): Boolean = expr match {
    case parseUrl: ParseUrl =>
      val args = parseUrl.children
      // failOnError is a Catalyst attribute; it is not a Substrait argument.
      !parseUrl.failOnError && args.forall(_.dataType == StringType) && (args.size match {
        case 2 => true
        case 3 =>
          args(2) match {
            case Literal(null, StringType) => true
            case Literal(key: UTF8String, StringType) =>
              // Spark embeds the key in a Java regex. Only admit literal-safe keys here.
              key.toString.matches("[A-Za-z0-9_~%-]*")
            case _ => false
          }
        case _ => false
      })
    case cast: Cast
        if cast.dataType == StringType && cast.child.dataType.isInstanceOf[MapType] &&
          SQLConf.get.getConf(SQLConf.LEGACY_COMPLEX_TYPES_TO_STRING) =>
      false
    // These operators cannot eagerly evaluate a registered conversion in an unchosen branch.
    case _: If | _: CaseWhen | _: Coalesce | _: And | _: Or
        if expr.children.drop(1).exists(_.exists(hasCustomConverter)) =>
      false
    // These nodes only carry values. The operator consuming them checks its own support.
    case _: Alias | _: AttributeReference | _: BoundReference | _: Literal => true
    case elementAt: ElementAt
        if SparkShimLoader.getSparkShims.elementAtDefault(elementAt).isDefined =>
      // Only the split_part conversion preserves an out-of-bounds default.
      hasCustomConverter(elementAt)
    case e if hasCustomConverter(e) => true
    case _ =>
      !OmniStorageTypes.hasOverride(expr.dataType) &&
      !expr.children.exists(child => OmniStorageTypes.hasOverride(child.dataType)) &&
      super.doExprValidate(substraitExprName, expr)
  }

  override def doSchemaValidate(plan: SparkPlan): Option[String] = plan match {
    case project: ProjectExecTransformerBase =>
      // Only registered projections can expose a logical type backed by a different native type.
      // Keep the Spark output attributes and the schema rules for all other operators.
      val fields = project.schema.fields.zip(project.list).map {
        case (field, alias: Alias) if hasCustomConverter(alias.child) =>
          field.copy(dataType = OmniStorageTypes.physical(field.dataType))
        case (field, _) => field
      }
      doSchemaValidate(StructType(fields))
    case _: SortExecTransformer | _: WindowExecTransformer | _: OmniWindowGroupLimitExecTransformer |
         _: OmniColumnarToRowExec =>
      validateSchema(plan.schema, allowArrayIntervals = true)
    case _ => super.doSchemaValidate(plan)
  }

  /** Validate against Substrait plan node in native backend. */
  override def doNativeValidateWithFailureReason(plan: PlanNode): ValidationResult = {
    TaskResources.runUnsafe {
      val validator = OmniNativePlanEvaluator.create(BackendsApiManager.getBackendName)
      asValidationResult(validator.doNativeValidateWithFailureReason(plan.toProtobuf.toByteArray))
    }
  }

  private def asValidationResult(info: NativePlanValidationInfo): ValidationResult = {
    if (info.isSupported == 1) {
      return ValidationResult.succeeded
    }
    ValidationResult.failed(
      String.format(
        "Native validation failed: %n%s",
        info.fallbackInfo.asScala.reduce[String] { case (l, r) => l + "\n" + r }))
  }

  /** Validate against ColumnarShuffleExchangeExec. */
  override def doColumnarShuffleExchangeExecValidate(
      outputAttributes: Seq[Attribute],
      outputPartitioning: Partitioning,
      child: SparkPlan): Option[String] = {
    if (outputAttributes.isEmpty) {
      // See: https://github.com/apache/incubator-gluten/issues/7600.
      return Some("Shuffle with empty output schema is not supported")
    }
    if (child.output.isEmpty) {
      // See: https://github.com/apache/incubator-gluten/issues/7600.
      return Some("Shuffle with empty input schema is not supported")
    }
    val res = doSchemaValidateForShuffle(child.schema)
    if (res.isDefined){
      return res
    }
    OmniShuffleUtil.doShuffleValidate(outputAttributes, outputPartitioning, child)
  }

  def doSchemaValidateForShuffle(schema: DataType): Option[String] = {
    if (DataTypeUtils.isPrimitiveType(schema)) {
      return None
    }
    schema match {
      case map: MapType =>
        doSchemaValidate(map.keyType).orElse(doSchemaValidate(map.valueType))
      case struct: StructType =>
        struct.fields.foreach {
          f =>
            val reason = doSchemaValidateForShuffle(f.dataType)
            if (reason.isDefined) {
              return reason
            }
        }
        None
      case array: ArrayType =>
        doSchemaValidate(array.elementType)
      case _ =>
        Some(s"Schema / data type not supported: $schema")
    }
  }

  override def doSchemaValidate(schema: DataType): Option[String] =
    validateSchema(schema, allowArrayIntervals = false)

  private def validateSchema(
      schema: DataType,
      allowArrayIntervals: Boolean,
      insideArray: Boolean = false): Option[String] = {
    if (DataTypeUtils.isPrimitiveType(schema)) {
      return None
    }
    schema match {
      case map: MapType =>
        doSchemaValidate(map.keyType).orElse(doSchemaValidate(map.valueType))
      case struct: StructType =>
        struct.fields.foreach {
          f =>
            val reason = validateSchema(f.dataType, allowArrayIntervals, insideArray)
            if (reason.isDefined) {
              return reason
            }
        }
        None
      case array: ArrayType =>
        validateSchema(array.elementType, allowArrayIntervals, insideArray = true)
      case _: YearMonthIntervalType | _: DayTimeIntervalType if allowArrayIntervals && insideArray =>
        None
      case _: BinaryType =>
        None
      case _ =>
        Some(s"Schema / data type not supported: $schema")
    }
  }

  /** Validate SortMergeJoin before native execution. */
  def doSortMergeJoinValidate(
      leftKeys: Seq[Expression],
      rightKeys: Seq[Expression],
      left: SparkPlan,
      right: SparkPlan): Option[String] = {
    try {
      doSchemaValidateForSmj(left.schema)
        .orElse(doSchemaValidateForSmj(right.schema))
        .orElse(validateSmjJoinKeyExpressions(leftKeys, left.output))
        .orElse(validateSmjJoinKeyExpressions(rightKeys, right.output))
    } catch {
      case e: Exception =>
        Some(s"Omni SMJ not supported for: ${e.getMessage}")
    }
  }

  /**
   * SortMergeJoinScanner initializes compare functions for all columns in the projected batch.
   * MapType columns are not supported and cause runtime failure.
   */
  private def doSchemaValidateForSmj(schema: DataType): Option[String] = {
    schema match {
      case struct: StructType =>
        for (f <- struct.fields) {
          val reason = f.dataType match {
            case _: MapType =>
              Some(s"Unsupported MapType column '${f.name}' for SortMergeJoin")
            case nested: StructType =>
              doSchemaValidateForSmj(nested)
            case ArrayType(elementType, _) =>
              doSchemaValidateForSmj(elementType)
            case _ =>
              None
          }
          if (reason.isDefined) {
            return reason
          }
        }
        None
      case _: MapType =>
        Some("Unsupported MapType for SortMergeJoin")
      case _ =>
        None
    }
  }

  /** Mirror shuffle expression validation for non-trivial join keys (e.g. c_map['number']). */
  private def validateSmjJoinKeyExpressions(
      keys: Seq[Expression],
      output: Seq[Attribute]): Option[String] = {
    if (!JoinUtils.preProjectionNeeded(keys)) {
      return None
    }
    try {
      val exprIdMap = OmniExpressionAdaptor.getExprIdMap(output)
      keys.foreach(key => OmniExpressionAdaptor.rewriteToOmniJsonExpressionLiteral(key, exprIdMap))
      None
    } catch {
      case e: Exception =>
        Some(e.getMessage)
    }
  }
}
