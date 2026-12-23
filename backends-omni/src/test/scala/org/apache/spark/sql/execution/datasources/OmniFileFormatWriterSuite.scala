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

import java.util.{Collections, Properties, TimeZone}

import org.apache.gluten.backendsapi.omni.OmniBackendSettings
import org.apache.gluten.datasources.OmniOrcFormatWriterInjects
import org.apache.gluten.datasources.parquet.OmniParquetFormatWriterInjects
import org.apache.gluten.datasources.text.{
  OmniCsvFormatWriterInjects,
  OmniTextFormatWriterInjects,
  OmniTextOptionsAdapter,
  OmniTextOutputWriter
}
import org.apache.gluten.execution.datasource.GlutenFormatFactory
import org.apache.gluten.substrait.rel.{LocalFilesBuilder, LocalFilesNode}
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat
import org.apache.hadoop.hive.ql.plan.{FileSinkDesc, TableDesc}
import org.apache.hadoop.mapred.TextInputFormat
import org.apache.hadoop.mapreduce.Job
import org.apache.spark.{SparkConf, SparkContext}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.execution.datasources.parquet.ParquetFileFormat
import org.apache.spark.sql.execution.datasources.text.TextFileFormat
import org.apache.spark.sql.hive.execution.{HiveFileFormat, OmniFileSinkDesc, OmniHiveFileFormat}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{IntegerType, StringType, StructType, TimestampType}

import org.mockito.Mockito.{mock, when}
import org.scalatest.funsuite.AnyFunSuite

import scala.collection.JavaConverters._

class OmniFileFormatWriterSuite extends AnyFunSuite {
  private val stringSchema = new StructType().add("value", StringType)

  private def textSink(serde: String): FileSinkDesc = {
    val properties = new Properties()
    properties.setProperty("serialization.lib", serde)
    properties.setProperty("columns", "value")
    properties.setProperty("columns.types", "string")
    val table = new TableDesc(classOf[TextInputFormat],
      classOf[HiveIgnoreKeyTextOutputFormat[_, _]], properties)
    new FileSinkDesc(new Path("/tmp/omni_text_write_validation"), table, false)
  }

  private def omniHiveFormat(sink: FileSinkDesc): OmniHiveFileFormat =
    new OmniHiveFileFormat(OmniFileSinkDesc(
      sink.getDirName.toString, sink.getTableInfo, sink.getCompressed,
      sink.getCompressCodec, sink.getCompressType, sink.getDestTableId))

  private def sparkHiveFormat(sink: FileSinkDesc): HiveFileFormat = {
    val constructor = classOf[HiveFileFormat].getConstructors
      .find(_.getParameterCount == 1).get
    val sinkClass = constructor.getParameterTypes.head
    val argument: AnyRef = if (sinkClass.isInstance(sink)) {
      sink
    } else {
      val snapshot = sinkClass
        .getConstructor(classOf[String], classOf[TableDesc], java.lang.Boolean.TYPE)
        .newInstance(sink.getDirName.toString, sink.getTableInfo,
          java.lang.Boolean.valueOf(sink.getCompressed)).asInstanceOf[AnyRef]
      sinkClass.getMethod("setCompressCodec", classOf[String])
        .invoke(snapshot, sink.getCompressCodec)
      snapshot
    }
    constructor.newInstance(argument).asInstanceOf[HiveFileFormat]
  }

  test("Hive Text planning and prepareWrite share compression and buffer validation") {
    Seq(OmniTextOptionsAdapter.LazySimpleSerdeClass, OmniTextOptionsAdapter.OpenCsvSerdeClass)
      .foreach { serde =>
        val sink = textSink(serde)
        val conf = new Configuration()
        assert(OmniHiveFileFormat.nativeTextWriteOptions(sink, stringSchema, conf).isRight)
        sink.setCompressed(true)
        sink.setCompressCodec(null)
        assert(OmniHiveFileFormat.nativeTextWriteOptions(sink, stringSchema, conf).isLeft)
        sink.setCompressCodec("org.apache.hadoop.io.compress.BZip2Codec")
        assert(OmniHiveFileFormat.nativeTextWriteOptions(sink, stringSchema, conf).isLeft)
        Seq("Snappy" -> "snappy", "Lz4" -> "lz4").foreach { case (codec, key) =>
          sink.setCompressCodec(s"org.apache.hadoop.io.compress.${codec}Codec")
          val bufferKey = s"io.compression.codec.$key.buffersize"
          conf.setInt(bufferKey, 512 * 1024)
          val options = OmniHiveFileFormat.nativeTextWriteOptions(sink, stringSchema, conf)
            .fold(reason => fail(reason), identity)
          assert(options(OmniTextOptionsAdapter.CompressionBlockSizeKey) == "524288")
          conf.setInt(bufferKey, 0)
          assert(OmniHiveFileFormat.nativeTextWriteOptions(sink, stringSchema, conf).isLeft)
        }
      }
  }

  test("Hive OpenCSV write validation excludes directory partitions but checks data types") {
    val conf = new SQLConf()
    conf.setConfString("spark.gluten.sql.native.hive.writer.enabled", "true")
    SQLConf.withExistingConf(conf) {
      val sink = textSink(OmniTextOptionsAdapter.OpenCsvSerdeClass)
      sink.getTableInfo.getProperties.setProperty("partition_columns", "p")
      val format = omniHiveFormat(sink)
      val partitioned = stringSchema.add("p", IntegerType)
      assert(OmniBackendSettings.supportWriteFilesExec(
        format, partitioned.fields, None, Map.empty).ok())
      assert(OmniBackendSettings.supportWriteFilesExec(
        format, stringSchema.fields, None, Map.empty).ok())
      val invalid = new StructType().add("value", IntegerType).add("p", IntegerType)
      assert(!OmniBackendSettings.supportWriteFilesExec(
        format, invalid.fields, None, Map.empty).ok())
    }
  }

  test("Hive Text selects the writer and plan format with a missing or stale nativeFormat") {
    GlutenFormatFactory.register(new OmniOrcFormatWriterInjects(), new OmniParquetFormatWriterInjects(),
      new OmniTextFormatWriterInjects(), new OmniCsvFormatWriterInjects())
    val spark = mock(classOf[SparkSession])
    val sc = mock(classOf[SparkContext])
    when(spark.sparkContext).thenReturn(sc)
    when(sc.conf).thenReturn(new SparkConf(false))
    when(sc.getLocalProperty("isNativeApplicable")).thenReturn("true")
    val format = omniHiveFormat(textSink(OmniTextOptionsAdapter.OpenCsvSerdeClass))
    val invalid = new StructType().add("value", IntegerType)
    SQLConf.withExistingConf(new SQLConf()) {
      Seq(null, "parquet").foreach { localFormat =>
        when(sc.getLocalProperty("nativeFormat")).thenReturn(localFormat)
        val job = Job.getInstance(new Configuration())
        val factory = format.prepareWrite(spark, job, Map.empty, stringSchema)
        assert(factory.newInstance("/tmp/text-write", stringSchema, null)
          .isInstanceOf[OmniTextOutputWriter])
        assert(format.prepareWriteWithNativeFormat(spark, job, stringSchema, true)._2.contains("text"))
        assert(format.prepareWriteWithNativeFormat(spark, job, invalid, true)._2.isEmpty)
      }
      val job = Job.getInstance(new Configuration())
      assert(format.prepareWriteWithNativeFormat(spark, job, stringSchema, false)._2.isEmpty)
      val otherSerde = omniHiveFormat(
        textSink("org.apache.hadoop.hive.serde2.MetadataTypedColumnsetSerDe"))
      assert(otherSerde.prepareWriteWithNativeFormat(spark, job, stringSchema, true)._2.isEmpty)
      SQLConf.get.setConfString("spark.gluten.sql.columnar.backend.omni.text.enabled", "false")
      assert(format.prepareWriteWithNativeFormat(spark, job, stringSchema, true)._2.isEmpty)
    }
  }

  test("Hive LazySimple validates and serializes equivalent JVM UTC time zones as UTC") {
    val sink = textSink(OmniTextOptionsAdapter.LazySimpleSerdeClass)
    val properties = sink.getTableInfo.getProperties
    properties.setProperty("columns.types", "timestamp")
    val schema = new StructType().add("value", TimestampType)
    val conf = new Configuration()
    val sqlConf = new SQLConf()
    sqlConf.setConfString("spark.sql.session.timeZone", "America/Los_Angeles")
    val original = TimeZone.getDefault
    try SQLConf.withExistingConf(sqlConf) {
      Seq("UTC" -> "UTC", "Etc/UTC" -> "UTC", "Asia/Shanghai" -> "Asia/Shanghai").foreach {
        case (zoneId, expected) =>
          TimeZone.setDefault(TimeZone.getTimeZone(zoneId))
          val read = OmniTextOptionsAdapter.fromHiveText(conf, properties, schema, schema)
            .fold(reason => fail(reason), _.toProperties)
          assert(OmniTextOptionsAdapter.validateRead(read).ok())
          val split = LocalFilesBuilder.makeLocalFiles(0, Collections.singletonList("file:///text"),
            Collections.singletonList(0L: java.lang.Long),
            Collections.singletonList(1L: java.lang.Long), Collections.emptyList(),
            Collections.emptyList(), Collections.singletonList(Collections.emptyMap[String, String]()),
            Collections.emptyList(), LocalFilesNode.ReadFileFormat.TextReadFormat,
            Collections.emptyList(), read.asJava)
          assert(split.toProtobuf.getItems(0).getText.getSessionTimezone == expected)
          val write = OmniHiveFileFormat.nativeTextWriteOptions(sink, schema, conf)
            .fold(reason => fail(reason), identity)
          assert(write(OmniTextOptionsAdapter.SessionTimezoneKey) == expected)
      }
      TimeZone.setDefault(TimeZone.getTimeZone("Europe/London"))
      val rejected = OmniHiveFileFormat.nativeTextWriteOptions(sink, schema, conf)
      assert(rejected.left.toOption.exists(_.contains("unsupported timestamp time zone Europe/London")))
    } finally {
      TimeZone.setDefault(original)
    }
  }

  test("GK and Spark Hive sink snapshots preserve Text compression validation") {
    val conf = new SQLConf()
    conf.setConfString("spark.gluten.sql.native.hive.writer.enabled", "true")
    SQLConf.withExistingConf(conf) {
      val sink = textSink(OmniTextOptionsAdapter.LazySimpleSerdeClass)
      for (format <- Seq(omniHiveFormat(sink), sparkHiveFormat(sink))) {
        assert(OmniBackendSettings.supportWriteFilesExec(
          format, stringSchema.fields, None, Map.empty).ok())
      }
      sink.setCompressed(true)
      sink.setCompressCodec("org.apache.hadoop.io.compress.BZip2Codec")
      for (format <- Seq(omniHiveFormat(sink), sparkHiveFormat(sink))) {
        assert(!OmniBackendSettings.supportWriteFilesExec(
          format, stringSchema.fields, None, Map.empty).ok())
      }
    }
  }

  test("eligible Text write resolves its native format without a Spark local format property") {
    val result = OmniFileFormatWriter.resolveTextNativeFormat(
      true,
      new TextFileFormat(),
      stringSchema,
      Map.empty)

    assert(result.contains("text"))
  }

  test("Text execution-side resolution preserves the write gates") {
    val intSchema = new StructType().add("value", IntegerType)

    assert(OmniFileFormatWriter
      .resolveTextNativeFormat(false, new TextFileFormat(), stringSchema, Map.empty)
      .isEmpty)
    assert(OmniFileFormatWriter
      .resolveTextNativeFormat(true, new TextFileFormat(), intSchema, Map.empty)
      .isEmpty)
    assert(OmniFileFormatWriter
      .resolveTextNativeFormat(
        true,
        new TextFileFormat(),
        stringSchema,
        Map("compression" -> "gzip"))
      .contains("text"))
    assert(OmniFileFormatWriter
      .resolveTextNativeFormat(
        true,
        new TextFileFormat(),
        stringSchema,
        Map("compression" -> "bzip2"))
      .isEmpty)
  }

  test("execution-side Text resolution does not affect other file formats") {
    assert(OmniFileFormatWriter
      .resolveTextNativeFormat(true, new ParquetFileFormat(), stringSchema, Map.empty)
      .isEmpty)
  }
}
