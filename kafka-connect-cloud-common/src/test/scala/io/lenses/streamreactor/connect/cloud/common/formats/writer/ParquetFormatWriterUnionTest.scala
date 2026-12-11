/*
 * Copyright 2017-2026 Lenses.io Ltd
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.lenses.streamreactor.connect.cloud.common.formats.writer

import io.confluent.connect.avro.AvroData
import io.lenses.streamreactor.connect.cloud.common.formats.reader.ParquetStreamReader
import io.lenses.streamreactor.connect.cloud.common.model.CompressionCodec
import io.lenses.streamreactor.connect.cloud.common.model.CompressionCodecName.UNCOMPRESSED
import io.lenses.streamreactor.connect.cloud.common.model.Offset
import io.lenses.streamreactor.connect.cloud.common.model.Topic
import io.lenses.streamreactor.connect.cloud.common.sink.conversion.NullSinkData
import io.lenses.streamreactor.connect.cloud.common.sink.conversion.StructSinkData
import io.lenses.streamreactor.connect.cloud.common.stream.BuildLocalOutputStream
import org.apache.avro.Schema.Parser
import org.apache.kafka.connect.data.Decimal
import org.apache.kafka.connect.data.Struct
import org.scalatest.EitherValues
import org.scalatest.OptionValues
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.io.BufferedOutputStream
import java.io.File
import java.io.FileInputStream
import java.io.FileOutputStream
import scala.jdk.CollectionConverters._

class ParquetFormatWriterUnionTest extends AnyFlatSpec with Matchers with EitherValues with OptionValues {

  implicit val compressionCodec: CompressionCodec = UNCOMPRESSED.toCodec()
  private val topic = Topic("testTopic")

  "ParquetFormatWriter" should "store a decimal on fixed in a multi-branch union as a decimal, not a string" in {
    val avroSchema = new Parser().parse(
      """{"type": "record", "name": "TestRecord", "namespace": "test", "fields": [
        |  {"name": "amount", "type": ["null", {"type": "fixed", "name": "Amount", "size": 8,
        |    "logicalType": "decimal", "precision": 10, "scale": 2}, "string"], "default": null}
        |]}""".stripMargin,
    )
    val connectSchema = new AvroData(100).toConnectSchema(avroSchema)
    val unionSchema   = connectSchema.field("amount").schema()
    val amount        = new java.math.BigDecimal("-12.34")
    val struct = new Struct(connectSchema)
      .put("amount", new Struct(unionSchema).put("Amount", amount))

    val file = File.createTempFile("parquet-union-test", ".parquet")
    file.deleteOnExit()
    val writer = new ParquetFormatWriter(
      new BuildLocalOutputStream(new BufferedOutputStream(new FileOutputStream(file)), topic.withPartition(0)),
    )
    val written = writer.write(
      MessageDetail(NullSinkData(None), StructSinkData(struct), Map.empty, None, topic, 0, Offset(0)),
    )
    writer.complete() shouldBe Right(())
    written shouldBe Right(())

    val reader = ParquetStreamReader(file.length(), () => Right(new FileInputStream(file))).value
    val readUnion =
      try reader.next().value().asInstanceOf[Struct].getStruct("amount")
      finally reader.close()
    val activeField = readUnion.schema().fields().asScala.find(f => readUnion.get(f) != null).value

    activeField.schema().name() shouldBe Decimal.LOGICAL_NAME
    readUnion.get(activeField) shouldBe amount
  }
}
