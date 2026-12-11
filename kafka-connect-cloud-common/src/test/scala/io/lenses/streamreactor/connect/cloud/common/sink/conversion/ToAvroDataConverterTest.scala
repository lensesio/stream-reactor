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
package io.lenses.streamreactor.connect.cloud.common.sink.conversion

import io.confluent.connect.avro.AvroData
import io.lenses.streamreactor.connect.cloud.common.sink.conversion.TimeUtils.dateWithTimeFieldsOnly
import io.lenses.streamreactor.connect.cloud.common.sink.conversion.TimeUtils.daysSinceEpoch
import org.apache.avro.Conversions
import org.apache.avro.Schema
import org.apache.avro.generic.GenericDatumWriter
import org.apache.avro.generic.GenericFixed
import org.apache.avro.generic.GenericRecord
import org.apache.avro.io.EncoderFactory
import org.apache.kafka.connect.data.SchemaBuilder
import org.apache.kafka.connect.data.Struct
import org.scalatest.funsuite.AnyFunSuiteLike
import org.scalatest.matchers.should.Matchers

import java.io.ByteArrayOutputStream
import java.nio.ByteBuffer
import java.time.Instant
import java.time.temporal.ChronoUnit
import java.util.Date
import scala.jdk.CollectionConverters._

class ToAvroDataConverterTest extends AnyFunSuiteLike with Matchers {

  test("should convert date") {
    val date = Date.from(Instant.now().truncatedTo(ChronoUnit.DAYS))
    val daysSince: Long = daysSinceEpoch(date)
    // For primitive SinkData types, the schema parameter is not used
    val converted = ToAvroDataConverter.convertToGenericRecordWithSchema(DateSinkData(date), null)
    checkValueAndSchema(converted, daysSince)
  }

  test("should convert time") {
    val asDate: Date = dateWithTimeFieldsOnly(12, 30, 45, 450)
    // For primitive SinkData types, the schema parameter is not used
    val converted = ToAvroDataConverter.convertToGenericRecordWithSchema(TimeSinkData(asDate), null)
    checkValueAndSchema(converted, asDate.getTime)
  }

  test("should convert timestamp") {
    val date = Date.from(Instant.now())
    // For primitive SinkData types, the schema parameter is not used
    val converted = ToAvroDataConverter.convertToGenericRecordWithSchema(TimestampSinkData(date), null)
    checkValueAndSchema(converted, date.getTime)
  }

  test("enum field is preserved") {
    val is            = getClass.getResourceAsStream("/avro/enum.avsc")
    val avroSchema    = new org.apache.avro.Schema.Parser().parse(is)
    val avroData      = new AvroData(100)
    val connectSchema = avroData.toConnectSchema(avroSchema)

    val avroSchemaBack = ToAvroDataConverter.convertSchema(connectSchema)
    avroSchemaBack.getField("tenant_cd").schema().getTypes.get(1).getEnumSymbols.asScala.toSet shouldBe Set("one",
                                                                                                            "two",
                                                                                                            "three",
    )
  }

  private def checkValueAndSchema(converted: Any, expectedValue: Long): Any =
    converted match {
      case nonRecordContainer: Long =>
        nonRecordContainer should be(expectedValue)
      case _ => fail("not a non-record container")
    }

  test("should use properly typed default values when field is missing from source struct") {
    // Create an Avro schema with fields that have default values
    val avroSchemaJson =
      """
        |{
        |  "type": "record",
        |  "name": "TestRecord",
        |  "namespace": "test",
        |  "fields": [
        |    {"name": "requiredField", "type": "string"},
        |    {"name": "fieldWithStringDefault", "type": "string", "default": "defaultString"},
        |    {"name": "fieldWithIntDefault", "type": "int", "default": 42},
        |    {"name": "fieldWithNullDefault", "type": ["null", "string"], "default": null},
        |    {"name": "fieldWithBooleanDefault", "type": "boolean", "default": true}
        |  ]
        |}
        |""".stripMargin

    val avroSchema = new Schema.Parser().parse(avroSchemaJson)

    // Create a Connect schema with only the required field (simulating an older schema version)
    val connectSchema = SchemaBuilder.struct()
      .name("test.TestRecord")
      .field("requiredField", org.apache.kafka.connect.data.Schema.STRING_SCHEMA)
      .build()

    val sourceStruct = new Struct(connectSchema)
      .put("requiredField", "testValue")

    val sinkData = StructSinkData(sourceStruct)

    // Convert using the Avro schema which has default values
    val result = ToAvroDataConverter.convertToGenericRecordWithSchema(sinkData, avroSchema)

    result shouldBe a[GenericRecord]
    val record = result.asInstanceOf[GenericRecord]

    // Verify the required field is set correctly
    record.get("requiredField").toString should be("testValue")

    // Verify default values are properly typed (not JsonNodes)
    // String default should be a String, not a TextNode
    val stringDefault = record.get("fieldWithStringDefault")
    stringDefault shouldBe a[java.lang.CharSequence]
    stringDefault.toString should be("defaultString")

    // Int default should be an Integer, not an IntNode
    val intDefault = record.get("fieldWithIntDefault")
    intDefault shouldBe a[java.lang.Integer]
    intDefault should be(42)

    // Null default should be null, not NullNode
    val nullDefault = record.get("fieldWithNullDefault")
    nullDefault should be(null)

    // Boolean default should be a Boolean, not BooleanNode
    val booleanDefault = record.get("fieldWithBooleanDefault")
    booleanDefault shouldBe a[java.lang.Boolean]
    booleanDefault.asInstanceOf[java.lang.Boolean].booleanValue() should be(true)
  }

  // Tests for union type fallback matching.
  // The primary match in extractAndConvertUnionValue matches by Avro type name (e.g. "int", "long").
  // These tests use non-standard field names in the Connect union struct so the primary match fails,
  // forcing the type-based fallback path that maps Connect types to Avro types.

  test("union fallback should match Connect INT32 to Avro INT") {
    val avroSchemaJson =
      """
        |{
        |  "type": "record",
        |  "name": "TestRecord",
        |  "namespace": "test",
        |  "fields": [
        |    {"name": "id", "type": "string"},
        |    {"name": "data", "type": ["null", "int"]}
        |  ]
        |}
        |""".stripMargin
    val avroSchema = new Schema.Parser().parse(avroSchemaJson)

    // Use a field name ("int32_value") that won't match any Avro type name,
    // so the primary name-based match fails and the type-based fallback is exercised.
    val unionSchema = SchemaBuilder.struct()
      .name("io.confluent.connect.avro.Union")
      .field("int32_value", org.apache.kafka.connect.data.Schema.OPTIONAL_INT32_SCHEMA)
      .build()

    val unionStruct = new Struct(unionSchema).put("int32_value", 42)

    val outerSchema = SchemaBuilder.struct()
      .name("test.TestRecord")
      .field("id", org.apache.kafka.connect.data.Schema.STRING_SCHEMA)
      .field("data", unionSchema)
      .build()

    val outerStruct = new Struct(outerSchema).put("id", "test1").put("data", unionStruct)
    val result      = ToAvroDataConverter.convertToGenericRecordWithSchema(StructSinkData(outerStruct), avroSchema)

    result shouldBe a[GenericRecord]
    val record = result.asInstanceOf[GenericRecord]
    record.get("id").toString should be("test1")
    record.get("data") should be(42)
  }

  test("nullable Avro INT should widen Connect INT8 Byte values") {
    val avroSchemaJson =
      """
        |{
        |  "type": "record",
        |  "name": "TestRecord",
        |  "namespace": "test",
        |  "fields": [
        |    {"name": "attempts", "type": ["null", {"type": "int", "connect.type": "int8"}], "default": null}
        |  ]
        |}
        |""".stripMargin
    val avroSchema = new Schema.Parser().parse(avroSchemaJson)

    val connectSchema = SchemaBuilder.struct()
      .name("test.TestRecord")
      .field("attempts", org.apache.kafka.connect.data.Schema.OPTIONAL_INT8_SCHEMA)
      .build()

    val connectStruct = new Struct(connectSchema).put("attempts", 6.toByte)

    val result = ToAvroDataConverter.convertToGenericRecordWithSchema(StructSinkData(connectStruct), avroSchema)

    result shouldBe a[GenericRecord]
    val record = result.asInstanceOf[GenericRecord]
    record.get("attempts") shouldBe a[java.lang.Integer]
    record.get("attempts") should be(6)
  }

  test("nullable Avro INT should widen Connect INT16 Short values") {
    val avroSchemaJson =
      """
        |{
        |  "type": "record",
        |  "name": "TestRecord",
        |  "namespace": "test",
        |  "fields": [
        |    {"name": "attempts", "type": ["null", {"type": "int", "connect.type": "int16"}], "default": null}
        |  ]
        |}
        |""".stripMargin
    val avroSchema = new Schema.Parser().parse(avroSchemaJson)

    val connectSchema = SchemaBuilder.struct()
      .name("test.TestRecord")
      .field("attempts", org.apache.kafka.connect.data.Schema.OPTIONAL_INT16_SCHEMA)
      .build()

    val connectStruct = new Struct(connectSchema).put("attempts", 6.toShort)

    val result = ToAvroDataConverter.convertToGenericRecordWithSchema(StructSinkData(connectStruct), avroSchema)

    result shouldBe a[GenericRecord]
    val record = result.asInstanceOf[GenericRecord]
    record.get("attempts") shouldBe a[java.lang.Integer]
    record.get("attempts") should be(6)
  }

  test("nullable Avro FIXED should be converted to GenericFixed") {
    val avroSchema = new Schema.Parser().parse(
      """{"type": "record", "name": "TestRecord", "namespace": "test", "fields": [
        |  {"name": "id", "type": ["null", {"type": "fixed", "name": "Bytes16", "size": 16}], "default": null}
        |]}""".stripMargin,
    )
    val connectSchema = new AvroData(100).toConnectSchema(avroSchema)
    val writerSchema  = ToAvroDataConverter.convertSchema(connectSchema)
    val bytes         = Array.tabulate[Byte](16)(_.toByte)

    Seq[Any](bytes, ByteBuffer.wrap(bytes)).foreach { value =>
      withClue(value.getClass.getSimpleName) {
        val struct = new Struct(connectSchema).put("id", value)
        val record = ToAvroDataConverter
          .convertToGenericRecordWithSchema(StructSinkData(struct), writerSchema)
          .asInstanceOf[GenericRecord]

        record.get("id") shouldBe a[GenericFixed]
        record.get("id").asInstanceOf[GenericFixed].bytes() shouldBe bytes
        noException should be thrownBy writeAvro(writerSchema, record)
      }
    }
  }

  test("nullable Avro decimal on FIXED should be converted to GenericFixed") {
    val avroSchema = new Schema.Parser().parse(
      """{"type": "record", "name": "TestRecord", "namespace": "test", "fields": [
        |  {"name": "amount", "type": ["null", {"type": "fixed", "name": "Amount", "size": 8,
        |    "logicalType": "decimal", "precision": 10, "scale": 2}], "default": null}
        |]}""".stripMargin,
    )
    val connectSchema = new AvroData(100).toConnectSchema(avroSchema)
    val writerSchema  = ToAvroDataConverter.convertSchema(connectSchema)
    val amount        = new java.math.BigDecimal("-12.34")

    val struct = new Struct(connectSchema).put("amount", amount)
    val record = ToAvroDataConverter
      .convertToGenericRecordWithSchema(StructSinkData(struct), writerSchema)
      .asInstanceOf[GenericRecord]

    val fixedSchema = writerSchema.getField("amount").schema().getTypes.get(1)
    record.get("amount") should be(
      new Conversions.DecimalConversion().toFixed(amount, fixedSchema, fixedSchema.getLogicalType),
    )
    noException should be thrownBy writeAvro(writerSchema, record)
  }

  test("decimal on FIXED in a union with other branches should be converted to GenericFixed") {
    val avroSchema = new Schema.Parser().parse(
      """{"type": "record", "name": "TestRecord", "namespace": "test", "fields": [
        |  {"name": "amount", "type": ["null", {"type": "fixed", "name": "Amount", "size": 8,
        |    "logicalType": "decimal", "precision": 10, "scale": 2}, "string"], "default": null}
        |]}""".stripMargin,
    )
    val connectSchema = new AvroData(100).toConnectSchema(avroSchema)
    val writerSchema  = ToAvroDataConverter.convertSchema(connectSchema)
    val amount        = new java.math.BigDecimal("-12.34")

    val unionSchema = connectSchema.field("amount").schema()
    val struct = new Struct(connectSchema)
      .put("amount", new Struct(unionSchema).put("Amount", amount))
    val record = ToAvroDataConverter
      .convertToGenericRecordWithSchema(StructSinkData(struct), writerSchema)
      .asInstanceOf[GenericRecord]

    val fixedSchema = writerSchema.getField("amount").schema().getTypes.get(1)
    record.get("amount") should be(
      new Conversions.DecimalConversion().toFixed(amount, fixedSchema, fixedSchema.getLogicalType),
    )
    noException should be thrownBy writeAvro(writerSchema, record)
  }

  test("union with decimal on BYTES and decimal on FIXED should route each branch to its own member") {
    val avroSchema = new Schema.Parser().parse(
      """{"type": "record", "name": "TestRecord", "namespace": "test", "fields": [
        |  {"name": "amount", "type": ["null",
        |    {"type": "bytes", "logicalType": "decimal", "precision": 10, "scale": 2},
        |    {"type": "fixed", "name": "Amount", "size": 8, "logicalType": "decimal", "precision": 10, "scale": 2},
        |    "string"], "default": null}
        |]}""".stripMargin,
    )
    val connectSchema = new AvroData(100).toConnectSchema(avroSchema)
    val writerSchema  = ToAvroDataConverter.convertSchema(connectSchema)
    val unionSchema   = connectSchema.field("amount").schema()
    val amount        = new java.math.BigDecimal("12.34")
    val fixedSchema =
      writerSchema.getField("amount").schema().getTypes.asScala.find(_.getType == Schema.Type.FIXED).get

    def convert(branch: String): Any = {
      val struct = new Struct(connectSchema).put("amount", new Struct(unionSchema).put(branch, amount))
      val record = ToAvroDataConverter
        .convertToGenericRecordWithSchema(StructSinkData(struct), writerSchema)
        .asInstanceOf[GenericRecord]
      noException should be thrownBy writeAvro(writerSchema, record)
      record.get("amount")
    }

    convert("Amount") should be(
      new Conversions.DecimalConversion().toFixed(amount, fixedSchema, fixedSchema.getLogicalType),
    )
    convert("bytes") should be(ByteBuffer.wrap(amount.unscaledValue().toByteArray))
  }

  test("decimal union branch should go to the member with its own name before any other decimal member") {
    // A target schema that keeps member names, unlike one built by convertSchema
    val writerSchema = new Schema.Parser().parse(
      """{"type": "record", "name": "TestRecord", "namespace": "test", "fields": [
        |  {"name": "amount", "type": ["null",
        |    {"type": "fixed", "name": "Amount", "size": 8, "logicalType": "decimal", "precision": 10, "scale": 2},
        |    {"type": "fixed", "name": "Price", "size": 8, "logicalType": "decimal", "precision": 18, "scale": 4}],
        |   "default": null}
        |]}""".stripMargin,
    )
    val connectSchema = new AvroData(100).toConnectSchema(writerSchema)
    val unionSchema   = connectSchema.field("amount").schema()
    val price         = new java.math.BigDecimal("1.2345")

    val struct = new Struct(connectSchema).put("amount", new Struct(unionSchema).put("Price", price))
    val record = ToAvroDataConverter
      .convertToGenericRecordWithSchema(StructSinkData(struct), writerSchema)
      .asInstanceOf[GenericRecord]

    val priceSchema = writerSchema.getField("amount").schema().getTypes.get(2)
    record.get("amount") should be(
      new Conversions.DecimalConversion().toFixed(price, priceSchema, priceSchema.getLogicalType),
    )
  }

  test("decimal union branch named like a primitive type should not go to that primitive member") {
    val avroSchema = new Schema.Parser().parse(
      """{"type": "record", "name": "TestRecord", "namespace": "test", "fields": [
        |  {"name": "amount", "type": ["null", {"type": "fixed", "name": "String", "size": 8,
        |    "logicalType": "decimal", "precision": 10, "scale": 2}, "string"], "default": null}
        |]}""".stripMargin,
    )
    val connectSchema = new AvroData(100).toConnectSchema(avroSchema)
    val writerSchema  = ToAvroDataConverter.convertSchema(connectSchema)
    val unionSchema   = connectSchema.field("amount").schema()
    val amount        = new java.math.BigDecimal("12.34")

    val struct = new Struct(connectSchema).put("amount", new Struct(unionSchema).put("String", amount))
    val record = ToAvroDataConverter
      .convertToGenericRecordWithSchema(StructSinkData(struct), writerSchema)
      .asInstanceOf[GenericRecord]

    val fixedSchema =
      writerSchema.getField("amount").schema().getTypes.asScala.find(_.getType == Schema.Type.FIXED).get
    record.get("amount") should be(
      new Conversions.DecimalConversion().toFixed(amount, fixedSchema, fixedSchema.getLogicalType),
    )
  }

  private def writeAvro(schema: Schema, record: GenericRecord): Unit =
    new GenericDatumWriter[Any](schema).write(record,
                                              EncoderFactory.get().binaryEncoder(new ByteArrayOutputStream(), null),
    )

  test("union fallback should match Connect INT64 to Avro LONG") {
    val avroSchemaJson =
      """
        |{
        |  "type": "record",
        |  "name": "TestRecord",
        |  "namespace": "test",
        |  "fields": [
        |    {"name": "id", "type": "string"},
        |    {"name": "data", "type": ["null", "long"]}
        |  ]
        |}
        |""".stripMargin
    val avroSchema = new Schema.Parser().parse(avroSchemaJson)

    val unionSchema = SchemaBuilder.struct()
      .name("io.confluent.connect.avro.Union")
      .field("int64_value", org.apache.kafka.connect.data.Schema.OPTIONAL_INT64_SCHEMA)
      .build()

    val unionStruct = new Struct(unionSchema).put("int64_value", 123456789L)

    val outerSchema = SchemaBuilder.struct()
      .name("test.TestRecord")
      .field("id", org.apache.kafka.connect.data.Schema.STRING_SCHEMA)
      .field("data", unionSchema)
      .build()

    val outerStruct = new Struct(outerSchema).put("id", "test2").put("data", unionStruct)
    val result      = ToAvroDataConverter.convertToGenericRecordWithSchema(StructSinkData(outerStruct), avroSchema)

    result shouldBe a[GenericRecord]
    val record = result.asInstanceOf[GenericRecord]
    record.get("id").toString should be("test2")
    record.get("data") should be(123456789L)
  }

  test("union fallback should match Connect FLOAT32 to Avro FLOAT") {
    val avroSchemaJson =
      """
        |{
        |  "type": "record",
        |  "name": "TestRecord",
        |  "namespace": "test",
        |  "fields": [
        |    {"name": "id", "type": "string"},
        |    {"name": "data", "type": ["null", "float"]}
        |  ]
        |}
        |""".stripMargin
    val avroSchema = new Schema.Parser().parse(avroSchemaJson)

    val unionSchema = SchemaBuilder.struct()
      .name("io.confluent.connect.avro.Union")
      .field("float32_value", org.apache.kafka.connect.data.Schema.OPTIONAL_FLOAT32_SCHEMA)
      .build()

    val unionStruct = new Struct(unionSchema).put("float32_value", 3.14f)

    val outerSchema = SchemaBuilder.struct()
      .name("test.TestRecord")
      .field("id", org.apache.kafka.connect.data.Schema.STRING_SCHEMA)
      .field("data", unionSchema)
      .build()

    val outerStruct = new Struct(outerSchema).put("id", "test3").put("data", unionStruct)
    val result      = ToAvroDataConverter.convertToGenericRecordWithSchema(StructSinkData(outerStruct), avroSchema)

    result shouldBe a[GenericRecord]
    val record = result.asInstanceOf[GenericRecord]
    record.get("id").toString should be("test3")
    record.get("data") should be(3.14f)
  }

  test("union fallback should match Connect FLOAT64 to Avro DOUBLE") {
    val avroSchemaJson =
      """
        |{
        |  "type": "record",
        |  "name": "TestRecord",
        |  "namespace": "test",
        |  "fields": [
        |    {"name": "id", "type": "string"},
        |    {"name": "data", "type": ["null", "double"]}
        |  ]
        |}
        |""".stripMargin
    val avroSchema = new Schema.Parser().parse(avroSchemaJson)

    val unionSchema = SchemaBuilder.struct()
      .name("io.confluent.connect.avro.Union")
      .field("float64_value", org.apache.kafka.connect.data.Schema.OPTIONAL_FLOAT64_SCHEMA)
      .build()

    val unionStruct = new Struct(unionSchema).put("float64_value", 2.71828)

    val outerSchema = SchemaBuilder.struct()
      .name("test.TestRecord")
      .field("id", org.apache.kafka.connect.data.Schema.STRING_SCHEMA)
      .field("data", unionSchema)
      .build()

    val outerStruct = new Struct(outerSchema).put("id", "test4").put("data", unionStruct)
    val result      = ToAvroDataConverter.convertToGenericRecordWithSchema(StructSinkData(outerStruct), avroSchema)

    result shouldBe a[GenericRecord]
    val record = result.asInstanceOf[GenericRecord]
    record.get("id").toString should be("test4")
    record.get("data") should be(2.71828)
  }

  test("union fallback should match Connect STRUCT to Avro RECORD") {
    val avroSchemaJson =
      """
        |{
        |  "type": "record",
        |  "name": "TestRecord",
        |  "namespace": "test",
        |  "fields": [
        |    {"name": "id", "type": "string"},
        |    {
        |      "name": "data",
        |      "type": ["null", {
        |        "type": "record",
        |        "name": "Inner",
        |        "fields": [
        |          {"name": "value", "type": "string"}
        |        ]
        |      }]
        |    }
        |  ]
        |}
        |""".stripMargin
    val avroSchema = new Schema.Parser().parse(avroSchemaJson)

    // Use a field name ("my_struct") that won't match the Avro record name ("Inner" / "test.Inner"),
    // forcing the type-based fallback to match Connect STRUCT -> Avro RECORD.
    val innerConnectSchema = SchemaBuilder.struct()
      .name("test.Inner")
      .field("value", org.apache.kafka.connect.data.Schema.STRING_SCHEMA)
      .build()

    val unionSchema = SchemaBuilder.struct()
      .name("io.confluent.connect.avro.Union")
      .field("my_struct", innerConnectSchema)
      .build()

    val innerStruct = new Struct(innerConnectSchema).put("value", "hello")
    val unionStruct = new Struct(unionSchema).put("my_struct", innerStruct)

    val outerSchema = SchemaBuilder.struct()
      .name("test.TestRecord")
      .field("id", org.apache.kafka.connect.data.Schema.STRING_SCHEMA)
      .field("data", unionSchema)
      .build()

    val outerStruct = new Struct(outerSchema).put("id", "test5").put("data", unionStruct)
    val result      = ToAvroDataConverter.convertToGenericRecordWithSchema(StructSinkData(outerStruct), avroSchema)

    result shouldBe a[GenericRecord]
    val record      = result.asInstanceOf[GenericRecord]
    val innerRecord = record.get("data").asInstanceOf[GenericRecord]
    record.get("id").toString should be("test5")
    innerRecord.get("value").toString should be("hello")
  }

  test("should use properly typed default values for nested struct fields") {
    // Create an Avro schema with a nested struct that has default values
    val avroSchemaJson =
      """
        |{
        |  "type": "record",
        |  "name": "OuterRecord",
        |  "namespace": "test",
        |  "fields": [
        |    {"name": "id", "type": "string"},
        |    {
        |      "name": "nested",
        |      "type": {
        |        "type": "record",
        |        "name": "NestedRecord",
        |        "fields": [
        |          {"name": "existingField", "type": "string"},
        |          {"name": "newFieldWithDefault", "type": "long", "default": 12345}
        |        ]
        |      }
        |    }
        |  ]
        |}
        |""".stripMargin

    val avroSchema = new Schema.Parser().parse(avroSchemaJson)

    // Create Connect schemas - the nested schema is missing the newFieldWithDefault
    val nestedConnectSchema = SchemaBuilder.struct()
      .name("test.NestedRecord")
      .field("existingField", org.apache.kafka.connect.data.Schema.STRING_SCHEMA)
      .build()

    val outerConnectSchema = SchemaBuilder.struct()
      .name("test.OuterRecord")
      .field("id", org.apache.kafka.connect.data.Schema.STRING_SCHEMA)
      .field("nested", nestedConnectSchema)
      .build()

    val nestedStruct = new Struct(nestedConnectSchema)
      .put("existingField", "nestedValue")

    val outerStruct = new Struct(outerConnectSchema)
      .put("id", "outer123")
      .put("nested", nestedStruct)

    val sinkData = StructSinkData(outerStruct)

    val result = ToAvroDataConverter.convertToGenericRecordWithSchema(sinkData, avroSchema)

    result shouldBe a[GenericRecord]
    val record       = result.asInstanceOf[GenericRecord]
    val nestedRecord = record.get("nested").asInstanceOf[GenericRecord]

    record.get("id").toString should be("outer123")
    nestedRecord.get("existingField").toString should be("nestedValue")

    // Verify the default value in nested struct is properly typed
    val longDefault = nestedRecord.get("newFieldWithDefault")
    longDefault shouldBe a[java.lang.Long]
    longDefault should be(12345L)
  }

}
