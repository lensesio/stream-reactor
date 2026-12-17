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
package io.lenses.streamreactor.connect.cassandra.codecs

import com.datastax.oss.driver.api.core.`type`.reflect.GenericType
import com.datastax.oss.driver.api.core.`type`.DataType
import com.datastax.oss.driver.api.core.`type`.DataTypes
import com.datastax.oss.driver.api.core.uuid.Uuids
import com.datastax.oss.dsbulk.codecs.api.ConversionContext
import com.datastax.oss.dsbulk.codecs.api.ConvertingCodec
import com.datastax.oss.dsbulk.codecs.api.ConvertingCodecFactory
import com.datastax.oss.dsbulk.codecs.text.TextConversionContext
import org.apache.kafka.connect.data.{ Date => ConnectDate }
import org.apache.kafka.connect.data.{ Time => ConnectTime }
import org.apache.kafka.connect.data.{ Timestamp => ConnectTimestamp }
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.math.BigDecimal
import java.math.BigInteger
import java.time.Instant
import java.time.LocalDate
import java.time.LocalTime
import java.time.ZoneId
import java.util.concurrent.TimeUnit
import java.util.UUID

class ConnectLogicalTypesCodecProviderTest extends AnyFunSuite with Matchers {

  /**
   * Resolves a codec the same way `RecordMapper` does, through the full provider chain.
   *
   * This does not test the order of the `META-INF/services` files. On the test classpath this module's `resources`
   * directory comes before the dependency jars, so the connector's copy is always read first.
   * [[CodecProviderClassLoaderTest]] tests the case where a dsbulk jar comes first.
   */
  private def codecFor(
    cqlType:      DataType,
    externalType: GenericType[_],
    context:      ConversionContext = new TextConversionContext(),
  ): ConvertingCodec[AnyRef, AnyRef] =
    new ConvertingCodecFactory(context)
      .createConvertingCodec[AnyRef, AnyRef](cqlType, externalType.asInstanceOf[GenericType[AnyRef]], true)

  private val epochMillis = 1520611952584L

  test("should be consulted before the dsbulk numeric provider for a Connect Timestamp") {
    codecFor(DataTypes.TIMESTAMP, GenericType.LONG) shouldBe a[ConnectLogicalTypeCodec[_]]
    codecFor(DataTypes.DATE, GenericType.INTEGER) shouldBe a[ConnectLogicalTypeCodec[_]]
    codecFor(DataTypes.TIME, GenericType.INTEGER) shouldBe a[ConnectLogicalTypeCodec[_]]
    codecFor(DataTypes.DECIMAL, GenericType.BYTE_BUFFER) shouldBe a[ConnectLogicalTypeCodec[_]]
  }

  test("should not claim types it has no business converting") {
    codecFor(DataTypes.BIGINT, GenericType.LONG) should not be a[ConnectLogicalTypeCodec[_]]
    codecFor(DataTypes.BLOB, GenericType.BYTE_BUFFER) should not be a[ConnectLogicalTypeCodec[_]]
    codecFor(DataTypes.TIMESTAMP, GenericType.STRING) should not be a[ConnectLogicalTypeCodec[_]]
  }

  test("should leave string to timestamp conversion to the dsbulk string codecs") {
    codecFor(DataTypes.TIMESTAMP, GenericType.STRING)
      .externalToInternal("2018-03-09T16:12:32.584Z") shouldBe Instant.ofEpochMilli(epochMillis)
  }

  test("should convert a Connect Timestamp to a CQL timestamp") {
    val value = ConnectTimestamp.toLogical(ConnectTimestamp.SCHEMA, epochMillis)

    codecFor(DataTypes.TIMESTAMP, GenericType.LONG).externalToInternal(value) shouldBe Instant.ofEpochMilli(epochMillis)
  }

  test("should convert a Connect Date to a CQL date") {
    val expected = LocalDate.of(2018, 3, 9)
    val value    = ConnectDate.toLogical(ConnectDate.SCHEMA, expected.toEpochDay.toInt)

    codecFor(DataTypes.DATE, GenericType.INTEGER).externalToInternal(value) shouldBe expected
  }

  test("should convert a Connect Time to a CQL time") {
    val expected = LocalTime.of(17, 12, 32, 584000000)
    val value    = ConnectTime.toLogical(ConnectTime.SCHEMA, (expected.toNanoOfDay / 1000000L).toInt)

    codecFor(DataTypes.TIME, GenericType.INTEGER).externalToInternal(value) shouldBe expected
  }

  test("should convert a Connect Timestamp to a CQL timeuuid") {
    val value = ConnectTimestamp.toLogical(ConnectTimestamp.SCHEMA, epochMillis)

    val uuid = codecFor(DataTypes.TIMEUUID, GenericType.LONG).externalToInternal(value).asInstanceOf[UUID]
    uuid.version() shouldBe 1
    Uuids.unixTimestamp(uuid) shouldBe epochMillis
  }

  test("should convert a Connect Decimal to a CQL decimal, preserving scale") {
    val value = new BigDecimal("1234.5678")

    codecFor(DataTypes.DECIMAL, GenericType.BYTE_BUFFER).externalToInternal(value) shouldBe value
  }

  test("should convert a Connect Decimal to a CQL varint") {
    codecFor(DataTypes.VARINT, GenericType.BYTE_BUFFER)
      .externalToInternal(new BigDecimal("1234")) shouldBe new BigInteger("1234")
  }

  test("should honour codec.timeZone when converting a Connect Timestamp to a CQL date") {
    // 23:30 UTC is already the following day in Tokyo
    val value = ConnectTimestamp.toLogical(ConnectTimestamp.SCHEMA, Instant.parse("2018-03-09T23:30:00Z").toEpochMilli)

    val codec = codecFor(DataTypes.DATE, GenericType.INTEGER, new TextConversionContext().setTimeZone(ZoneId.of("UTC")))
    codec.externalToInternal(value) shouldBe LocalDate.of(2018, 3, 9)

    val tokyo =
      codecFor(DataTypes.DATE, GenericType.INTEGER, new TextConversionContext().setTimeZone(ZoneId.of("Asia/Tokyo")))
    tokyo.externalToInternal(value) shouldBe LocalDate.of(2018, 3, 10)
  }

  test("should leave a plain numeric field to the dsbulk numeric semantics") {
    codecFor(DataTypes.TIMESTAMP, GenericType.LONG)
      .externalToInternal(java.lang.Long.valueOf(epochMillis)) shouldBe Instant.ofEpochMilli(epochMillis)

    val seconds = codecFor(
      DataTypes.TIMESTAMP,
      GenericType.LONG,
      new TextConversionContext().setTimeUnit(TimeUnit.SECONDS),
    )
    seconds.externalToInternal(java.lang.Long.valueOf(1520611952L)) shouldBe Instant.ofEpochSecond(1520611952L)
  }

  test("should convert null to null") {
    codecFor(DataTypes.TIMESTAMP, GenericType.LONG).externalToInternal(null) shouldBe null
    codecFor(DataTypes.DATE, GenericType.INTEGER).externalToInternal(null) shouldBe null
    codecFor(DataTypes.DECIMAL, GenericType.BYTE_BUFFER).externalToInternal(null) shouldBe null
  }

  test("should reject a value it cannot interpret") {
    val thrown = intercept[IllegalArgumentException] {
      codecFor(DataTypes.TIMESTAMP, GenericType.LONG).externalToInternal("not a timestamp")
    }
    thrown.getMessage should include("java.lang.String")

    // a plain number carries no calendar day, so there is nothing sane to convert it to
    intercept[IllegalArgumentException] {
      codecFor(DataTypes.DATE, GenericType.INTEGER).externalToInternal(Integer.valueOf(17599))
    }
  }

  test("should refuse to convert back to a Connect value") {
    intercept[UnsupportedOperationException] {
      codecFor(DataTypes.TIMESTAMP, GenericType.LONG).internalToExternal(Instant.ofEpochMilli(epochMillis))
    }
  }
}
