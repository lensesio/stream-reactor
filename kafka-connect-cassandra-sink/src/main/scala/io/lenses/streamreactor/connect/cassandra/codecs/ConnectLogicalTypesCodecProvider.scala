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

import com.datastax.oss.driver.api.core.`type`.codec.TypeCodec
import com.datastax.oss.driver.api.core.`type`.codec.TypeCodecs
import com.datastax.oss.driver.api.core.`type`.reflect.GenericType
import com.datastax.oss.driver.api.core.`type`.DataType
import com.datastax.oss.driver.api.core.`type`.DataTypes
import com.datastax.oss.dsbulk.codecs.api.util.TimeUUIDGenerator
import com.datastax.oss.dsbulk.codecs.api.CommonConversionContext
import com.datastax.oss.dsbulk.codecs.api.ConvertingCodec
import com.datastax.oss.dsbulk.codecs.api.ConvertingCodecFactory
import com.datastax.oss.dsbulk.codecs.api.ConvertingCodecProvider
import com.datastax.oss.dsbulk.codecs.jdk.number.NumberToInstantCodec
import com.datastax.oss.dsbulk.codecs.jdk.number.NumberToNumberCodec
import com.datastax.oss.dsbulk.codecs.jdk.number.NumberToUUIDCodec
import com.datastax.oss.dsbulk.codecs.jdk.temporal.DateToTemporalCodec
import com.datastax.oss.dsbulk.codecs.jdk.temporal.DateToUUIDCodec
import com.datastax.oss.dsbulk.codecs.jdk.JdkCodecUtils
import com.typesafe.scalalogging.StrictLogging
import io.lenses.streamreactor.connect.cassandra.codecs.ConnectLogicalTypesCodecProvider.carriesConnectDecimal
import io.lenses.streamreactor.connect.cassandra.codecs.ConnectLogicalTypesCodecProvider.carriesConnectTemporal
import io.lenses.streamreactor.connect.cassandra.codecs.ConnectLogicalTypesCodecProvider.isDecimalTarget

import java.time.Instant
import java.time.LocalDate
import java.time.LocalTime
import java.time.ZoneId
import java.time.ZonedDateTime
import java.util.concurrent.TimeUnit
import java.util.Date
import java.util.Optional
import java.util.UUID

/**
 * Supplies codecs for Kafka Connect logical types.
 *
 * Connect encodes `Timestamp` as `INT64`, `Date` and `Time` as `INT32` and `Decimal` as `BYTES`, keeping the logical
 * identity in `Schema.name()` only. That name is lost by the time the schema is adapted for dsbulk, so a logical field
 * reaches the codec layer declared as `Long`, `Integer` or `ByteBuffer` while its value is a `java.util.Date` or a
 * `java.math.BigDecimal`. Without this provider those fields fail: a `ClassCastException` where dsbulk supplies a
 * numeric codec, a `CodecNotFoundException` where it supplies none.
 *
 * This provider claims the `(CQL type, external type)` pairs those logical types produce and returns a
 * [[ConnectLogicalTypeCodec]] that dispatches on the value's runtime class. It must be registered ahead of the dsbulk
 * `jdk` providers in `META-INF/services`, since `ConvertingCodecFactory` takes the first provider that answers.
 */
class ConnectLogicalTypesCodecProvider extends ConvertingCodecProvider with StrictLogging {

  override def maybeProvide(
    cqlType:          DataType,
    externalJavaType: GenericType[_],
    codecFactory:     ConvertingCodecFactory,
    rootCodec:        Boolean,
  ): Optional[ConvertingCodec[_, _]] = {
    val context = codecFactory.getContext
    val zone    = context.getAttribute[ZoneId](CommonConversionContext.TIME_ZONE)
    val unit    = context.getAttribute[TimeUnit](CommonConversionContext.TIME_UNIT)
    val epoch   = context.getAttribute[ZonedDateTime](CommonConversionContext.EPOCH)

    if (carriesConnectTemporal(externalJavaType) && JdkCodecUtils.isTemporal(cqlType)) {
      Optional.of[ConvertingCodec[_, _]](temporalCodec(cqlType, externalJavaType, zone, unit, epoch))
    } else if (carriesConnectTemporal(externalJavaType) && JdkCodecUtils.isUUID(cqlType)) {
      val generator = context.getAttribute[TimeUUIDGenerator](CommonConversionContext.TIME_UUID_GENERATOR)
      Optional.of[ConvertingCodec[_, _]](
        uuidCodec(cqlType, externalJavaType, codecFactory, zone, unit, epoch, generator),
      )
    } else if (carriesConnectDecimal(externalJavaType) && isDecimalTarget(cqlType)) {
      Optional.of[ConvertingCodec[_, _]](decimalCodec(cqlType, externalJavaType, codecFactory))
    } else {
      logger.debug(
        s"ConnectLogicalTypesCodecProvider: No codec provided for cqlType: $cqlType " +
          s"and externalJavaType: $externalJavaType",
      )
      Optional.empty()
    }
  }

  /**
   * Connect `Timestamp` (INT64), `Date` and `Time` (INT32) all carry a `java.util.Date`; a genuinely numeric field
   * keeps the dsbulk numeric behaviour, which only exists for CQL `timestamp`.
   */
  private def temporalCodec(
    cqlType:      DataType,
    externalType: GenericType[_],
    zone:         ZoneId,
    unit:         TimeUnit,
    epoch:        ZonedDateTime,
  ): ConvertingCodec[_, _] =
    if (cqlType == DataTypes.TIMESTAMP) {
      new ConnectLogicalTypeCodec[Instant](
        TypeCodecs.TIMESTAMP,
        declaredAs(externalType),
        Some(new DateToTemporalCodec(classOf[Date], TypeCodecs.TIMESTAMP, zone)),
        Some(new NumberToInstantCodec(classOf[Number], unit, epoch)),
      )
    } else if (cqlType == DataTypes.DATE) {
      new ConnectLogicalTypeCodec[LocalDate](
        TypeCodecs.DATE,
        declaredAs(externalType),
        Some(new DateToTemporalCodec(classOf[Date], TypeCodecs.DATE, zone)),
        None,
      )
    } else {
      new ConnectLogicalTypeCodec[LocalTime](
        TypeCodecs.TIME,
        declaredAs(externalType),
        Some(new DateToTemporalCodec(classOf[Date], TypeCodecs.TIME, zone)),
        None,
      )
    }

  private def uuidCodec(
    cqlType:      DataType,
    externalType: GenericType[_],
    codecFactory: ConvertingCodecFactory,
    zone:         ZoneId,
    unit:         TimeUnit,
    epoch:        ZonedDateTime,
    generator:    TimeUUIDGenerator,
  ): ConvertingCodec[_, _] = {
    val target: TypeCodec[UUID] = codecFactory.getCodecRegistry.codecFor(cqlType)
    val dateToInstant   = new DateToTemporalCodec(classOf[Date], TypeCodecs.TIMESTAMP, zone)
    val numberToInstant = new NumberToInstantCodec(classOf[Number], unit, epoch)
    new ConnectLogicalTypeCodec[UUID](
      target,
      declaredAs(externalType),
      Some(new DateToUUIDCodec(target, dateToInstant, generator)),
      Some(new NumberToUUIDCodec(target, numberToInstant, generator)),
    )
  }

  private def decimalCodec(
    cqlType:      DataType,
    externalType: GenericType[_],
    codecFactory: ConvertingCodecFactory,
  ): ConvertingCodec[_, _] = {
    val target: TypeCodec[Number] = codecFactory.getCodecRegistry.codecFor(cqlType)
    new ConnectLogicalTypeCodec[Number](
      target,
      declaredAs(externalType),
      None,
      Some(new NumberToNumberCodec(classOf[Number], target)),
    )
  }

  /**
   * The codec is declared against whatever dsbulk resolved from the Connect schema, so the lookup key it is cached
   * under stays truthful; only the value it accepts is widened.
   */
  private def declaredAs(externalType: GenericType[_]): GenericType[AnyRef] =
    externalType.asInstanceOf[GenericType[AnyRef]]
}

object ConnectLogicalTypesCodecProvider {

  /** The physical types Connect uses for `Timestamp` (INT64) and for `Date` / `Time` (INT32). */
  private def carriesConnectTemporal(externalJavaType: GenericType[_]): Boolean =
    externalJavaType == GenericType.LONG || externalJavaType == GenericType.INTEGER

  /** The physical type Connect uses for `Decimal`. */
  private def carriesConnectDecimal(externalJavaType: GenericType[_]): Boolean =
    externalJavaType == GenericType.BYTE_BUFFER

  private def isDecimalTarget(cqlType: DataType): Boolean =
    cqlType == DataTypes.DECIMAL || cqlType == DataTypes.VARINT
}
