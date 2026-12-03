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
import com.datastax.oss.driver.api.core.`type`.reflect.GenericType
import com.datastax.oss.dsbulk.codecs.api.ConvertingCodec

import java.util.Date

/**
 * Converts a Kafka Connect logical type value to a CQL value, choosing a dsbulk delegate by the value's runtime class.
 *
 * dsbulk sees only the physical type of a logical field (`Integer`, `Long` or `ByteBuffer`), but the `Struct` holds a
 * `java.util.Date` or a `java.math.BigDecimal`. Plain numeric values still go to the numeric delegate, so `codec.unit`
 * and the epoch apply as before. Write-only.
 *
 * @param targetCodec  the driver codec for the CQL column type
 * @param externalType the external type dsbulk resolved from the Connect schema, used as this codec's declared type
 * @param fromDate     delegate for `java.util.Date` values, absent when the CQL type cannot be reached from a date
 * @param fromNumber   delegate for numeric values, absent when the CQL type cannot be reached from a number
 */
class ConnectLogicalTypeCodec[I](
  targetCodec:  TypeCodec[I],
  externalType: GenericType[AnyRef],
  fromDate:     Option[ConvertingCodec[Date, I]],
  fromNumber:   Option[ConvertingCodec[Number, I]],
) extends ConvertingCodec[AnyRef, I](targetCodec, externalType) {

  override def externalToInternal(external: AnyRef): I =
    external match {
      case null => null.asInstanceOf[I]
      case d: Date   => fromDate.fold(unsupported(d))(_.externalToInternal(d))
      case n: Number => fromNumber.fold(unsupported(n))(_.externalToInternal(n))
      case other => unsupported(other)
    }

  override def internalToExternal(internal: I): AnyRef =
    throw new UnsupportedOperationException(
      s"Converting from CQL $cqlTypeName back to a Kafka Connect value is not supported in this codec.",
    )

  private def cqlTypeName: String = getCqlType.asCql(true, true)

  private def unsupported(value: AnyRef): Nothing =
    throw new IllegalArgumentException(
      s"Cannot convert a value of type ${value.getClass.getName} to CQL $cqlTypeName. " +
        s"The Kafka Connect schema declares this field as ${externalType.getRawType.getTypeName}.",
    )
}
