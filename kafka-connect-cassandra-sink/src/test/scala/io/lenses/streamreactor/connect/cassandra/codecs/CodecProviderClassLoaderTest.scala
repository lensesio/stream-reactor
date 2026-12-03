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
import com.datastax.oss.driver.api.core.`type`.DataTypes
import com.datastax.oss.dsbulk.codecs.api.ConvertingCodec
import com.datastax.oss.dsbulk.codecs.api.ConvertingCodecFactory
import com.datastax.oss.dsbulk.codecs.text.TextConversionContext
import io.lenses.streamreactor.connect.cassandra.codecs.CodecProviderClassLoader.withCodecProviderOrdering
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.net.URL
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.util
import java.util.Collections
import scala.jdk.CollectionConverters.EnumerationHasAsScala
import scala.jdk.CollectionConverters.SeqHasAsJava

/**
 * Puts a standalone `dsbulk-codecs-jdk` jar ahead of the connector jar on the classpath, so `ServiceLoader` reads
 * dsbulk's copy of the `ConvertingCodecProvider` service file before the connector's copy. Without
 * [[CodecProviderClassLoader]], `NumericConvertingCodecsProvider` then claims `(timestamp, Long)` and passes a Connect
 * `Timestamp`, which holds a `java.util.Date`, to `NumberToInstantCodec`.
 */
class CodecProviderClassLoaderTest extends AnyFunSuite with Matchers {

  private val serviceResource = "META-INF/services/com.datastax.oss.dsbulk.codecs.api.ConvertingCodecProvider"

  /** A copy of the service file from `dsbulk-codecs-jdk`, served ahead of the connector's copy. */
  private val dsbulkRegistration: URL = {
    val file = Files.createTempFile("dsbulk-codecs-jdk-services", "")
    file.toFile.deleteOnExit()
    Files.write(
      file,
      """com.datastax.oss.dsbulk.codecs.jdk.bool.BooleanConvertingCodecsProvider
        |com.datastax.oss.dsbulk.codecs.jdk.collection.CollectionConvertingCodecsProvider
        |com.datastax.oss.dsbulk.codecs.jdk.map.MapConvertingCodecsProvider
        |com.datastax.oss.dsbulk.codecs.jdk.number.NumericConvertingCodecsProvider
        |com.datastax.oss.dsbulk.codecs.jdk.temporal.TemporalConvertingCodecsProvider
        |""".stripMargin.getBytes(StandardCharsets.UTF_8),
    )
    file.toUri.toURL
  }

  /** Delegates everything, but serves the dsbulk registration before the real ones -- as a deployment does. */
  private class DsbulkFirstClassLoader(parent: ClassLoader) extends ClassLoader(parent) {
    override def getResources(name: String): util.Enumeration[URL] =
      if (name == serviceResource)
        Collections.enumeration((dsbulkRegistration :: super.getResources(name).asScala.toList).asJava)
      else super.getResources(name)
  }

  private def withContextClassLoader[T](loader: ClassLoader)(thunk: => T): T = {
    val thread   = Thread.currentThread()
    val previous = thread.getContextClassLoader
    thread.setContextClassLoader(loader)
    try thunk
    finally thread.setContextClassLoader(previous)
  }

  private def timestampCodec(): ConvertingCodec[AnyRef, AnyRef] =
    new ConvertingCodecFactory(new TextConversionContext())
      .createConvertingCodec[AnyRef, AnyRef](DataTypes.TIMESTAMP,
                                             GenericType.LONG.asInstanceOf[GenericType[AnyRef]],
                                             true,
      )

  private def dsbulkFirst = new DsbulkFirstClassLoader(getClass.getClassLoader)

  test("the deployed classpath ordering is what breaks Connect logical types") {
    withContextClassLoader(dsbulkFirst) {
      timestampCodec() should not be a[ConnectLogicalTypeCodec[_]]
    }
  }

  test("wrapping the context classloader puts the connector's provider first again") {
    withContextClassLoader(dsbulkFirst) {
      withCodecProviderOrdering {
        timestampCodec() shouldBe a[ConnectLogicalTypeCodec[_]]
      }
    }
  }

  test("every provider stays registered, only the order changes") {
    val before    = dsbulkFirst.getResources(serviceResource).asScala.map(_.toString).toList
    val reordered = new CodecProviderClassLoader(dsbulkFirst).getResources(serviceResource).asScala.toList

    reordered.map(_.toString) should contain theSameElementsAs before
    readLines(reordered.head) should contain(classOf[ConnectLogicalTypesCodecProvider].getName)
    reordered.tail.map(_.toString) should contain(dsbulkRegistration.toString)
  }

  test("the context classloader is restored even when startup fails") {
    val original = Thread.currentThread().getContextClassLoader
    a[IllegalStateException] should be thrownBy withCodecProviderOrdering(throw new IllegalStateException("boom"))
    Thread.currentThread().getContextClassLoader shouldBe original
  }

  private def readLines(url: URL): List[String] = {
    val source = scala.io.Source.fromURL(url)
    try source.getLines().map(_.trim).toList
    finally source.close()
  }
}
