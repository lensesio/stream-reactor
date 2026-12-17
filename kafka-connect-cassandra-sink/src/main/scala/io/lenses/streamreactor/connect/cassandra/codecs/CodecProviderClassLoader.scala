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

import com.typesafe.scalalogging.StrictLogging

import java.net.URL
import java.util
import java.util.Collections
import scala.jdk.CollectionConverters.EnumerationHasAsScala
import scala.jdk.CollectionConverters.SeqHasAsJava
import scala.util.Using

/**
 * Returns this connector's `ConvertingCodecProvider` service file ahead of any other copy on the classpath.
 *
 * dsbulk uses the first provider that accepts a type, in `ServiceLoader` order. If a standalone `dsbulk-codecs-jdk`
 * jar is read first, `NumericConvertingCodecsProvider` claims Connect logical types before
 * [[ConnectLogicalTypesCodecProvider]] sees them. The other copies stay in their original order behind the connector's
 * copy, so no provider is lost.
 */
class CodecProviderClassLoader(parent: ClassLoader) extends ClassLoader(parent) with StrictLogging {

  import CodecProviderClassLoader.ServiceResource
  import CodecProviderClassLoader.declaresConnectorProvider

  override def getResources(name: String): util.Enumeration[URL] =
    if (name == ServiceResource) connectorCopyFirst() else super.getResources(name)

  private def connectorCopyFirst(): util.Enumeration[URL] = {
    val found = super.getResources(ServiceResource).asScala.toList
    found.partition(declaresConnectorProvider) match {
      case (Nil, others) =>
        logger.warn(
          s"No copy of $ServiceResource declares ${classOf[ConnectLogicalTypesCodecProvider].getName}; " +
            "Kafka Connect logical types will not convert. Is the connector assembly on the classpath?",
        )
        Collections.enumeration(others.asJava)
      case (connectorCopies, others) =>
        logger.debug(
          s"Resolving $ServiceResource from ${connectorCopies.mkString(", ")} ahead of ${others.size} other copies",
        )
        Collections.enumeration((connectorCopies ::: others).asJava)
    }
  }
}

object CodecProviderClassLoader {

  private val ServiceResource = "META-INF/services/com.datastax.oss.dsbulk.codecs.api.ConvertingCodecProvider"

  private def declaresConnectorProvider(url: URL): Boolean = {
    val provider = classOf[ConnectLogicalTypesCodecProvider].getName
    Using(scala.io.Source.fromURL(url))(_.getLines().exists(_.trim == provider)).getOrElse(false)
  }

  /**
   * Runs `thunk` with a [[CodecProviderClassLoader]] as the context classloader, which dsbulk's `ServiceLoader.load`
   * reads from.
   */
  def withCodecProviderOrdering[T](thunk: => T): T = {
    val thread   = Thread.currentThread()
    val previous = thread.getContextClassLoader
    thread.setContextClassLoader(new CodecProviderClassLoader(previous))
    try thunk
    finally thread.setContextClassLoader(previous)
  }
}
