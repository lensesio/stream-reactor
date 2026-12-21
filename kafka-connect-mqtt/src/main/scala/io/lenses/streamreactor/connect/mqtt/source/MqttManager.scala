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
package io.lenses.streamreactor.connect.mqtt.source

import io.lenses.kcql.Kcql
import io.lenses.streamreactor.connect.converters.source.Converter
import io.lenses.streamreactor.connect.mqtt.config.MqttConfigConstants
import io.lenses.streamreactor.connect.mqtt.config.MqttSourceSettings
import com.typesafe.scalalogging.StrictLogging
import org.apache.kafka.common.config.ConfigException
import org.apache.kafka.connect.errors.ConnectException
import org.apache.kafka.connect.source.SourceRecord
import org.eclipse.paho.client.mqttv3._
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence

import java.util
import java.util.Base64
import java.util.concurrent.Executors
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.RejectedExecutionException
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicReference
import scala.jdk.CollectionConverters.ListHasAsScala

class MqttManager(
  connectionFn:  MqttSourceSettings => MqttConnectOptions,
  convertersMap: Map[String, Converter],
  settings:      MqttSourceSettings,
  clientFactory: (String, String) => IMqttClient = new MqttClient(_, _, new MemoryPersistence()),
) extends AutoCloseable
    with StrictLogging
    with MqttCallbackExtended {
  private val kcqlArray = settings.kcql.map(Kcql.parse)

  // This queue is used in messageArrived() callback of MqttClient, hence instantiation should be prior to MqttClient.
  private val queue            = new LinkedBlockingQueue[SourceRecord]()
  private val sourceToTopicMap = kcqlArray.map(c => c.getSource -> c).toMap
  require(kcqlArray.nonEmpty, s"Invalid $kcqlArray parameter. At least one statement needs to be provided")
  private val regexMap = kcqlArray.filter(_.getWithRegex != null).map(k => k -> k.getWithRegex.r).toMap
  private val options  = connectionFn(settings)

  private val subscribeError = new AtomicReference[Throwable]()
  // connectComplete() runs on Paho's callback thread. Subscribing from it blocks that thread until SUBACK, and a
  // persistent session replaying more than 10 queued messages ahead of SUBACK then deadlocks the client.
  private val subscribeExecutor = Executors.newSingleThreadExecutor { (r: Runnable) =>
    val thread = new Thread(r, s"mqtt-source-subscribe-${settings.clientId}")
    thread.setDaemon(true)
    thread
  }

  private val ackTracker = Option.when(settings.manualAcks)(new ManualAckTracker(sendPubAck))

  private val client = createMqttClient()
  if (settings.manualAcks) client.setManualAcks(true)
  client.setCallback(this)

  logger.info(s"Connecting to ${settings.connection}")
  client.connect(options)
  logger.info(s"Connected to ${settings.connection} as ${settings.clientId}")

  // disconnect() throws when the connection is already lost. The client must still be closed, otherwise
  // Paho's automatic reconnect brings it back after the task has stopped.
  override def close(): Unit = {
    subscribeExecutor.shutdown()
    try client.disconnect(5000)
    catch {
      case e: MqttException =>
        logger.warn("Could not disconnect the MQTT client gracefully, forcing it before close", e)
        client.disconnectForcibly(0, 1000)
    } finally client.close()
  }

  /** Acknowledges to the broker the message a committed record came from. A no-op without manual acks. */
  def acknowledge(record: SourceRecord): Unit = ackTracker.foreach(_.acknowledge(record))

  private def sendPubAck(packetId: Int): Unit =
    // A PUBACK queued while disconnected would leave on the next connection, where packet ids start over.
    if (client.isConnected) {
      try client.messageArrivedComplete(packetId, 1)
      catch {
        case e: MqttException =>
          logger.warn(s"Could not acknowledge MQTT message id=$packetId, the broker will redeliver it", e)
      }
    }

  override def deliveryComplete(token: IMqttDeliveryToken): Unit = {}

  private def createMqttClient(): IMqttClient = {
    val servers = settings.connection.split(',').map(_.trim).filter(_.nonEmpty)
    clientFactory(servers.head, settings.clientId)
  }

  private def compareTopic(actualTopic: String, subscribedTopic: String): Boolean =
    actualTopic.matches(
      subscribedTopic.replaceAll("\\$share/.*?/", "")
        .replaceAll("\\+", "[^/]+")
        .replaceAll("#", ".*")
        .replace("$", ".+"),
    )

  private def checkTopic(topic: String, kcql: Kcql): Boolean =
    regexMap.get(kcql).map(r => r.pattern.matcher(topic).matches())
      .getOrElse(compareTopic(topic, kcql.getSource))

  override def messageArrived(topic: String, message: MqttMessage): Unit = {
    if (settings.logMessageReceived) {
      val msg = new String(Base64.getEncoder.encode(message.getPayload))
      logger.debug(
        s"Message received on topic [$topic]. Message id =[${message.getId}] , isDuplicate=${message.isDuplicate}, payload=$msg",
      )
    }

    val acks = ackTracker.filter(_ => message.getQos > 0)
    if (acks.exists(!_.admit(message.getId, message.isDuplicate))) return

    val matched = sourceToTopicMap
      .filter(t => checkTopic(topic, t._2))
      .map(t => t._2.getSource)

    val wildcard = matched.headOption.getOrElse {
      throw new ConfigException(s"Topic '$topic' can not be matched with a source defined by KCQL.")
    }
    val kcql = sourceToTopicMap
      .getOrElse(
        wildcard,
        throw new ConfigException(
          s"Topic $topic is not configured. Available topics are:${sourceToTopicMap.keySet.mkString(",")}",
        ),
      )

    val kafkaTopic = MqttManager.replaceSlashes(kcql, topic)

    val converter = convertersMap.getOrElse(
      wildcard,
      throw new RuntimeException(s"$wildcard topic is missing the converter instance."),
    )

    // is we are dealing with avro we need the wildcard to lookup the avro schema
    val sourceTopic = if (settings.avro) wildcard else topic

    if (!message.isDuplicate || (settings.processDuplicates && message.isDuplicate)) {
      try {
        val keys = Option(kcql.getWithKeys).map { l =>
          val scalaList: Seq[String] = l.asScala.toSeq
          scalaList
        }.getOrElse(Seq.empty[String])
        Option(converter.convert(kafkaTopic,
                                 sourceTopic,
                                 message.getId.toString,
                                 message.getPayload,
                                 keys,
                                 kcql.getKeyDelimeter,
        )) match {
          case Some(record) =>
            queue.add(acks.fold(record)(_.track(message.getId, record)))
            message.setRetained(false)
          //message.setPayload(Array.empty)
          case None =>
            logger.warn(
              s"Error converting message with id:${message.getId} on topic:$topic. 'null' record returned by converter",
            )
            if (settings.throwOnConversion)
              throw new RuntimeException(
                s"Error converting message with id:${message.getId} on topic:$topic. 'null' record returned by converter",
              )
            else acks.foreach(_.skip(message.getId))
        }

      } catch {
        case e: Exception =>
          logger.error(s"Error handling message with id:${message.getId} on topic:$topic", e)
          if (settings.throwOnConversion) throw e
          else {
            logger.warn(s"Error is handled. Message will be lost! Id = ${message.getId} on topic=$topic")
            acks.foreach(_.skip(message.getId))
          }
      }
    } else acks.foreach(_.skip(message.getId))
  }

  override def connectionLost(cause: Throwable): Unit = {
    logger.warn("Connection lost. Re-connecting is set to true", cause)
    ackTracker.foreach(_.reset())
  }

  def getRecords(target: util.Collection[SourceRecord]): Int = {
    Option(subscribeError.get()).foreach { e =>
      throw new ConnectException("The MQTT source could not subscribe to its topics", e)
    }
    Option(queue.poll(settings.pollingTimeout.toLong, TimeUnit.MILLISECONDS)) match {
      case Some(x) =>
        target.add(x)
        queue.drainTo(target) + 1
      case None =>
        0
    }
  }

  override def connectComplete(reconnect: Boolean, serverURI: String): Unit =
    try subscribeExecutor.execute(() => subscribe(reconnect))
    catch {
      case _: RejectedExecutionException => logger.debug("Not subscribing, the MQTT source is closing")
    }

  private def subscribe(reconnect: Boolean): Unit = {
    val topics = sourceToTopicMap.keySet.toArray
    val qos    = Array.fill(topics.length)(settings.mqttQualityOfService)
    try {
      if (reconnect)
        logger.warn(s"Reconnected. Resubscribing to topics ${topics.mkString(",")}...")
      // Paho overwrites qos with the QoS granted for each topic, 0x80 meaning the broker refused it.
      client.subscribe(topics, qos)
      topics.zip(qos).foreach {
        case (topic, 0x80) =>
          throw new ConnectException(s"The MQTT broker rejected the subscription to topic $topic (SUBACK 0x80)")
        case (topic, 0) if settings.manualAcks =>
          throw new ConnectException(
            s"The MQTT broker granted QoS 0 for topic $topic, ${MqttConfigConstants.MANUAL_ACKS_CONFIG} needs QoS 1",
          )
        case _ =>
      }
      if (reconnect)
        logger.warn(s"Resubscribed to topics ${topics.mkString(",")} with QoS ${qos.mkString(",")}")
      else logger.info(s"Subscribed to topics ${topics.mkString(",")} with QoS ${qos.mkString(",")}")
    } catch {
      case e: Exception if !client.isConnected =>
        logger.warn("Subscription interrupted by a connection loss, it is retried on reconnect", e)
      case e: Exception =>
        logger.error(s"Failed to subscribe to topics ${topics.mkString(",")}", e)
        val _ = subscribeError.compareAndSet(null, e)
    }
  }
}

object MqttManager {
  def replaceSlashes(kcql: Kcql, topic: String): String = {
    val sanitizedTopic = topic.replaceFirst("^/", "").replaceAll("/+", "_").replaceAll("/", "_")
    kcql.getTarget match {
      case "$"                          => sanitizedTopic
      case other if other.contains("$") => other.replace("$", sanitizedTopic)
      case other                        => other
    }
  }
}
