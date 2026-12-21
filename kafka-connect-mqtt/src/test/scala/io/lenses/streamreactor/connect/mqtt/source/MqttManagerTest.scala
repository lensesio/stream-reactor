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
import io.lenses.streamreactor.connect.converters.source.BytesConverter
import io.lenses.streamreactor.connect.converters.source.Converter
import io.lenses.streamreactor.connect.mqtt.config.MqttSourceSettings
import org.apache.kafka.connect.errors.ConnectException
import org.apache.kafka.connect.source.SourceRecord
import org.eclipse.paho.client.mqttv3.IMqttClient
import org.eclipse.paho.client.mqttv3.MqttConnectOptions
import org.eclipse.paho.client.mqttv3.MqttException
import org.eclipse.paho.client.mqttv3.MqttMessage
import org.mockito.ArgumentMatchers.{ any => anyArg }
import org.mockito.ArgumentMatchers.anyInt
import org.mockito.Mockito
import org.mockito.MockitoSugar
import org.scalatest.concurrent.Eventually
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.Millis
import org.scalatest.time.Seconds
import org.scalatest.time.Span
import org.scalatest.wordspec.AnyWordSpec

import java.util
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit

class MqttManagerTest extends AnyWordSpec with Matchers with MockitoSugar with Eventually {

  implicit override val patienceConfig: PatienceConfig = PatienceConfig(Span(3, Seconds), Span(20, Millis))

  private val topic = "/test/topic"

  private val baseSettings = MqttSourceSettings(
    connection           = "tcp://localhost:1883",
    user                 = None,
    password             = None,
    clientId             = "test-client-id",
    sourcesToConverters  = Map(topic -> classOf[BytesConverter].getCanonicalName),
    throwOnConversion    = true,
    kcql                 = Array(s"INSERT INTO kafka_topic SELECT * FROM $topic"),
    mqttQualityOfService = 1,
    connectionTimeout    = 1000,
    pollingTimeout       = 50,
    cleanSession         = false,
    keepAliveInterval    = 1000,
    sslCACertFile        = None,
    sslCertFile          = None,
    sslCertKeyFile       = None,
  )

  private def newManager(
    client:    IMqttClient,
    settings:  MqttSourceSettings = baseSettings,
    converter: Converter          = new BytesConverter,
  ): MqttManager =
    new MqttManager(_ => new MqttConnectOptions(), Map(topic -> converter), settings, (_, _) => client)

  private def connectedClient(): IMqttClient = {
    val client = mock[IMqttClient]
    when(client.isConnected).thenReturn(true)
    client
  }

  private def message(payload: String, id: Int, qos: Int = 1, duplicate: Boolean = false): MqttMessage = {
    // setDuplicate is protected: outside tests only Paho calls it, on reception.
    val message = new MqttMessage(payload.getBytes) { setDuplicate(duplicate) }
    message.setId(id)
    message.setQos(qos)
    message
  }

  private def poll(manager: MqttManager): util.LinkedList[SourceRecord] = {
    val records = new util.LinkedList[SourceRecord]()
    manager.getRecords(records)
    records
  }

  private def anyTopics: Array[String] = anyArg(classOf[Array[String]])
  private def anyQos:    Array[Int]    = anyArg(classOf[Array[Int]])

  "The MqttManager" when {
    "calling remplaceSlashes" should {
      "replace all slashes from dynamic MQTT topic name when converting it to a Kafka topic target " in {
        val sources = Array(
          "/I/Love/Kafka",
          "/I/Love/Kafka/Very/Very/Much",
          "Foo/Bar/Baz",
          "/my/topic",
        )

        val kcqlStatements = sources.map {
          t => s"INSERT INTO `$$` SELECT * FROM $t"
        }

        val kcqls = Kcql.parseMultiple(kcqlStatements.mkString("; "))

        val expectedTargets = Array(
          "I_Love_Kafka",
          "I_Love_Kafka_Very_Very_Much",
          "Foo_Bar_Baz",
          "my_topic",
        )

        val cases = kcqls.toArray.lazyZip(sources).lazyZip(expectedTargets)

        cases.map {
          case (kcql: Kcql, source: String, expected: String) =>
            MqttManager.replaceSlashes(kcql, source) should equal(expected)
        }
      }
      "replace $ placeholder in a prefixed target with the sanitized MQTT topic" in {
        val sources = Array(
          "topic/my-device",
          "topic/living_room/sensor",
        )

        val kcqls = Kcql.parseMultiple(
          "INSERT INTO `prefix_$` SELECT * FROM topic/my-device; INSERT INTO `prefix_$` SELECT * FROM topic/living_room/sensor;",
        )

        val expectedTargets = Array(
          "prefix_topic_my-device",
          "prefix_topic_living_room_sensor",
        )

        val cases = kcqls.toArray.lazyZip(sources).lazyZip(expectedTargets)

        cases.map {
          case (kcql: Kcql, source: String, expected: String) =>
            MqttManager.replaceSlashes(kcql, source) should equal(expected)
        }
      }
      "do nothing in other cases and return the actual targeted topic" in {

        val sources = Array("xyz", "zyx")
        val expectedTargets = Array(
          "abc",
          "def",
        )

        val kcqls = Kcql.parseMultiple("INSERT INTO abc SELECT * FROM xyz; INSERT INTO def SELECT * FROM zyx;");

        val cases = kcqls.toArray.lazyZip(sources).lazyZip(expectedTargets)

        cases.map {
          case (kcql: Kcql, source: String, expected: String) =>
            MqttManager.replaceSlashes(kcql, source) should equal(expected)
        }
      }
    }

    "closing" should {
      "disconnect then close the client" in {
        val client = mock[IMqttClient]

        newManager(client).close()

        val order = inOrder(client)
        order.verify(client).disconnect(5000)
        order.verify(client).close()
        verify(client, never).disconnectForcibly(0, 1000)
      }

      "force the disconnect and still close the client when disconnect() throws" in {
        val client = mock[IMqttClient]
        doThrow(new MqttException(MqttException.REASON_CODE_CLIENT_ALREADY_DISCONNECTED.toInt))
          .when(client).disconnect(5000)

        newManager(client).close()

        val order = inOrder(client)
        order.verify(client).disconnectForcibly(0, 1000)
        order.verify(client).close()
      }
    }

    "subscribing" should {
      "not block connectComplete() while the subscription is pending" in {
        val client   = mock[IMqttClient]
        val started  = new CountDownLatch(1)
        val release  = new CountDownLatch(1)
        val finished = new CountDownLatch(1)
        doAnswer { (_: Array[String], _: Array[Int]) =>
          started.countDown()
          release.await(5, TimeUnit.SECONDS)
          finished.countDown()
        }.when(client).subscribe(anyTopics, anyQos)

        val manager = newManager(client)
        try {
          manager.connectComplete(reconnect = false, "tcp://localhost:1883")

          started.await(3, TimeUnit.SECONDS) shouldBe true
          finished.getCount shouldBe 1L
        } finally {
          release.countDown()
          manager.close()
        }
      }

      "fail getRecords() when the broker rejects the subscription" in {
        val client = mock[IMqttClient]
        when(client.isConnected).thenReturn(true)
        doThrow(new MqttException(MqttException.REASON_CODE_SUBSCRIBE_FAILED.toInt))
          .when(client).subscribe(anyTopics, anyQos)

        val manager = newManager(client)
        manager.connectComplete(reconnect = false, "tcp://localhost:1883")

        eventually {
          a[ConnectException] should be thrownBy manager.getRecords(new util.LinkedList[SourceRecord]())
        }
      }

      "fail getRecords() when the broker rejects one topic among several" in {
        val client = mock[IMqttClient]
        when(client.isConnected).thenReturn(true)
        // Paho reports the QoS granted for each topic by overwriting the requested ones.
        doAnswer((_: Array[String], qos: Array[Int]) => qos(1) = 0x80).when(client).subscribe(anyTopics, anyQos)

        val manager = newManager(
          client,
          baseSettings.copy(kcql =
            Array("INSERT INTO a SELECT * FROM /topic/a", "INSERT INTO b SELECT * FROM /topic/b")),
        )
        manager.connectComplete(reconnect = false, "tcp://localhost:1883")

        eventually {
          val error = the[ConnectException] thrownBy manager.getRecords(new util.LinkedList[SourceRecord]())
          error.getCause.getMessage should include("/topic/b")
        }
      }

      "subscribe again on reconnect when the connection drops during the subscription" in {
        val client = mock[IMqttClient]
        when(client.isConnected).thenReturn(false)
        doThrow(new MqttException(MqttException.REASON_CODE_CONNECTION_LOST.toInt))
          .doNothing()
          .when(client).subscribe(anyTopics, anyQos)

        val manager = newManager(client)
        manager.connectComplete(reconnect = false, "tcp://localhost:1883")
        manager.connectComplete(reconnect = true, "tcp://localhost:1883")

        Mockito.verify(client, Mockito.timeout(3000).times(2)).subscribe(anyTopics, anyQos)
        manager.getRecords(new util.LinkedList[SourceRecord]()) shouldBe 0
      }

      "ignore connectComplete() once closed" in {
        val client  = mock[IMqttClient]
        val manager = newManager(client)
        manager.close()

        manager.connectComplete(reconnect = true, "tcp://localhost:1883")

        verify(client, never).subscribe(anyTopics, anyQos)
      }
    }

    "acknowledging manually" should {
      val manualAcks = baseSettings.copy(manualAcks = true, processDuplicates = true)
      val failingConverter = new Converter {
        override def convert(
          kafkaTopic:   String,
          sourceTopic:  String,
          messageId:    String,
          bytes:        Array[Byte],
          keys:         Seq[String],
          keyDelimiter: String,
          properties:   Map[String, String],
        ): SourceRecord = throw new RuntimeException("bad payload")
      }

      "leave acknowledgements to Paho unless enabled" in {
        val client  = connectedClient()
        val manager = newManager(client)

        manager.messageArrived(topic, message("a", id = 1))
        manager.acknowledge(poll(manager).getFirst)

        verify(client, never).setManualAcks(true)
        verify(client, never).messageArrivedComplete(anyInt, anyInt)
      }

      "acknowledge a message only once its record is committed" in {
        val client  = connectedClient()
        val manager = newManager(client, manualAcks)
        val order   = inOrder(client)
        order.verify(client).setManualAcks(true)
        order.verify(client).connect(anyArg(classOf[MqttConnectOptions]))

        manager.messageArrived(topic, message("a", id = 42))
        val records = poll(manager)
        verify(client, never).messageArrivedComplete(anyInt, anyInt)

        manager.acknowledge(records.getFirst)
        verify(client).messageArrivedComplete(42, 1)
      }

      "not acknowledge a QoS 0 message" in {
        val client  = connectedClient()
        val manager = newManager(client, manualAcks)

        manager.messageArrived(topic, message("a", id = 0, qos = 0))
        manager.acknowledge(poll(manager).getFirst)

        verify(client, never).messageArrivedComplete(anyInt, anyInt)
      }

      "drop the retransmission of a message awaiting its commit" in {
        val manager = newManager(connectedClient(), manualAcks)

        manager.messageArrived(topic, message("a", id = 7))
        manager.messageArrived(topic, message("a", id = 7, duplicate = true))

        poll(manager) should have size 1
      }

      "acknowledge a skipped duplicate after the messages received before it" in {
        val client  = connectedClient()
        val manager = newManager(client, manualAcks.copy(processDuplicates = false))

        manager.messageArrived(topic, message("a", id = 1))
        manager.messageArrived(topic, message("b", id = 2, duplicate = true))
        val records = poll(manager)
        records should have size 1
        verify(client, never).messageArrivedComplete(anyInt, anyInt)

        manager.acknowledge(records.getFirst)
        val order = inOrder(client)
        order.verify(client).messageArrivedComplete(1, 1)
        order.verify(client).messageArrivedComplete(2, 1)
      }

      "acknowledge a message whose conversion error is swallowed" in {
        val client  = connectedClient()
        val manager = newManager(client, manualAcks.copy(throwOnConversion = false), failingConverter)

        manager.messageArrived(topic, message("bad", id = 5))

        verify(client).messageArrivedComplete(5, 1)
      }

      "not acknowledge a message whose conversion error is thrown" in {
        val client  = connectedClient()
        val manager = newManager(client, manualAcks, failingConverter)

        a[RuntimeException] should be thrownBy manager.messageArrived(topic, message("bad", id = 5))

        verify(client, never).messageArrivedComplete(anyInt, anyInt)
      }

      "not acknowledge a record received before a connection loss" in {
        val client  = connectedClient()
        val manager = newManager(client, manualAcks)

        manager.messageArrived(topic, message("a", id = 7))
        val records = poll(manager)
        manager.connectionLost(new MqttException(MqttException.REASON_CODE_CONNECTION_LOST.toInt))
        manager.acknowledge(records.getFirst)

        verify(client, never).messageArrivedComplete(anyInt, anyInt)
      }

      "fail getRecords() when the broker grants QoS 0" in {
        val client = connectedClient()
        doAnswer((_: Array[String], qos: Array[Int]) => qos(0) = 0).when(client).subscribe(anyTopics, anyQos)

        val manager = newManager(client, manualAcks)
        manager.connectComplete(reconnect = false, "tcp://localhost:1883")

        eventually {
          a[ConnectException] should be thrownBy manager.getRecords(new util.LinkedList[SourceRecord]())
        }
      }
    }
  }
}
