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

import org.apache.kafka.connect.source.SourceRecord

import java.util

/**
 * Holds back the PUBACK of QoS 1 messages until Kafka Connect has committed their record.
 *
 * PUBACKs are sent in the order the messages were received, as MQTT 3.1.1 requires (MQTT-4.6.0-2),
 * whatever the order the records are committed in.
 */
private[source] final class ManualAckTracker(sendPubAck: Int => Unit) {
  import ManualAckTracker._

  private val pending  = new util.ArrayDeque[Delivery]()
  private val inFlight = new util.BitSet()
  private val acked    = new util.BitSet()

  /**
   * False for a retransmission (DUP=1) of a message this connection still holds or has already
   * acknowledged. It must be neither processed nor acknowledged again: by the time a second PUBACK
   * reaches the broker, the packet id may belong to another message.
   */
  def admit(packetId: Int, duplicate: Boolean): Boolean = synchronized {
    if (!duplicate) acked.clear(packetId)
    !duplicate || !(inFlight.get(packetId) || acked.get(packetId))
  }

  /** Returns the record to hand to Kafka Connect, the only one acknowledge() recognises. */
  def track(packetId: Int, record: SourceRecord): SourceRecord = synchronized {
    new TrackedSourceRecord(record, add(packetId, committed = false))
  }

  /** For a message that yields no record: acknowledged once the messages received before it are. */
  def skip(packetId: Int): Unit = synchronized {
    add(packetId, committed = true)
    drain()
  }

  def acknowledge(record: SourceRecord): Unit = record match {
    case tracked: TrackedSourceRecord =>
      synchronized {
        tracked.delivery.committed = true
        drain()
      }
    case _ =>
  }

  /** After a connection loss the broker redelivers what is unacknowledged and packet ids start over. */
  def reset(): Unit = synchronized {
    pending.clear()
    inFlight.clear()
    acked.clear()
  }

  private def add(packetId: Int, committed: Boolean): Delivery = {
    val delivery = new Delivery(packetId, committed)
    pending.addLast(delivery)
    inFlight.set(packetId)
    delivery
  }

  private def drain(): Unit =
    while (!pending.isEmpty && pending.peekFirst().committed) {
      val packetId = pending.pollFirst().packetId
      inFlight.clear(packetId)
      acked.set(packetId)
      sendPubAck(packetId)
    }
}

private[source] object ManualAckTracker {

  private final class Delivery(val packetId: Int, var committed: Boolean)

  /**
   * Compared by identity: the exactly-once source worker keys a map by record, so two equal records
   * would be committed as one and the other message never acknowledged.
   */
  private final class TrackedSourceRecord(record: SourceRecord, val delivery: Delivery)
      extends SourceRecord(
        record.sourcePartition(),
        record.sourceOffset(),
        record.topic(),
        record.kafkaPartition(),
        record.keySchema(),
        record.key(),
        record.valueSchema(),
        record.value(),
        record.timestamp(),
        record.headers(),
      ) {
    override def equals(other: Any): Boolean = other match {
      case ref: AnyRef => this eq ref
      case _ => false
    }
    override def hashCode(): Int = System.identityHashCode(this)
  }
}
