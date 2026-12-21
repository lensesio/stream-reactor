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
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

import java.util.Collections
import scala.collection.mutable.ArrayBuffer

class ManualAckTrackerTest extends AnyWordSpec with Matchers {

  private def record(value: String): SourceRecord =
    new SourceRecord(Collections.emptyMap[String, String](), null, "kafka_topic", null, value)

  private class Fixture {
    val acks    = ArrayBuffer.empty[Int]
    val tracker = new ManualAckTracker(acks += _)
  }

  "ManualAckTracker" should {
    "send the PUBACK only once the record is acknowledged, and only once" in new Fixture {
      val tracked = tracker.track(42, record("a"))
      acks shouldBe empty

      tracker.acknowledge(tracked)
      tracker.acknowledge(tracked)
      acks shouldBe Seq(42)
    }

    "send PUBACKs in receive order when records are acknowledged out of order" in new Fixture {
      val first  = tracker.track(10, record("a"))
      val second = tracker.track(11, record("b"))
      val third  = tracker.track(12, record("c"))

      tracker.acknowledge(third)
      tracker.acknowledge(second)
      acks shouldBe empty

      tracker.acknowledge(first)
      acks shouldBe Seq(10, 11, 12)
    }

    "acknowledge a skipped message after the messages received before it" in new Fixture {
      val first = tracker.track(10, record("a"))
      tracker.skip(11)
      acks shouldBe empty

      tracker.acknowledge(first)
      acks shouldBe Seq(10, 11)
    }

    "ignore a record it does not track" in new Fixture {
      tracker.acknowledge(record("untracked"))
      acks shouldBe empty
    }

    "not admit the retransmission of a message still awaiting its acknowledgement" in new Fixture {
      tracker.admit(7, duplicate = false) shouldBe true
      tracker.track(7, record("a"))

      tracker.admit(7, duplicate = true) shouldBe false
    }

    "not admit the retransmission of an acknowledged message, until the packet id is reused" in new Fixture {
      tracker.acknowledge(tracker.track(7, record("a")))
      tracker.admit(7, duplicate = true) shouldBe false

      tracker.admit(7, duplicate = false) shouldBe true
      val reused = tracker.track(7, record("b"))
      tracker.acknowledge(reused)
      acks shouldBe Seq(7, 7)
    }

    "forget every delivery on reset" in new Fixture {
      val beforeLoss = tracker.track(7, record("a"))
      tracker.reset()

      tracker.acknowledge(beforeLoss)
      acks shouldBe empty
      // The broker redelivers it on the new connection, flagged as a duplicate.
      tracker.admit(7, duplicate = true) shouldBe true
    }

    "track two equal records as two distinct deliveries" in new Fixture {
      val first  = tracker.track(1, record("same"))
      val second = tracker.track(2, record("same"))

      first should not equal second
      Set(first, second) should have size 2
      first.value() shouldBe "same"
    }
  }
}
