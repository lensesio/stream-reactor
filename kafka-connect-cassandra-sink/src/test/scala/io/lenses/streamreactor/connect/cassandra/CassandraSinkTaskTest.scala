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
package io.lenses.streamreactor.connect.cassandra

import io.lenses.streamreactor.connect.cassandra.CassandraSinkTask.aggregateErrors
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class CassandraSinkTaskTest extends AnyFunSuite with Matchers {

  private def failure(offset: Long, cause: Throwable) =
    new CassandraProcessorException(s"Failed to process record topic:t partition:0 offset:$offset ", cause)

  test("carries the first cause so the task status says what actually failed") {
    val cause = new ClassCastException("class java.util.Date cannot be cast to class java.lang.Number")

    val aggregated = aggregateErrors(List(failure(1, cause)))

    aggregated.getMessage should include("offset:1")
    aggregated.getCause shouldBe cause
  }

  test("suppresses the remaining causes rather than dropping them") {
    val first  = new ClassCastException("first")
    val second = new IllegalArgumentException("second")
    val third  = new IllegalStateException("third")

    val aggregated = aggregateErrors(List(failure(1, first), failure(2, second), failure(3, third)))

    aggregated.getCause shouldBe first
    aggregated.getSuppressed.toList should contain theSameElementsInOrderAs List(second, third)
  }

  test("reports every failed record in the message") {
    val aggregated = aggregateErrors(List(failure(1, new RuntimeException), failure(2, new RuntimeException)))

    aggregated.getMessage.linesIterator.toList should have size 2
    aggregated.getMessage should startWith("Errors occurred during processing: ")
  }

  test("tolerates a failure that carries no cause") {
    val aggregated = aggregateErrors(List(new CassandraProcessorException("no cause here", null)))

    aggregated.getCause shouldBe null
    aggregated.getMessage should include("no cause here")
  }
}
