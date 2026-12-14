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
package io.lenses.streamreactor.connect.cloud.common.source.reader

import cats.effect.IO
import cats.effect.kernel.Ref

import scala.concurrent.duration.DurationInt

object AwaitDiscovery {

  /**
   * Waits until discovery has produced the state the test expects, instead of sleeping a fixed time that a slow
   * CI runner can overrun. On timeout it returns, so the test's own assertion reports the state it got.
   */
  def until(state: Ref[IO, ReaderManagerState])(done: ReaderManagerState => Boolean): IO[Unit] = {
    def poll: IO[Unit] = state.get.flatMap(s => if (done(s)) IO.unit else IO.sleep(20.millis) >> poll)
    poll.timeoutTo(30.seconds, IO.unit)
  }
}
