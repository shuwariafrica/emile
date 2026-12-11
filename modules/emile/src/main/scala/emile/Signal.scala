/*
 * Copyright 2025, 2026 Ali Rashid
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
package emile

import boilerplate.effect.Eff
import boilerplate.stream.EffStream
import fs2.Stream

/** Subscriptions to process signals. A per-runtime supervisor installs a handler for a signal
  * number the first time it is watched and broadcasts every delivery to every subscriber, so
  * concurrent watches of the same signal never race; when the last subscriber for a signal leaves,
  * the handler is removed and the signal's prior disposition restored.
  */
@scala.annotation.internal.sharable
object Signal:

  /** A stream emitting `Unit` on each delivery of `signum` to the process.
    *
    * The error type is `Nothing`: a watch yields no recoverable typed error. A failure to install
    * the handler - no libuv runtime, or an allocation failure - is a runtime defect on the
    * cats-effect `Throwable` channel, never a value on this stream.
    */
  def watch(signum: CatchableSignal): EffStream[Nothing, Unit] =
    Stream.eval(LibUVPollingSystem.currentSupervisor).flatMap(_.subscribe(signum))

  /** A stream emitting on each of the platform's termination signals - `SIGINT` and `SIGTERM` on
    * Linux.
    */
  val termination: EffStream[Nothing, Unit] =
    Stream.emits(SignalNumber.termination).covary[Eff.Of[Nothing]].map(watch).parJoinUnbounded

end Signal
