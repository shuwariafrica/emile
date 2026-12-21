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
import boilerplate.effect.EffResource
import boilerplate.effect.UEff
import boilerplate.stream.EffStream
import cats.effect.IO
import cats.effect.Ref
import cats.effect.std.Queue
import fs2.Stream

final private class AsyncSignalState(val wakeups: Queue[IO, Unit], val consuming: Ref[IO, Boolean])

/** A cross-fibre coalescing wake-up: a [[AsyncSignal$ AsyncSignal]].fire from any fibre surfaces on
  * the [[AsyncSignal$ AsyncSignal]].fires stream. A cats-effect convenience holding nothing native -
  * no libuv handle, no descriptor, nothing to release - so it is a value rather than a resource. It
  * coalesces like an edge-triggered signal: a capacity-one circular buffer keeps only the latest
  * pending wake-up, so N rapid fires surface as M (`<=` N) elements. The stream is drained by a
  * single subscriber. Scala Native 0.5.13 lets a thread it did not create run Scala through an
  * exported method or a function-pointer callback, but emile's runtime and cats-effect are not
  * shown to work from such a thread, so a host thread crosses into emile through [[CInbox]]'s C
  * post, which runs no Scala.
  */
opaque type AsyncSignal = AsyncSignalState

/** Construction, the fire / fires operations, and equality for [[AsyncSignal]]. */
object AsyncSignal:

  /** A fresh wake-up. */
  def create: UEff[AsyncSignal] =
    for
      wakeups <- Queue.circularBuffer[IO, Unit](1)
      consuming <- IO.ref(false)
    yield new AsyncSignalState(wakeups, consuming)

  given canEqual: CanEqual[AsyncSignal, AsyncSignal] = CanEqual.derived

  extension (signal: AsyncSignal)
    /** Wakes a pending [[fires]] taker, from any fibre. Coalescing: an offer to the capacity-one
      * buffer replaces an unconsumed wake-up rather than queueing, so rapid fires collapse - an
      * edge-triggered signal, not a counter. There is nothing for it to fail with.
      */
    def fire: UEff[Unit] =
      signal.wakeups.offer(())

    /** The wake-up stream. Nothing ends it but its consumer: it runs until the scope pulling it is
      * cancelled or otherwise finishes, as any stream does. Drained by one subscriber - a second
      * concurrent `fires` fails fast with [[EmileError.IO.ConflictingOperation]].
      */
    def fires: EffStream[EmileError.IO, Unit] =
      Stream
        .resource(consumer(signal).absolve)
        .flatMap(_ => Stream.repeatEval[Eff.Of[EmileError.IO], Unit](signal.wakeups.take))
  end extension

  // Claims the single-consumer slot for the fires stream's scope, failing fast if already taken.
  // Ref-based, not an owner-confined var: the rerouted signal has no loop thread to route through.
  private def consumer(signal: AsyncSignalState): EffResource[EmileError.IO, Unit] =
    EffResource.make[EmileError.IO, Unit](
      Eff.lift(signal.consuming.modify(consuming => if consuming then (true, claimed) else (true, free)))
    )(_ => signal.consuming.set(false))

  private val claimed: Either[EmileError.IO, Unit] = Left(EmileError.IO.ConflictingOperation)
  private val free: Either[EmileError.IO, Unit] = Right(())

end AsyncSignal
