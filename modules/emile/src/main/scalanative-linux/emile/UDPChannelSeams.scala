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

import scala.language.experimental.captureChecking

import boilerplate.Read
import boilerplate.Slice
import boilerplate.effect.Eff

/** The operation of [[UDPChannel]] that lends received datagrams, reached as `channel.consume(f)`,
  * with the lending rules of [[SocketSeams]].
  */
object UDPChannelSeams:

  extension (channel: UDPChannel)

    /** Receives until `f` returns a `Left` or a socket error ends it, lending `f` a read view of
      * each datagram's bytes, beside its [[Envelope]], for the length of the call, on the channel's
      * loop thread. A GRO-coalesced buffer arrives as one call per segment. The view is its own
      * parameter so that capture checking can hold it to the call. `f` must not block, nor wait on
      * work its own loop must do.
      */
    def consume[E <: Throwable](f: (Slice[Read]^, Envelope) => Either[E, Unit]): Eff[EmileError.IO | E, Unit] =
      UDPChannelCore.consumeChannel(UDPChannel.state(channel), (payload, envelope) => f(payload, envelope))
