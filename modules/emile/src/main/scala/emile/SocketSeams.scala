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

/** The operations of [[Socket]] that lend its received bytes or take bytes to write, reached as
  * `socket.read(f)`, `socket.consume(f)`, `socket.write(view)` and `socket.tryWrite(view)`. Under
  * `scala.language.experimental.captureChecking` the compiler refuses a lent view kept past its
  * lend; without it nothing is checked, and a kept view reads the socket's own buffer or its wipe.
  */
object SocketSeams:

  extension [K <: SocketKind](socket: Socket[K])

    /** Reads one chunk and lends `f` a read view of it, sparing the copy the `Chunk`-returning read
      * makes. The view is lent while the effect `f` returns runs; a later read overwrites its
      * bytes, so copy out with `toArray` to keep them. `None` once the peer half-closes.
      */
    def read[E <: Throwable, A](f: (s: Slice[Read]^) => Eff[E, A]^{s}): Eff[EmileError.IO | E, Option[A]] =
      StreamCore.readPtrOnce(Socket.state(socket), v => f(v))

    /** Reads until end of input, lending `onChunk` a read view of each chunk for the length of the
      * call, on the socket's loop thread. `onChunk` must not block - it holds up that loop's I/O -
      * nor wait on work its own loop must do, which can never run; a `Left` stops the read.
      */
    def consume[E <: Throwable](onChunk: Slice[Read]^ => Either[E, Unit]): Eff[EmileError.IO | E, Unit] =
      StreamCore.consumeAll(Socket.state(socket), onChunk)

    /** Writes the bytes `s` views, with no copy. The effect reads them when it runs and until it
      * completes, so it cannot outlive a lent view, and the bytes must not change meanwhile; a lent
      * view from `read` can be forwarded.
      */
    def write(s: Slice[Read]^): Eff[EmileError.IO, Unit]^{s} =
      StreamCore.writeSlice(Socket.state(socket), s)

    /** Writes `slices` as one ordered write gathering every region, so a batch cannot interleave
      * with a concurrent writer. The views are owned, not lent: a lent view goes through the single
      * `write`. Empty views are skipped.
      */
    def write(slices: Seq[Slice[Read]]): Eff[EmileError.IO, Unit] =
      StreamCore.writeSlices(Socket.state(socket), slices)

    /** Writes what the socket takes now, on its loop thread, with no queueing: the bytes accepted,
      * which may be fewer than `s.length`, or zero when the send buffer is full. Write the rest
      * with `write(s.drop(n))`.
      */
    def tryWrite(s: Slice[Read]^): Eff[EmileError.IO, Int]^{s} =
      StreamCore.tryWriteSlice(Socket.state(socket), s)

  end extension

end SocketSeams
