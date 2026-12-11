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

/** The operations of [[Tty]] that lend the terminal's input or take bytes to write, reached as
  * `tty.read(f)`, `tty.consume(f)` and `tty.write(view)`, with the lending rules of
  * [[SocketSeams]].
  */
object TtySeams:

  extension (tty: Tty)

    /** Reads one chunk and lends `f` a read view of it while the effect `f` returns runs; a later
      * read overwrites its bytes. `None` at end of input.
      */
    def read[E <: Throwable, A](f: (s: Slice[Read]^) => Eff[E, A]^{s}): Eff[EmileError.IO | E, Option[A]] =
      StreamCore.readPtrOnce(Tty.state(tty), v => f(v))

    /** Reads until end of input, lending `onChunk` a read view of each chunk for the length of the
      * call, on the terminal's loop thread. `onChunk` must not block, nor wait on work its own loop
      * must do; a `Left` stops the read.
      */
    def consume[E <: Throwable](onChunk: Slice[Read]^ => Either[E, Unit]): Eff[EmileError.IO | E, Unit] =
      StreamCore.consumeAll(Tty.state(tty), onChunk)

    /** Writes the bytes `s` views, with no copy; the effect reads them until it completes. */
    def write(s: Slice[Read]^): Eff[EmileError.IO, Unit]^{s} =
      StreamCore.writeSlice(Tty.state(tty), s)

  end extension

end TtySeams
