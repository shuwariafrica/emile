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

/** [[ProcessInput]]'s write of a view, reached as `input.write(view)`. */
object ProcessInputSeams:

  extension (input: ProcessInput)

    /** Writes the bytes `s` views to the child, with no copy; the effect reads them until it
      * completes, so it cannot outlive a lent view.
      */
    def write(s: Slice[Read]^): Eff[EmileError.IO, Unit]^{s} = StreamCore.writeSlice(ProcessInput.state(input), s)

/** [[ProcessOutput]]'s lending reads, reached as `output.read(f)` and `output.consume(f)`, with the
  * lending rules of [[SocketSeams]].
  */
object ProcessOutputSeams:

  extension (output: ProcessOutput)

    /** Reads one chunk and lends `f` a read view of it while the effect `f` returns runs; a later
      * read overwrites its bytes. `None` at end of output.
      */
    def read[E <: Throwable, A](f: (s: Slice[Read]^) => Eff[E, A]^{s}): Eff[EmileError.IO | E, Option[A]] =
      StreamCore.readPtrOnce(ProcessOutput.state(output), v => f(v))

    /** Reads until end of output, lending `onChunk` a read view of each chunk for the length of the
      * call, on the output's loop thread. `onChunk` must not block, nor wait on work its own loop
      * must do; a `Left` stops the read.
      */
    def consume[E <: Throwable](onChunk: Slice[Read]^ => Either[E, Unit]): Eff[EmileError.IO | E, Unit] =
      StreamCore.consumeAll(ProcessOutput.state(output), onChunk)

end ProcessOutputSeams
