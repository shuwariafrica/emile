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

import scala.caps.unsafe.unsafeAssumePure
import scala.language.experimental.captureChecking

import boilerplate.Read
import boilerplate.Slice
import boilerplate.effect.Eff

/** The operations of [[OpenFile]] that take bytes to write, reached as `file.write(view)` and
  * `file.write(view, offset)`.
  */
object OpenFileSeams:

  extension (file: OpenFile)

    /** Writes every byte `s` views at the current position, advancing it. The effect reads the
      * bytes when it runs and until it completes, so it cannot outlive a lent view, and the bytes
      * must not change meanwhile. A cancelled write ends only once no worker reads them, so a
      * `timeout` around it waits for a write a worker has begun. A short write is completed by
      * resubmitting the rest, so an error, never a partial write, is what fails.
      */
    def write(s: Slice[Read]^): Eff[EmileError.IO, Unit]^{s} = OpenFile.writeView(file, s.unsafeAssumePure, -1L)

    /** Writes every byte `s` views at `offset`, leaving the current position where it is. Under an
      * append mode the bytes land at the end of the file whatever `offset` says.
      */
    def write(s: Slice[Read]^, offset: Long): Eff[EmileError.IO, Unit]^{s} = OpenFile.writeView(file, s.unsafeAssumePure, offset)

end OpenFileSeams
