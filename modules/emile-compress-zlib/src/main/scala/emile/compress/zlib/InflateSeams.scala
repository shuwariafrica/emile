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
package emile.compress.zlib

import scala.caps.unsafe.unsafeAssumePure
import scala.language.experimental.captureChecking

import boilerplate.Read
import boilerplate.Slice
import boilerplate.effect.Eff
import fs2.Chunk

import emile.compress.CompressError

/** [[Inflate.Session]]'s update, reached as `session.update(view)`. */
object InflateSeams:

  extension (session: Inflate.Session)

    /** Decompresses the bytes `s` views, returning the output they yield and enforcing the
      * session's budget on the total across every call. The effect reads the bytes on the offload
      * lane, so it cannot outlive a lent view.
      */
    def update(s: Slice[Read]^): Eff[CompressError, Chunk[Byte]]^{s} = session.updateView(s.unsafeAssumePure)
