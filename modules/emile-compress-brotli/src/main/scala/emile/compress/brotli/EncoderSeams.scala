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
package emile.compress.brotli

import scala.caps.unsafe.unsafeAssumePure
import scala.language.experimental.captureChecking

import boilerplate.Read
import boilerplate.Slice
import boilerplate.effect.Eff
import fs2.Chunk

/** [[Encoder.Session]]'s update, reached as `session.update(view)`. */
object EncoderSeams:

  extension (session: Encoder.Session)

    /** Compresses the bytes `s` views, returning whatever output the encoder emits now (it may hold
      * input for ratio). The effect reads the bytes when it runs, possibly on the offload lane, so
      * it cannot outlive a lent view.
      */
    def update(s: Slice[Read]^): Eff[Nothing, Chunk[Byte]]^{s} = session.updateView(s.unsafeAssumePure)
