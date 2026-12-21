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

import boilerplate.Slice
import boilerplate.Write
import boilerplate.effect.Eff

/** [[Random$ Random]]'s fill of caller-owned bytes, reached as `Random.fill(view)`. */
object RandomSeams:

  /** Fills the bytes `s` views with random bytes; an empty view is a no-op. The effect writes them
    * when it runs and until it completes, so it cannot outlive a lent view; a cancelled fill ends
    * only once no worker writes them.
    */
  def fill(s: Slice[Write]^): Eff[EmileError.IO, Unit]^{s} = Random.fillView(s.unsafeAssumePure)
