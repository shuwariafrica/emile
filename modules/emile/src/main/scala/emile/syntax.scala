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
import boilerplate.effect.eff

/** Shifts a CPU-heavy effect onto the runtime's bounded offload lane, freeing the loop worker to
  * keep servicing I/O while the work runs; the continuation returns to the runtime and the typed
  * error channel is preserved. Reserve it for CPU-bound steps - asymmetric crypto, key derivation,
  * large-payload codecs - as blocking syscalls belong on `IO.blocking` and DNS and file I/O already
  * run on libuv's threadpool. Raises `EmileError.Runtime.MissingLibUVPollingSystem` as a defect
  * when the runtime carries no libuv polling system.
  */
extension [E <: Throwable, A](self: Eff[E, A])
  def offload: Eff[E, A] =
    LibUVPollingSystem.currentOffload.eff.flatMap(lane => self.evalOn(lane))
