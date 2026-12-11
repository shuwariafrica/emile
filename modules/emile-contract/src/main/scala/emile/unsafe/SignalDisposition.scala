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
package emile.unsafe

import scala.scalanative.unsafe.Ptr

// Saving and restoring one signal's disposition around emile's own handler, so a host that
// installed its own gets it back. `slotBytes` is what one saved disposition occupies on this
// platform; `capture` and `restore` are exact inverses over a slot of that size.
private[emile] object SignalDisposition:

  val slotBytes: Int = ???

  def capture(signum: Int, slot: Ptr[Byte]): Unit = ???

  def restore(signum: Int, slot: Ptr[Byte]): Unit = ???
