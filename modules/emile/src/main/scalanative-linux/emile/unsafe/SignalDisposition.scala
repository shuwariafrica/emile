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

import scala.scalanative.posix.signal.sigaction
import scala.scalanative.runtime.Intrinsics
import scala.scalanative.runtime.fromRawPtr
import scala.scalanative.unsafe.Ptr

// Save and restore of a signal's prior disposition around a `uv_signal_t` installation. `uv_signal_stop`
// restores `SIG_DFL` rather than what was there before, so the supervisor captures the disposition itself.
@scala.annotation.internal.sharable
private[emile] object SignalDisposition:

  // scala-native models POSIX sigset_t as a single pointer, so its sigaction struct is far smaller
  // than the real Linux one (a 1024-bit sigset_t mask alone is 128 bytes); sizing the saved buffer
  // by it would let a sigaction() call write out of bounds. The slot is sized to exceed the real
  // struct and held opaque - captured and restored whole.
  val slotBytes: Int = 256

  // sigaction FFI: the null act/oact argument and the reinterpretation of an opaque byte slot.
  // scalafix:off DisableSyntax

  // Copies `signum`'s current disposition into `slot`, leaving the disposition unchanged. A failure needs no
  // report: it can only mean an invalid signum, which `uv_signal_start` rejects next.
  def capture(signum: Int, slot: Ptr[Byte]): Unit =
    sigaction(signum, noAction, slot.asInstanceOf[Ptr[sigaction]]): Unit

  // Reinstates the disposition `capture` saved in `slot`.
  def restore(signum: Int, slot: Ptr[Byte]): Unit =
    sigaction(signum, slot.asInstanceOf[Ptr[sigaction]], noAction): Unit

  private val noAction: Ptr[sigaction] = fromRawPtr(Intrinsics.castLongToRawPtr(0L))

  // scalafix:on DisableSyntax

end SignalDisposition
