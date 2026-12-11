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

import boilerplate.NativeBuffer
import boilerplate.Read
import boilerplate.Slice

// Every region emile lends a view over, or grows, is a collector-managed NativeBuffer held by its
// owner from allocation to release: a view kept past its lend keeps the bytes reachable and reads
// the buffer's own bytes or the wipe, never memory handed to another allocation.
private[emile] object Buffers:

  // Aligned for any C scalar libuv or the kernel writes into the region.
  inline val Alignment = 16

  def allocate(size: Int): NativeBuffer = NativeBuffer.allocate(size, Alignment)

  // The address C writes into, the buffer first grown to at least `size` bytes. Called only between
  // lends, where growing is allowed; the address is good until the next grow or free.
  def address(buffer: NativeBuffer, size: Int): Ptr[Byte] =
    buffer.grow(size)
    buffer.use(_.unsafePtr)

  // A read view of the first `n` bytes C wrote, for a lend that outlasts this call (a read's effect).
  def view(buffer: NativeBuffer, n: Int): Slice[Read] = buffer.use(_.take(n))

  // Runs `f` on a read view of the first `n` bytes C wrote, for the length of the call.
  inline def lend[A](buffer: NativeBuffer, n: Int)(inline f: Slice[Read] => A): A = buffer.use(v => f(v.take(n)))

  // As `lend`, for the `n` bytes C wrote at `at`, an address inside the buffer: one datagram of a
  // batched receive.
  inline def lendAt[A](buffer: NativeBuffer, at: Ptr[Byte], n: Int)(inline f: Slice[Read] => A): A =
    buffer.use { v =>
      val from = (at.toLong - v.unsafePtr.toLong).toInt
      f(v.slice(from, from + n))
    }
end Buffers
