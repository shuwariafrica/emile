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

import scala.scalanative.libc.stdlib
import scala.scalanative.libc.string
import scala.scalanative.runtime.fromRawPtr
import scala.scalanative.unsafe.*
import scala.scalanative.unsigned.*

import boilerplate.Read
import boilerplate.Slice
import fs2.Chunk

import emile.compress.Budget
import emile.compress.CompressError

// How a DEFLATE session's data ends: gzip's series of members (RFC 1952); a zlib stream or a whole raw
// stream, after which nothing may follow; the raw session RFC 7692 drives, whose data goes on after a
// final block over the same window.
private[zlib] enum Ending derives CanEqual:
  case Members, One, Continues

// Where a session stands in its data: whether its next byte begins a member or stream, how many have
// ended, and whether one that admits nothing after it has.
final private[zlib] case class InflatePlace(atBoundary: Boolean, completed: Int, ended: Boolean)

private[zlib] object InflatePlace:
  val start: InflatePlace = InflatePlace(atBoundary = true, completed = 0, ended = false)

// One decode call's yield: the output produced, the running output total (for the budget), and the
// session's place after it.
final private[zlib] case class InflateStep(output: Chunk[Byte], total: Long, place: InflatePlace)

// All zlib-ng FFI: stream allocation, the two drain loops, and the buffer conversions. Each session
// owns one zng_stream and one reusable output scratch; the drains fill the scratch and copy each
// yield into a right-sized array, so no borrowed pointer escapes.
private[zlib] object Native:

  def create(): Ptr[ZngStream] =
    val bytes = allocated(stdlib.malloc(sizeof[ZngStream]), "zlib-ng stream")
    val _ = string.memset(bytes, 0, sizeof[ZngStream])
    bytes.asInstanceOf[Ptr[ZngStream]] // scalafix:ok DisableSyntax.asInstanceOf

  def scratch(): Ptr[Byte] = allocated(stdlib.malloc(ZConst.ScratchSize.toCSize), "zlib-ng scratch buffer")

  // A raw session's kept window: DEFLATE's largest, 32 KiB.
  def window(): Ptr[Byte] = allocated(stdlib.malloc(32768.toCSize), "zlib-ng window")

  // No window, for a session whose data ends with its stream.
  val none: Ptr[Byte] = fromRawPtr(scala.scalanative.runtime.Intrinsics.castLongToRawPtr(0L))

  private def allocated(pointer: Ptr[Byte], what: String): Ptr[Byte] =
    if pointer == null then throw new OutOfMemoryError(s"emile: $what allocation failed") // scalafix:ok DisableSyntax
    pointer

  def freeStream(stream: Ptr[ZngStream]): Unit = stdlib.free(stream.asInstanceOf[Ptr[Byte]]) // scalafix:ok DisableSyntax.asInstanceOf

  def free(pointer: Ptr[Byte]): Unit = stdlib.free(pointer)

  // Compress `input` under `flush` (Z_NO_FLUSH per chunk, Z_SYNC_FLUSH to emit a block boundary,
  // Z_FINISH to close the stream), draining until the codec stops filling the scratch.
  def deflate(stream: Ptr[ZngStream], scratchPtr: Ptr[Byte], input: Slice[Read], flush: Int): Chunk[Byte] =
    stream._1 = input.unsafePtr
    stream._2 = input.length.toUInt
    deflateLoop(stream, scratchPtr, flush, Chunk.empty[Byte])

  @annotation.tailrec
  private def deflateLoop(stream: Ptr[ZngStream], scratchPtr: Ptr[Byte], flush: Int, acc: Chunk[Byte]): Chunk[Byte] =
    stream._4 = scratchPtr
    stream._5 = ZConst.ScratchSize.toUInt
    val _ = zlibng.zng_deflate(stream, flush)
    val produced = ZConst.ScratchSize - stream._5.toInt
    val next = if produced > 0 then acc ++ copyOut(scratchPtr, produced) else acc
    // avail_out == 0 means the scratch filled and the codec has more to emit for this input+flush.
    if stream._5.toInt == 0 then deflateLoop(stream, scratchPtr, flush, next) else next

  // Decompress `input` from `place`, enforcing `budget` on the cumulative output (`total0` carried from
  // prior calls). At a stream's end the call goes on as `ending` says: the next gzip member, past zero
  // padding; nothing after a stream that admits nothing; the next blocks over the kept window
  // (`dictionary`, 32 KiB) for a raw session. Left on a corrupt stream, data after one that admits none,
  // or a budget breach.
  def inflate(
    stream: Ptr[ZngStream],
    scratchPtr: Ptr[Byte],
    dictionary: Ptr[Byte],
    ending: Ending,
    input: Slice[Read],
    budget: Budget,
    total0: Long,
    place: InflatePlace
  ): Either[CompressError, InflateStep] =
    stream._1 = input.unsafePtr
    stream._2 = input.length.toUInt
    inflateLoop(stream, scratchPtr, dictionary, ending, budget, total0, place, Chunk.empty[Byte])

  @annotation.tailrec
  private def inflateLoop(
    stream: Ptr[ZngStream],
    scratchPtr: Ptr[Byte],
    dictionary: Ptr[Byte],
    ending: Ending,
    budget: Budget,
    total: Long,
    place: InflatePlace,
    acc: Chunk[Byte]
  ): Either[CompressError, InflateStep] =
    val betweenMembers = ending == Ending.Members && place.atBoundary && place.completed > 0
    // A zero byte begins no member (one begins 1f 8b): padding, skipped, and a member may follow it.
    if betweenMembers then skipZeros(stream)
    if stream._2.toInt == 0 then Right(InflateStep(acc, total, place))
    else if place.ended then Left(CompressError.Malformed("data after the end of the stream"))
    // zlib-ng would wait for a second byte before refusing a first that begins no member, and a lone
    // such byte at the end would read as Truncated.
    else if betweenMembers && !stream._1 != 0x1f.toByte then Left(CompressError.Malformed("incorrect header check"))
    else
      val before = stream._2.toInt
      stream._4 = scratchPtr
      stream._5 = ZConst.ScratchSize.toUInt
      val code = zlibng.zng_inflate(stream, ZConst.NoFlush)
      val produced = ZConst.ScratchSize - stream._5.toInt
      val next = if produced > 0 then acc ++ copyOut(scratchPtr, produced) else acc
      val total2 = total + produced
      val read = if stream._2.toInt < before then place.copy(atBoundary = false) else place
      if budget.exceededBy(total2) then Left(CompressError.BudgetExceeded(budget.limit))
      else
        code match
          case ZConst.StreamEnd =>
            val ended = InflatePlace(atBoundary = true, completed = read.completed + 1, ended = ending == Ending.One)
            ending match
              case Ending.Members => zlibng.zng_inflateReset(stream): Unit
              case Ending.One => ()
              case Ending.Continues => keepWindow(stream, dictionary)
            inflateLoop(stream, scratchPtr, dictionary, ending, budget, total2, ended, next)
          case ZConst.BufError => Right(InflateStep(next, total2, read))
          // Room left in the scratch and no input left: the call has taken all it was given.
          case ZConst.Ok if stream._5.toInt != 0 && stream._2.toInt == 0 => Right(InflateStep(next, total2, read))
          case ZConst.Ok => inflateLoop(stream, scratchPtr, dictionary, ending, budget, total2, read, next)
          case _ => Left(CompressError.Malformed(message(stream, code)))
    end if
  end inflateLoop

  @annotation.tailrec
  private def skipZeros(stream: Ptr[ZngStream]): Unit =
    if stream._2.toInt > 0 && !stream._1 == 0.toByte then
      stream._1 = stream._1 + 1
      stream._2 = (stream._2.toInt - 1).toUInt
      skipZeros(stream)

  // The next blocks decode over the same window: kept across the reset a new stream needs.
  private def keepWindow(stream: Ptr[ZngStream], dictionary: Ptr[Byte]): Unit =
    val length = stackalloc[CUnsignedInt]()
    val _ = zlibng.zng_inflateGetDictionary(stream, dictionary, length)
    val _ = zlibng.zng_inflateReset(stream)
    val _ = zlibng.zng_inflateSetDictionary(stream, dictionary, !length)

  private def copyOut(scratchPtr: Ptr[Byte], length: Int): Chunk[Byte] =
    val array = new Array[Byte](length)
    val _ = string.memcpy(array.atUnsafe(0), scratchPtr, length.toCSize)
    Chunk.array(array)

  private def message(stream: Ptr[ZngStream], code: Int): String =
    val text = stream._7
    if text == null then s"zlib-ng error code $code" // scalafix:ok DisableSyntax.null
    else fromCString(text)
end Native
