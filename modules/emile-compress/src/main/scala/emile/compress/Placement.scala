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
package emile.compress

import boilerplate.effect.Eff
import cats.effect.IO

import emile.offload

// Where a codec call runs: on the calling loop worker, or on emile's offload lane.
private[compress] enum Where derives CanEqual:
  case Loop, Lane

// How an encoder takes its input: working through what each call brings, or holding it until it has
// a block, then compressing the block in the call that completes it.
private[compress] enum Family derives CanEqual:
  case Incremental
  // `sinceFlush`: a flush or a finish works on every byte taken since the last flush (brotli, which
  // keeps its compressed output until a flush), not only on the bytes of the current block (zstd).
  case Buffered(block: Long, sinceFlush: Boolean)

private[compress] object Family:
  // brotli: qualities 0 and 1 compress what each call brings (`encode.c:1404`, `:1452-1458`); from 2 a
  // block of 2^lgblock bytes, lgblock 14 below quality 4, 16 to quality 8, and from 9 min(18, lgwin)
  // where the window is over 16, else 16 (`quality.h:75-92`, emile setting no lgblock). From quality 4
  // brotli keeps its output until a flush, which then works on everything since the last flush;
  // qualities 2 and 3 emit as their blocks complete.
  def brotli(quality: Int, lgWin: Int): Family =
    if quality <= 1 then Incremental
    else if quality < 4 then Buffered(1L << 14, sinceFlush = false)
    else if quality < 9 || lgWin <= 16 then Buffered(1L << 16, sinceFlush = true)
    else Buffered(1L << math.min(18, lgWin), sinceFlush = true)

  // zstd: a block of min(128 KiB, window) (`zstd.h:147-148`, `zstd_compress.c:1816`, `:6217-6219`);
  // every level's default window is at least 2^19.
  def zstd(@scala.annotation.unused level: Int): Family = Buffered(1L << 17, sinceFlush = false)

  // deflate works through its input as it arrives.
  val deflate: Family = Incremental
end Family

// Measured cost by bytes: points at the 90th percentile, non-decreasing; linear between points, the
// last segment's slope beyond the last, the first point's cost below the first.
final private[compress] case class Curve(points: Vector[(Long, Double)]):
  def at(n: Long): Double =
    if points.isEmpty then 0.0
    else if n <= points.head._1 then points.head._2
    else
      points
        .sliding(2)
        .collectFirst {
          case Vector((n0, c0), (n1, c1)) if n <= n1 => c0 + (c1 - c0) * (n - n0) / (n1 - n0).toDouble
        }
        .getOrElse {
          val (nl, cl) = points.last
          val slope =
            if points.size < 2 then cl / math.max(nl, 1L).toDouble
            else
              val (np, cp) = points(points.size - 2)
              math.max(0.0, (cl - cp) / (nl - np).toDouble)
          cl + slope * (n - nl)
        }
end Curve

// A compressing session's placement rule. A call runs on its loop worker only when its expected time
// is within the loop budget. Expected time is the setting's measured cost (`Table`, fitted from
// established sessions by `fit.py`) for the work the call may do: an incremental encoder's call costs
// its work curve at the call's input; a buffering encoder's call that may complete a block (a flush, a
// finish, or an update that brings the bytes held to a block) costs its work curve at the bytes held
// plus its input, and any other call its copy curve at its input; a brotli flush or finish costs its
// work curve at every byte taken since the last flush, since brotli keeps its compressed output until
// then (a measured 0.5 ms for a flush after 512 KiB of whole blocks). The bytes held
// are counted from the block size, `(held + input) mod block`, and are 0 after a flush or a finish;
// output marks no block. The session's factor is the median of its last eight calls' ratios of time to
// prediction, never below 1, so the table is a floor and one call the host preempted moves nothing. A
// session's first call runs on the lane: it builds the encoder's state.
// The session's running state, touched only by the fibre that drives the session.
// scalafix:off DisableSyntax.var
final private[compress] class Placement private (family: Family, work: Curve, copy: Curve):
  private var held: Long = 0L
  private var sinceFlush: Long = 0L
  private var started: Boolean = false
  private val ratios = Array.fill(8)(1.0)
  private var next: Int = 0

  private def factor: Double = math.max(1.0, ratios.sorted.apply(ratios.length / 2))

  // What the table expects a call adding `input` bytes to cost; `ends` for a flush or a finish.
  def predicted(input: Long, ends: Boolean): Double = family match
    case Family.Incremental => work.at(input)
    case Family.Buffered(block, whole) =>
      val pending = if ends && whole then sinceFlush + input else held + input
      if ends && pending == 0 then copy.at(0) // nothing to work on
      else if ends || held + input >= block then work.at(pending)
      else copy.at(input)

  def where(input: Long, ends: Boolean): Where =
    if !started || factor * predicted(input, ends) > Placement.BudgetNanos then Where.Lane else Where.Loop

  // A completed call: its input, whether it was a flush or a finish, and its time.
  def observed(input: Long, ends: Boolean, nanos: Long): Unit =
    val p = predicted(input, ends)
    if started && p > 0 then
      ratios(next) = nanos / p
      next = (next + 1) % ratios.length
    started = true
    held = family match
      case Family.Buffered(block, _) if !ends => (held + input) % block
      case _ => 0L
    sinceFlush = if ends then 0L else sinceFlush + input

  def heldBytes: Long = held
  def bytesSinceFlush: Long = sinceFlush
end Placement
// scalafix:on DisableSyntax.var

private[compress] object Placement:
  // The longest a codec call may hold a loop worker: about two offload round trips.
  val BudgetNanos: Double = 100_000.0
  // One offload round trip, as measured.
  val RoundTripNanos: Double = 53_500.0

  def deflate(level: Int): Placement = of("deflate", level, Family.deflate)

  def zstd(level: Int): Placement = of("zstd", level, Family.zstd(level))

  def brotli(quality: Int, lgWin: Int): Placement = of("brotli", quality, Family.brotli(quality, lgWin))

  private def of(codec: String, level: Int, family: Family): Placement =
    val (w, c) = Table.curves((codec, level))
    new Placement(family, Curve(w), Curve(c))

  // A compressing call adding `input` bytes (`ends` for a flush or a finish): run where the rule
  // puts it, its time recorded for the session's factor.
  def run[A](placement: Placement, input: Long, ends: Boolean)(call: => A): Eff[Nothing, A] =
    Eff.defer {
      val timed: Eff[Nothing, A] = IO {
        val started = System.nanoTime()
        val result = call
        placement.observed(input, ends, System.nanoTime() - started)
        result
      }
      if placement.where(input, ends) == Where.Lane then timed.offload else timed
    }
end Placement

// A decompressing call runs on the lane, every call. Its cost per input byte is what a peer chose:
// 64 KiB of empty deflate blocks held one inflate step 548 to 737 microseconds, producing nothing, where 64 KiB of
// text took 27 to 60 microseconds; a decoder's worst cost per input byte over
// every crafted form (block headers that rebuild Huffman, FSE or prefix tables) is measured for none of
// the three decoders, so no rule that keeps a call on the loop bounds its time.
private[compress] object Decoding:
  def where: Where = Where.Lane

  // A decompressing call, on the lane.
  def run[E <: Throwable, A](call: => Eff[E, A]): Eff[E, A] = Eff.defer(call).offload
