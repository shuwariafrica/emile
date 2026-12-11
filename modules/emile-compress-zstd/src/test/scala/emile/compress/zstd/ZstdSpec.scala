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
package emile.compress.zstd

import scala.annotation.internal.sharable

import boilerplate.Slice
import boilerplate.effect.Eff
import cats.effect.IO
import cats.effect.unsafe.IORuntime
import cats.syntax.all.*
import fs2.Chunk
import fs2.Stream

import emile.Emile
import emile.LoopConfig
import emile.compress.Budget
import emile.compress.CompressError

// Round-trips both surfaces across several levels, exercises the budget guard arms and the
// corrupt/truncated failures, and proves the windowLogMax memory cap refuses an over-large window.
final class ZstdSpec extends munit.CatsEffectSuite:

  // A codec places its heavy calls on emile's offload lane, which only emile's runtime has.
  implicit override lazy val munitIORuntime: IORuntime = ZstdSpec.runtime

  private def sample(size: Int): Array[Byte] =
    Array.tabulate(size)(i => (32 + (i * 31 + (i / 7)) % 90).toByte)

  private def randomBytes(size: Int): Array[Byte] =
    Array.tabulate(size)(i => ((i.toLong * 2862933555777941757L + 3037000493L) >>> 40).toByte)

  private def compressed(params: ZstdParams, input: Array[Byte]): IO[Vector[Byte]] =
    Stream.emits(input.toIndexedSeq).through(Encoder.compress(params)).compile.toVector.absolve

  private def decompressed(params: ZstdDecodeParams, input: Vector[Byte]): IO[Vector[Byte]] =
    Stream.emits(input).through(Decoder.decompress(params)).compile.toVector.absolve

  // Level 1 is a setting the placement rule keeps cheap calls of on the loop, 19 one it sends
  // block completions of to the lane.
  for level <- List(1, 19) do
    test(s"pipe round-trip at level $level") {
      val data = sample(20000)
      compressed(ZstdParams(level), data)
        .flatMap(bytes => decompressed(ZstdDecodeParams(Budget.unlimited), bytes))
        .map(out => assertEquals(out, data.toVector))
    }

  test("session round-trip: encode then decode reproduce the input") {
    val data = sample(12000)
    val encode = Encoder
      .session(ZstdParams.default)
      .use(session =>
        for
          body <- session.update(Slice.of(data))
          tail <- session.finish
        yield (body ++ tail).toVector
      )
      .absolve
    encode
      .flatMap(bytes =>
        Decoder
          .session(ZstdDecodeParams(Budget.unlimited))
          .use(session => session.update(Slice.of(bytes.toArray)))
          .absolve
      )
      .map(out => assertEquals(out.toVector, data.toVector))
  }

  test("budget: a limit equal to the output succeeds, one below aborts") {
    val data = sample(50000)
    compressed(ZstdParams.default, data).flatMap { bytes =>
      val exact = decompressed(ZstdDecodeParams(Budget.bytes(data.length.toLong)), bytes)
        .map(out => assertEquals(out.length, data.length))
      val below = decompressed(ZstdDecodeParams(Budget.bytes(data.length.toLong - 1)), bytes).attempt.map {
        case Left(error: CompressError.BudgetExceeded) => assertEquals(error.limit, data.length.toLong - 1)
        case other => fail(s"expected BudgetExceeded, got $other")
      }
      exact *> below
    }
  }

  // The ceiling is the decoder's own: the bomb, fed in small chunks so earlier calls hand on their
  // output, is refused before the output past the ceiling exists, not after.
  test("budget: a small ceiling refuses a highly compressible stream before emitting past it") {
    val data = Array.fill(1 << 20)(0.toByte)
    compressed(ZstdParams.default, data).flatMap { bytes =>
      val emitted = new java.util.concurrent.atomic.AtomicLong(0L)
      Stream
        .emits(bytes)
        .chunkLimit(64)
        .flatMap(Stream.chunk)
        .through(Decoder.decompress(ZstdDecodeParams(Budget.bytes(1024))))
        .chunks
        .evalTap(chunk => Eff.suspend(emitted.addAndGet(chunk.size.toLong): Unit))
        .compile
        .drain
        .absolve
        .attempt
        .map {
          case Left(_: CompressError.BudgetExceeded) =>
            assert(emitted.get() <= 1024L, s"${emitted.get()} bytes emitted under a 1024-byte ceiling")
          case other => fail(s"expected BudgetExceeded, got $other")
        }
    }
  }

  test("truncated input fails with Truncated") {
    val data = sample(40000)
    compressed(ZstdParams.default, data).flatMap { bytes =>
      decompressed(ZstdDecodeParams(Budget.unlimited), bytes.take(bytes.length / 2)).attempt.map {
        case Left(_: CompressError.Truncated) => ()
        case other => fail(s"expected Truncated, got $other")
      }
    }
  }

  test("corrupt input fails with Malformed") {
    val garbage = Vector.tabulate(64)(i => (i * 91 + 17).toByte)
    decompressed(ZstdDecodeParams(Budget.unlimited), garbage).attempt.map {
      case Left(_: CompressError.Malformed) => ()
      case other => fail(s"expected Malformed, got $other")
    }
  }

  test("windowLogMax refuses an over-large-window frame; the default accepts it") {
    val data = randomBytes(4 << 20)
    compressed(ZstdParams(19), data).flatMap { bytes =>
      val refused = decompressed(ZstdDecodeParams(Budget.unlimited, 10), bytes).attempt.map {
        case Left(_: CompressError.Malformed) => ()
        case Left(other) => fail(s"expected Malformed (window refusal), got $other")
        case Right(_) => fail("expected the window cap to refuse, but decoding succeeded")
      }
      val accepted = decompressed(ZstdDecodeParams(Budget.unlimited), bytes).map(out => assertEquals(out.length, data.length))
      refused *> accepted
    }
  }

  test("two frames with a skippable frame between decode whole, however the input is chunked") {
    val data = sample(2000).toVector
    // A skippable frame (RFC 8878 section 3.1.2): its magic, its length, its four bytes.
    val skippable = Vector[Byte](0x50, 0x2a, 0x4d, 0x18, 4, 0, 0, 0, 1, 2, 3, 4)
    compressed(ZstdParams.default, data.toArray).flatMap { frame =>
      everyChunking(frame ++ skippable ++ frame).traverse_(chunks =>
        decoded(chunks).map {
          case Right(bytes) => assertEquals(bytes, data ++ data, s"split ${chunks.map(_.length)}")
          case Left(error) => fail(s"expected both frames for ${chunks.map(_.length)}, got $error")
        }
      )
    }
  }

  test("bytes after a frame that begin no frame are Malformed, in the same chunk or the next") {
    compressed(ZstdParams.default, sample(2000)).flatMap { frame =>
      List(List(frame ++ Vector[Byte](1, 2, 3, 4)), List(frame, Vector[Byte](1, 2, 3, 4))).traverse_(chunks =>
        decoded(chunks).map(out => assertMalformed(out, chunks.map(_.length)))
      )
    }
  }

  test("a session used after its release fails as a defect, and a second release does nothing") {
    val decoder = Decoder
      .session(ZstdDecodeParams(Budget.unlimited))
      .absolve
      .allocated
      .flatMap((session, release) => release *> release *> session.update(Slice.of(Array[Byte](1))).absolve.attempt)
    val encoder = Encoder
      .session(ZstdParams.default)
      .absolve
      .allocated
      .flatMap((session, release) => release *> release *> session.update(Slice.of(Array[Byte](1))).absolve.attempt)
    (decoder, encoder).tupled.map((d, e) => assertReleased(List(d, e)))
  }

  private def decoded(chunks: List[Vector[Byte]]): IO[Either[Throwable, Vector[Byte]]] =
    Stream
      .emits(chunks)
      .flatMap(chunk => Stream.chunk(Chunk.from(chunk)))
      .through(Decoder.decompress(ZstdDecodeParams(Budget.unlimited)))
      .compile
      .toVector
      .absolve
      .attempt

  // The input whole, split at every point, and one byte per chunk.
  private def everyChunking(input: Vector[Byte]): List[List[Vector[Byte]]] =
    List(input) :: (1 until input.length).toList.map(i => List(input.take(i), input.drop(i))) ::: List(input.map(Vector(_)).toList)

  private def assertMalformed(out: Either[Throwable, Vector[Byte]], split: List[Int]): Unit = out match
    case Left(_: CompressError.Malformed) => ()
    case other => fail(s"expected Malformed for $split, got $other")

  private def assertReleased(outcomes: List[Either[Throwable, Chunk[Byte]]]): Unit = outcomes.foreach {
    case Left(e: IllegalStateException) => assert(e.getMessage.nn.contains("used after its release"), e.getMessage)
    case other => fail(s"expected the release's defect, got $other")
  }
end ZstdSpec

object ZstdSpec:
  // One emile runtime for the suite, which synchronises its own state; a shutdown hook releases it
  // when the test binary exits.
  @sharable lazy val runtime: IORuntime =
    val rt = Emile.unsafeRuntime(LoopConfig.default)
    java.lang.Runtime.getRuntime.addShutdownHook(new Thread(() => rt.shutdown(), "emile-test-shutdown"))
    rt
