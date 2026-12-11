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

// Round-trips both surfaces across all three framings and several levels, and exercises the guard
// arms, the corrupt/truncated failures, and the RFC 7692 raw-deflate substrate (sync-flush tail and
// per-message reset) that WebSocket's permessage-deflate rides.
final class ZlibSpec extends munit.CatsEffectSuite:

  // A codec places its heavy calls on emile's offload lane, which only emile's runtime has.
  implicit override lazy val munitIORuntime: IORuntime = ZlibSpec.runtime

  private def sample(size: Int): Array[Byte] =
    Array.tabulate(size)(i => (32 + (i * 31 + (i / 7)) % 90).toByte)

  private def deflated(params: DeflateParams, input: Array[Byte]): IO[Vector[Byte]] =
    Stream.emits(input.toIndexedSeq).through(Deflate.compress(params)).compile.toVector.absolve

  private def inflated(params: InflateParams, input: Vector[Byte]): IO[Vector[Byte]] =
    Stream.emits(input).through(Inflate.decompress(params)).compile.toVector.absolve

  private val framings: List[(String, Framing)] =
    List("zlib" -> Framing.Zlib, "gzip" -> Framing.Gzip, "raw" -> Framing.raw(15))

  // Level 1 is a setting the placement rule keeps on the loop once a session runs, 9 one it sends a
  // large call of to the lane.
  for (name, framing) <- framings; level <- List(1, 9) do
    test(s"pipe round-trip: $name framing, level $level") {
      val data = sample(20000)
      deflated(DeflateParams(framing, level), data)
        .flatMap(compressed => inflated(InflateParams(framing, Budget.unlimited), compressed))
        .map(out => assertEquals(out, data.toVector))
    }

  test("session round-trip: deflate then inflate reproduce the input") {
    val data = sample(12000)
    val compress = Deflate
      .session(DeflateParams(Framing.Zlib))
      .use(session =>
        for
          body <- session.update(Slice.of(data))
          tail <- session.finish
        yield body ++ tail
      )
      .absolve
    compress
      .flatMap(compressed =>
        Inflate
          .session(InflateParams(Framing.Zlib, Budget.unlimited))
          .use(session => session.update(Slice.of(compressed.toArray)))
          .absolve
      )
      .map(out => assertEquals(out.toVector, data.toVector))
  }

  test("budget: a limit equal to the output succeeds, one below aborts") {
    val data = sample(50000)
    deflated(DeflateParams.default, data).flatMap { compressed =>
      val exact = inflated(InflateParams(Framing.Zlib, Budget.bytes(data.length.toLong)), compressed)
        .map(out => assertEquals(out.length, data.length))
      val below = inflated(InflateParams(Framing.Zlib, Budget.bytes(data.length.toLong - 1)), compressed).attempt.map {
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
    deflated(DeflateParams.default, data).flatMap { compressed =>
      val emitted = new java.util.concurrent.atomic.AtomicLong(0L)
      Stream
        .emits(compressed)
        .chunkLimit(64)
        .flatMap(Stream.chunk)
        .through(Inflate.decompress(InflateParams(Framing.Zlib, Budget.bytes(1024))))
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
    deflated(DeflateParams.default, data).flatMap { compressed =>
      inflated(InflateParams(Framing.Zlib, Budget.unlimited), compressed.take(compressed.length / 2)).attempt.map {
        case Left(_: CompressError.Truncated) => ()
        case other => fail(s"expected Truncated, got $other")
      }
    }
  }

  test("corrupt input fails with Malformed") {
    val garbage = Vector[Byte](9, 8, 7, 6, 5, 4, 3, 2, 1, 0, 120, -45, 33)
    inflated(InflateParams(Framing.Zlib, Budget.unlimited), garbage).attempt.map {
      case Left(_: CompressError.Malformed) => ()
      case other => fail(s"expected Malformed, got $other")
    }
  }

  test("raw deflate flush ends with the 00 00 ff ff empty stored block") {
    val data = sample(2000)
    Deflate
      .session(DeflateParams(Framing.raw(15)))
      .use(session =>
        for
          body <- session.update(Slice.of(data))
          tail <- session.flush
        yield body ++ tail
      )
      .absolve
      .map(block => assertEquals(block.toVector.takeRight(4), Vector[Byte](0, 0, -1, -1)))
  }

  test("reset makes each message decode independently; without reset the block does not") {
    val message = sample(3000)

    def emit(reset: Boolean): IO[Vector[Byte]] =
      Deflate
        .session(DeflateParams(Framing.raw(15)))
        .use(session =>
          for
            _ <- session.update(Slice.of(message))
            _ <- session.flush
            _ <- if reset then session.reset else Eff.succeed(())
            _ <- session.update(Slice.of(message))
            second <- session.flush
          yield second.toVector
        )
        .absolve

    def decodeAlone(block: Vector[Byte]): IO[Either[Throwable, Vector[Byte]]] =
      Inflate
        .session(InflateParams(Framing.raw(15), Budget.unlimited))
        .use(session => session.update(Slice.of(block.toArray)))
        .absolve
        .map(_.toVector)
        .attempt

    val withReset = emit(reset = true).flatMap(decodeAlone).map {
      case Right(decoded) => assertEquals(decoded, message.toVector)
      case Left(error) => fail(s"post-reset block must decode independently, got $error")
    }
    val withoutReset = emit(reset = false).flatMap(decodeAlone).map {
      case Left(_: CompressError.Malformed) => ()
      case Right(decoded) => assert(decoded != message.toVector, "context-takeover block must not reproduce the message alone")
      case Left(other) => fail(s"unexpected error: $other")
    }
    withReset *> withoutReset
  }

  test("two gzip members decode whole, however the input is chunked") {
    members.flatMap { (first, second) =>
      val joined = first ++ second
      everyChunking(joined).traverse_(chunks =>
        decoded(Framing.Gzip, chunks).map(out => assertDecoded(out, memberData ++ memberData, chunks.map(_.length)))
      )
    }
  }

  test("zero bytes between and after gzip members are padding, however the input is chunked") {
    val padding = Vector.fill[Byte](512)(0)
    members.flatMap { (first, second) =>
      val between = everyChunking(first ++ padding ++ second).traverse_(chunks =>
        decoded(Framing.Gzip, chunks).map(out => assertDecoded(out, memberData ++ memberData, chunks.map(_.length)))
      )
      val after = everyChunking(first ++ padding).traverse_(chunks =>
        decoded(Framing.Gzip, chunks).map(out => assertDecoded(out, memberData, chunks.map(_.length)))
      )
      between *> after
    }
  }

  test("a byte that begins no gzip member, after a member or its padding, and padding before any member, are Malformed") {
    members.flatMap { (first, _) =>
      List(
        List(first :+ 7.toByte),
        List(first ++ Vector[Byte](0, 0, 7)),
        List(first, Vector[Byte](0, 0, 7)),
        List(Vector[Byte](0, 0) ++ first)
      ).traverse_(chunks => decoded(Framing.Gzip, chunks).map(out => assertMalformed(out, chunks.map(_.length))))
    }
  }

  test("gzip input that ends inside a member's header, or holds no member, is Truncated") {
    members.flatMap { (first, _) =>
      List(List(first.take(5)), List(Vector.empty[Byte])).traverse_(chunks =>
        decoded(Framing.Gzip, chunks).map {
          case Left(_: CompressError.Truncated) => ()
          case other => fail(s"expected Truncated for ${chunks.map(_.length)}, got $other")
        }
      )
    }
  }

  test("a byte after a zlib stream or a whole raw stream is Malformed, in the same chunk or the next") {
    for
      zlib <- deflated(DeflateParams(Framing.Zlib), memberData.toArray)
      raw <- deflated(DeflateParams(Framing.raw(15)), memberData.toArray)
      _ <- List(
             Framing.Zlib -> List(zlib :+ 1.toByte),
             Framing.Zlib -> List(zlib, Vector[Byte](0)),
             Framing.raw(15) -> List(raw :+ 7.toByte),
             Framing.raw(15) -> List(raw, Vector[Byte](7))
           ).traverse_((framing, chunks) => decoded(framing, chunks).map(out => assertMalformed(out, chunks.map(_.length))))
    yield ()
  }

  // RFC 7692 section 7.2.3.4: a message whose final block is followed by padding, then a message
  // compressed over the same window, each with the 00 00 ff ff tail the receiver appends (7.2.2).
  test("a raw session decodes the blocks after a final block over the same window") {
    val hello = "Hello".getBytes("UTF-8")
    val tail = Array[Byte](0, 0, -1, -1)
    val first = Array(0xf3, 0x48, 0xcd, 0xc9, 0xc9, 0x07, 0x00, 0x00).map(_.toByte) ++ tail
    val second = Deflate
      .session(DeflateParams(Framing.raw(15)))
      .use(session =>
        for
          _ <- session.update(Slice.of(hello))
          _ <- session.flush
          _ <- session.update(Slice.of(hello))
          block <- session.flush
        yield block
      )
      .absolve
    second.flatMap(block =>
      Inflate
        .session(InflateParams(Framing.raw(15), Budget.unlimited))
        .use(session =>
          for
            a <- session.update(Slice.of(first))
            b <- session.update(Slice.of(block.toArray))
          yield s"${new String(a.toArray, "UTF-8")}|${new String(b.toArray, "UTF-8")}"
        )
        .absolve
        .map(out => assertEquals(out, "Hello|Hello"))
    )
  }

  test("a session used after its release fails as a defect, and a second release does nothing") {
    val inflate = Inflate
      .session(InflateParams(Framing.Zlib, Budget.unlimited))
      .absolve
      .allocated
      .flatMap((session, release) => release *> release *> session.update(Slice.of(Array[Byte](1))).absolve.attempt)
    val deflate = Deflate
      .session(DeflateParams(Framing.Zlib))
      .absolve
      .allocated
      .flatMap((session, release) => release *> release *> session.update(Slice.of(Array[Byte](1))).absolve.attempt)
    (inflate, deflate).tupled.map { (in, out) =>
      List(in, out).foreach {
        case Left(e: IllegalStateException) => assert(e.getMessage.nn.contains("used after its release"), e.getMessage)
        case other => fail(s"expected the release's defect, got $other")
      }
    }
  }

  private val memberData: Vector[Byte] = sample(3000).toVector

  // Two gzip members of the same data.
  private def members: IO[(Vector[Byte], Vector[Byte])] =
    deflated(DeflateParams(Framing.Gzip), memberData.toArray).map(member => (member, member))

  // The input whole, split at every point, and one byte per chunk.
  private def everyChunking(input: Vector[Byte]): List[List[Vector[Byte]]] =
    List(input) :: (1 until input.length).toList.map(i => List(input.take(i), input.drop(i))) ::: List(input.map(Vector(_)).toList)

  private def decoded(framing: Framing, chunks: List[Vector[Byte]]): IO[Either[Throwable, Vector[Byte]]] =
    Stream
      .emits(chunks)
      .flatMap(chunk => Stream.chunk(Chunk.from(chunk)))
      .through(Inflate.decompress(InflateParams(framing, Budget.unlimited)))
      .compile
      .toVector
      .absolve
      .attempt

  private def assertDecoded(out: Either[Throwable, Vector[Byte]], expected: Vector[Byte], split: List[Int]): Unit = out match
    case Right(bytes) => assertEquals(bytes, expected, s"split $split")
    case Left(error) => fail(s"expected the members' data for $split, got $error")

  private def assertMalformed(out: Either[Throwable, Vector[Byte]], split: List[Int]): Unit = out match
    case Left(_: CompressError.Malformed) => ()
    case other => fail(s"expected Malformed for $split, got $other")
end ZlibSpec

object ZlibSpec:
  // One emile runtime for the suite, which synchronises its own state; a shutdown hook releases it
  // when the test binary exits.
  @sharable lazy val runtime: IORuntime =
    val rt = Emile.unsafeRuntime(LoopConfig.default)
    java.lang.Runtime.getRuntime.addShutdownHook(new Thread(() => rt.shutdown(), "emile-test-shutdown"))
    rt
