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

import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.duration.*
import scala.scalanative.unsafe.*
import scala.scalanative.unsigned.*

import boilerplate.effect.Eff
import boilerplate.effect.EffResource
import cats.effect.IO
import cats.effect.std.unsafe.UnboundedQueue
import fs2.Chunk

// Covers the embedding crossing end to end: what foreign C posters put in comes out exactly once
// and in each poster's own order, the bounds refuse rather than grow, a closed inbox refuses, the
// single-consumer guard holds, a terminal Left ends the drain, release quiesces against a poster
// that is still running, an idle stream cancels, and a drain begun after release is refused.
@extern
object InboxTest:
  def emile_inbox_test_start_poster(q: Ptr[Byte], id: CUnsignedInt, count: CSize, retry: CInt): Ptr[Byte] = extern
  def emile_inbox_test_close(q: Ptr[Byte]): Unit = extern
  def emile_inbox_test_join(t: Ptr[Byte]): Unit = extern
  def emile_inbox_test_accepted(): CUnsignedLong = extern
  def emile_inbox_test_refused(): CUnsignedLong = extern
  def emile_inbox_test_reset(): Unit = extern
  def emile_inbox_test_post(q: Ptr[Byte], len: CSize): CInt = extern

final class CInboxSpec extends EmileSuite:

  private val Capacity = 4096
  private val MaxMessage = 512

  // The post codes, from emile_inbox.h: each says something different about what the host does next.
  private val Accepted = 0
  private val Full = 1
  private val Oversize = 2
  private val Closed = 3

  test("every message two foreign posters send is delivered exactly once, in each poster's order") {
    val perPoster = 2000
    CInbox
      .resource(Capacity, MaxMessage)
      .use { inbox =>
        for
          _ <- IO(InboxTest.emile_inbox_test_reset())
          seen <- IO(scala.collection.mutable.Map.empty[Int, Long])
          drained <- IO(new AtomicInteger(0))
          done <- UnboundedQueue[IO, Unit]
          consuming <- inbox
                         // scalafix:off DisableSyntax
                         // The message is five raw bytes in the ring - a poster id and its little-endian sequence -
                         // read in place, since the borrowed slice is valid only until this returns.
                         .consume { slice =>
                           val id = slice.unsafePtr(0).toInt & 0xff
                           var seq = 0L
                           var i = 0
                           while i < 4 do
                             seq |= (slice.unsafePtr(1 + i).toLong & 0xff) << (8 * i)
                             i += 1
                           val expected = seen.getOrElse(id, 0L)
                           seen(id) = seq + 1
                           if seq != expected then Left(EmileError.IO.InvalidArgument(s"poster $id delivered $seq, expected $expected"))
                           else
                             if drained.incrementAndGet() == perPoster * 2 then done.unsafeOffer(())
                             Right(())
                         }
                         // scalafix:on DisableSyntax
                         .either
                         .absolve
                         .start
          posters <- IO(List(1, 2).map(id => InboxTest.emile_inbox_test_start_poster(inbox.unsafeHandle, id.toUInt, perPoster.toCSize, 1)))
          _ <- done.take.timeout(30.seconds)
          _ <- IO(posters.foreach(InboxTest.emile_inbox_test_join))
          _ <- consuming.cancel
          accepted <- IO(InboxTest.emile_inbox_test_accepted().toLong)
        yield
          assertEquals(drained.get(), perPoster * 2)
          assertEquals(accepted, (perPoster * 2).toLong)
          assert(InboxTest.emile_inbox_test_refused().toLong > 0L, "the byte budget refused posts under the storm")
      }
      .absolve
      .timeout(60.seconds)
  }

  test("a message longer than maxMessage is refused as oversize, and a message within it is accepted") {
    CInbox
      .resource(Capacity, MaxMessage)
      .use(inbox =>
        IO:
          assertEquals(InboxTest.emile_inbox_test_post(inbox.unsafeHandle, (MaxMessage + 1).toCSize), Oversize)
          assertEquals(InboxTest.emile_inbox_test_post(inbox.unsafeHandle, MaxMessage.toCSize), Accepted)
      )
      .absolve
      .timeout(10.seconds)
  }

  test("posts are refused as full once the ring is full, with nothing draining") {
    CInbox
      .resource(256, 64)
      .use(inbox =>
        IO:
          val accepted = (1 to 100).count(_ => InboxTest.emile_inbox_test_post(inbox.unsafeHandle, 64.toCSize) == Accepted)
          assert(accepted > 0, "the ring accepts until it is full")
          assert(accepted < 100, "a full ring refuses rather than growing")
          assertEquals(InboxTest.emile_inbox_test_post(inbox.unsafeHandle, 64.toCSize), Full)
      )
      .absolve
      .timeout(10.seconds)
  }

  test("a post after the inbox is closed is refused as closed") {
    CInbox
      .resource(Capacity, MaxMessage)
      .use(inbox =>
        IO:
          assertEquals(InboxTest.emile_inbox_test_post(inbox.unsafeHandle, 8.toCSize), Accepted)
          InboxTest.emile_inbox_test_close(inbox.unsafeHandle)
          assertEquals(InboxTest.emile_inbox_test_post(inbox.unsafeHandle, 8.toCSize), Closed)
      )
      .absolve
      .timeout(10.seconds)
  }

  test("a geometry that could refuse a message on an empty ring is refused at construction") {
    def refused(resource: EffResource[EmileError.IO, CInbox]): IO[Unit] =
      resource.use(_ => Eff.unit).either.absolve.map {
        case Left(EmileError.IO.InvalidArgument(_)) => ()
        case other => fail(s"expected InvalidArgument, got: $other")
      }
    (refused(CInbox.resource(0, 8)) *> refused(CInbox.resource(64, -1)) *> refused(CInbox.resource(64, 36)))
      .timeout(10.seconds)
  }

  test("a message that fits within half the capacity is admitted, the pad on wrap allowed for") {
    CInbox.resource(64, 28).use(_ => Eff.unit).absolve.timeout(10.seconds)
  }

  test("a zero-length message is delivered as an empty slice, and the message behind it follows") {
    CInbox
      .resource(Capacity, MaxMessage)
      .use(inbox =>
        for
          seen <- IO(scala.collection.mutable.ListBuffer.empty[Int])
          done <- UnboundedQueue[IO, Unit]
          consuming <- inbox
                         .consume[Nothing] { slice =>
                           seen.addOne(slice.length): Unit
                           if seen.size == 2 then done.unsafeOffer(())
                           Right(())
                         }
                         .absolve
                         .start
          _ <- IO(assertEquals(InboxTest.emile_inbox_test_post(inbox.unsafeHandle, 0.toCSize), Accepted))
          _ <- IO(assertEquals(InboxTest.emile_inbox_test_post(inbox.unsafeHandle, 8.toCSize), Accepted))
          _ <- done.take.timeout(10.seconds)
          _ <- consuming.cancel
        yield assertEquals(seen.toList, List(0, 8))
      )
      .absolve
      .timeout(20.seconds)
  }

  test("a message the consumer refused is still there for the next consume") {
    CInbox
      .resource(Capacity, MaxMessage)
      .use(inbox =>
        for
          _ <- IO(assertEquals(InboxTest.emile_inbox_test_post(inbox.unsafeHandle, 8.toCSize), Accepted))
          _ <- IO(assertEquals(InboxTest.emile_inbox_test_post(inbox.unsafeHandle, 16.toCSize), Accepted))
          refused <- inbox.consume[EmileError.IO](_ => Left(EmileError.IO.InvalidArgument("refused"))).either.absolve
          seen <- IO(scala.collection.mutable.ListBuffer.empty[Int])
          done <- UnboundedQueue[IO, Unit]
          consuming <- inbox
                         .consume[Nothing] { slice =>
                           seen.addOne(slice.length): Unit
                           if seen.size == 2 then done.unsafeOffer(())
                           Right(())
                         }
                         .absolve
                         .start
          _ <- done.take.timeout(10.seconds)
          _ <- consuming.cancel
        yield
          assert(refused.isLeft, "the refusing consume ended on its own error")
          assertEquals(seen.toList, List(8, 16), "the refused message is delivered first, then the one behind it")
      )
      .absolve
      .timeout(20.seconds)
  }

  test("chunks bounds what it buffers, refusing the host rather than losing or repeating a message") {
    val messages = 200
    CInbox
      .resource(256, 64)
      .use(inbox =>
        for
          _ <- IO(InboxTest.emile_inbox_test_reset())
          poster <- IO(InboxTest.emile_inbox_test_start_poster(inbox.unsafeHandle, 3.toUInt, messages.toCSize, 1))
          // One message per millisecond is far slower than the poster, so the buffer and then the
          // ring fill, and the host's posts are refused until a take frees room.
          drained <- inbox.chunks(2).evalMap(chunk => IO.sleep(1.millis).as(chunk)).take(messages).compile.toList.absolve
          _ <- IO(InboxTest.emile_inbox_test_join(poster))
        yield
          assertEquals(drained.map(sequenceOf), (0 until messages).toList)
          assert(InboxTest.emile_inbox_test_refused().toLong > 0L, "a full buffer refuses the host rather than growing")
      )
      .absolve
      .timeout(60.seconds)
  }

  test("a chunks buffer below one message fails the stream rather than holding nothing") {
    CInbox
      .resource(Capacity, MaxMessage)
      .use(inbox =>
        inbox.chunks(0).compile.drain.either.map {
          case Left(EmileError.IO.InvalidArgument(_)) => ()
          case other => fail(s"expected InvalidArgument, got: $other")
        }
      )
      .absolve
      .timeout(10.seconds)
  }

  test("a chunks buffer of one message delivers every message in order under a slow consumer") {
    val messages = 100
    CInbox
      .resource(256, 64)
      .use(inbox =>
        for
          _ <- IO(InboxTest.emile_inbox_test_reset())
          poster <- IO(InboxTest.emile_inbox_test_start_poster(inbox.unsafeHandle, 4.toUInt, messages.toCSize, 1))
          drained <- inbox.chunks(1).evalMap(chunk => IO.sleep(1.millis).as(chunk)).take(messages).compile.toList.absolve
          _ <- IO(InboxTest.emile_inbox_test_join(poster))
        yield assertEquals(drained.map(sequenceOf), (0 until messages).toList)
      )
      .absolve
      .timeout(60.seconds)
  }

  test("an idle chunks stream is cancelled promptly") {
    CInbox
      .resource(Capacity, MaxMessage)
      .use(inbox =>
        for
          cancelled <- IO.deferred[Unit]
          draining <- inbox.chunks(2).compile.drain.absolve.start
          _ <- IO.sleep(100.millis)
          _ <- (draining.cancel *> cancelled.complete(()).void).start
          _ <- cancelled.get.timeout(5.seconds)
        yield ()
      )
      .absolve
      .timeout(10.seconds)
  }

  test("a consume begun after the inbox released is refused as closed") {
    CInbox
      .resource(Capacity, MaxMessage)
      .use(inbox => IO.pure(inbox))
      .absolve
      .flatMap(inbox => inbox.consume[Nothing](_ => Right(())).either.absolve)
      .map(outcome => assertEquals(outcome, Left(EmileError.IO.AlreadyClosed): Either[EmileError.IO, Unit]))
      .timeout(10.seconds)
  }

  test("a chunks stream begun after the inbox released fails as closed") {
    CInbox
      .resource(Capacity, MaxMessage)
      .use(inbox => IO.pure(inbox))
      .absolve
      .flatMap(inbox => inbox.chunks(2).compile.drain.either.absolve)
      .map(outcome => assertEquals(outcome, Left(EmileError.IO.AlreadyClosed): Either[EmileError.IO, Unit]))
      .timeout(10.seconds)
  }

  test("a consume parked when the inbox releases is completed rather than left waiting") {
    CInbox
      .resource(Capacity, MaxMessage)
      .use(inbox => inbox.consume[Nothing](_ => Right(())).either.absolve.start.flatMap(fibre => IO.sleep(200.millis).as(fibre)))
      .absolve
      .flatMap(fibre => fibre.joinWithNever.timeout(10.seconds))
      .map(outcome => assertEquals(outcome, Left(EmileError.IO.AlreadyClosed): Either[EmileError.IO, Unit]))
      .timeout(20.seconds)
  }

  test("a consumer that cannot refuse takes every message in order") {
    CInbox
      .resource(Capacity, MaxMessage)
      .use(inbox =>
        for
          seen <- IO(scala.collection.mutable.ListBuffer.empty[Int])
          done <- UnboundedQueue[IO, Unit]
          consuming <- inbox
                         .consume { slice =>
                           seen.addOne(slice.length): Unit
                           if seen.size == 2 then done.unsafeOffer(())
                         }
                         .absolve
                         .start
          _ <- IO(assertEquals(InboxTest.emile_inbox_test_post(inbox.unsafeHandle, 4.toCSize), Accepted))
          _ <- IO(assertEquals(InboxTest.emile_inbox_test_post(inbox.unsafeHandle, 12.toCSize), Accepted))
          _ <- done.take.timeout(10.seconds)
          _ <- consuming.cancel
        yield assertEquals(seen.toList, List(4, 12))
      )
      .absolve
      .timeout(20.seconds)
  }

  test("a second concurrent consume fails with ConflictingOperation") {
    CInbox
      .resource(Capacity, MaxMessage)
      .use(inbox =>
        for
          first <- inbox.consume[Nothing](_ => Right(())).absolve.start
          _ <- IO.sleep(50.millis)
          second <- inbox.consume[Nothing](_ => Right(())).either.absolve
          _ <- first.cancel
        yield second match
          case Left(EmileError.IO.ConflictingOperation) => ()
          case other => fail(s"expected ConflictingOperation, got: $other")
      )
      .absolve
      .timeout(10.seconds)
  }

  test("a Left from the drain is terminal and surfaces on the channel") {
    CInbox
      .resource(Capacity, MaxMessage)
      .use(inbox =>
        for
          consuming <- inbox.consume[EmileError.IO](_ => Left(EmileError.IO.InvalidArgument("rejected"))).either.absolve.start
          _ <- IO(InboxTest.emile_inbox_test_post(inbox.unsafeHandle, 8.toCSize)).iterateUntil(_ == 1)
          outcome <- consuming.joinWithNever.timeout(10.seconds)
        yield outcome match
          case Left(EmileError.IO.InvalidArgument(detail)) => assertEquals(detail, "rejected")
          case other => fail(s"expected the drain's typed Left, got: $other")
      )
      .absolve
      .timeout(20.seconds)
  }

  test("a close while a poster is running refuses it and quiesces, leaving release safe") {
    CInbox
      .resource(Capacity, MaxMessage)
      .use(inbox =>
        for
          _ <- IO(InboxTest.emile_inbox_test_reset())
          // The poster stops at its first refusal: after release the inbox is freed, so a poster
          // that kept going would be reading freed memory - the contract the Scaladoc states.
          poster <- IO(InboxTest.emile_inbox_test_start_poster(inbox.unsafeHandle, 9.toUInt, 1000000.toCSize, 0))
          _ <- IO.sleep(20.millis)
          _ <- IO(InboxTest.emile_inbox_test_close(inbox.unsafeHandle))
          _ <- IO(InboxTest.emile_inbox_test_join(poster)).timeout(10.seconds)
        yield assert(InboxTest.emile_inbox_test_refused().toLong > 0L, "the closed inbox refused the running poster")
      )
      .absolve
      .timeout(30.seconds)
  }

  // Each posted message is [poster id][4-byte little-endian sequence], which is what proves delivery
  // is exactly once and in order.
  private def sequenceOf(chunk: Chunk[Byte]): Int =
    val bytes = chunk.toArray
    (0 until 4).foldLeft(0)((acc, i) => acc | ((bytes(1 + i) & 0xff) << (8 * i)))

end CInboxSpec
