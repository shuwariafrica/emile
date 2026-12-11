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

import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import scala.concurrent.duration.*
import scala.scalanative.libc.stdlib
import scala.scalanative.runtime.Intrinsics
import scala.scalanative.runtime.fromRawPtr
import scala.scalanative.unsafe.*
import scala.scalanative.unsigned.*

import boilerplate.Callbacks
import cats.effect.IO

import emile.EmileSuite
import emile.LibUVPollingSystem
import emile.Threadpool

// What a threadpool request's cancel, count and hand-over keep: a cancel touches only its own request,
// a released word closes once after its last request, and a result that holds something is released
// once by whichever of the completion and the cancel finds the fibre gone.
final class RequestsSpec extends EmileSuite:

  test("a cancel after a stat's completion leaves the next stat at its address to complete") {
    nextAtSameAddress(LibUV.UV_FS)((poller, req, holder) =>
      Poller.storeWork(poller, req, holder): Unit
      Zone(LibUV.uv_fs_stat(poller.loop, req, toCString("/"), RequestsSpec.statKept))
    )
  }

  test("a cancel after a getaddrinfo's completion leaves the next getaddrinfo at its address to complete") {
    nextAtSameAddress(LibUV.UV_GETADDRINFO)((poller, req, holder) =>
      Poller.storeWork(poller, req, holder): Unit
      Zone(LibUV.uv_getaddrinfo(poller.loop, req, RequestsSpec.addrInfoKept, toCString("127.0.0.1"), RequestsSpec.none, RequestsSpec.none))
    )
  }

  // Request A completes on memory the case keeps; request B is then submitted on that same memory,
  // queued behind the held worker, and A's cancel runs: B must complete as a lookup of its own.
  private def nextAtSameAddress(kind: CInt)(submit: (LibUVPoller, Ptr[Byte], Callback) => Int): IO[Unit] =
    val first = new RequestsSpec.Outcome
    val second = new RequestsSpec.Outcome
    LibUVPollingSystem.currentPoller.flatMap: poller =>
      IO(stdlib.calloc(1.toCSize, LibUV.uv_req_size(kind))).bracket { req =>
        val holderA = first.holder
        for
          token <- Routing.onOwner(poller):
                     val rc = submit(poller, req, holderA)
                     assertEquals(rc, 0, "the first request was refused")
                     Callbacks.Token.of(LibUV.uv_req_get_data(req))
          _ <- Threadpool.eventually(5.seconds)(IO(first.status.get()))(_ != RequestsSpec.Pending)
          _ <- Threadpool.held.use: _ =>
                 Routing.onOwner(poller):
                   assertEquals(submit(poller, req, second.holder), 0, "the second request was refused")
                   Poller.cancelWork(poller, req, token, holderA)
          status <- Threadpool.eventually(5.seconds)(IO(second.status.get()))(_ != RequestsSpec.Pending)
        yield assertEquals(status, 0L, "the cancel of a completed request reached the next request at its address")
      }(req => IO(stdlib.free(req)))
  end nextAtSameAddress

  test("a result completed before the cancel is released by the cancel, once") {
    val (cell, delivered, released, cancels) = RequestsSpec.cell()
    cell.completed(Right(7))
    cell.cancelled(cancels.incrementAndGet(): Unit)
    cell.cancelled(cancels.incrementAndGet(): Unit)
    assertEquals((delivered.get(), released.get(), cancels.get()), (1, 1, 0))
  }

  test("a result completed after the cancel is released by the completion, once, and the cancel stops the request") {
    val (cell, delivered, released, cancels) = RequestsSpec.cell()
    cell.cancelled(cancels.incrementAndGet(): Unit)
    cell.completed(Right(7))
    cell.cancelled(cancels.incrementAndGet(): Unit)
    assertEquals((delivered.get(), released.get(), cancels.get()), (0, 1, 1))
  }

  test("a result no cancel meets reaches the fibre and is never released, and a failure holds nothing to release") {
    val (kept, keptDelivered, keptReleased, _) = RequestsSpec.cell()
    kept.completed(Right(7))
    val (failed, failedDelivered, failedReleased, failedCancels) = RequestsSpec.cell()
    failed.completed(Left(new RuntimeException("refused")))
    failed.cancelled(failedCancels.incrementAndGet(): Unit)
    assertEquals((keptDelivered.get(), keptReleased.get()), (1, 0))
    assertEquals((failedDelivered.get(), failedReleased.get(), failedCancels.get()), (1, 0, 1))
  }

  test("a word two threads count a million requests each against, released meanwhile, closes once after its last") {
    val word = new InFlight
    val closes = new AtomicInteger(0)
    val closed = new AtomicBoolean(false)
    val countedAfterClose = new AtomicLong(0L)
    val progress = new AtomicLong(0L)
    val close = () =>
      closes.incrementAndGet(): Unit
      closed.set(true)
    def counter: Thread = new Thread(() =>
      (1 to 1000000).foreach: _ =>
        progress.incrementAndGet(): Unit
        if word.enter() then
          if closed.get() then countedAfterClose.incrementAndGet(): Unit
          if word.exit() then close()
    )
    val (a, b) = (counter, counter)
    a.start()
    b.start()
    // Released while both count: past the first fifth of their work, before either has finished.
    while progress.get() < 400000L do Thread.onSpinWait() // scalafix:ok DisableSyntax.while
    if word.release() then close()
    a.join()
    b.join()
    assertEquals((closes.get(), countedAfterClose.get(), word.enter()), (1, 0L, false))
  }

end RequestsSpec

object RequestsSpec:
  private val Pending = Long.MinValue

  // C's NULL, for the arguments getaddrinfo leaves unset.
  val none: Ptr[Byte] = fromRawPtr[Byte](Intrinsics.castLongToRawPtr(0L))

  // A request's outcome, set by its completion.
  final class Outcome:
    val status: AtomicLong = new AtomicLong(Pending)
    def holder: StatusCompletion = StatusCompletion(s => status.set(s.toLong), _ => status.set(Long.MaxValue))

  // The final callbacks of a request whose memory the case keeps: the request is cleaned, not freed.
  val statKept: LibUV.FSCB = (req: Ptr[Byte]) =>
    Poller.enterFinalReq(req)(LibUV.uv_fs_req_cleanup(req)) {
      case completion: StatusCompletion => completion.complete(LibUV.uv_fs_get_result(req).toInt)
      case _ => ()
    }

  val addrInfoKept: LibUV.GetAddrInfoCB = (req: Ptr[Byte], status: CInt, res: Ptr[Byte]) =>
    Poller.enterFinalReq(req)(LibUV.uv_freeaddrinfo(res)) {
      case completion: StatusCompletion => completion.complete(status)
      case _ => ()
    }

  // A hand-over cell counting what it delivers and releases, and the cancels it makes.
  def cell(): (HandOver[Int], AtomicInteger, AtomicInteger, AtomicInteger) =
    val delivered = new AtomicInteger(0)
    val released = new AtomicInteger(0)
    (HandOver[Int](_ => delivered.incrementAndGet(): Unit, _ => released.incrementAndGet(): Unit), delivered, released, new AtomicInteger(0))

end RequestsSpec
