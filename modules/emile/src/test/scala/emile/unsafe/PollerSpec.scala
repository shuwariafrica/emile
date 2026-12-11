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

import java.util.concurrent.TimeoutException
import java.util.concurrent.atomic.AtomicBoolean
import scala.concurrent.Await
import scala.concurrent.Promise
import scala.concurrent.duration.*
import scala.scalanative.libc.stdlib
import scala.scalanative.unsafe.*
import scala.scalanative.unsigned.*

import cats.effect.unsafe.PollResult

import emile.LoopConfig

// Covers `LibUVPoller`: what `poll` waits for and what it reports, that no callback runs before
// `dispatch`, cross-thread submission and wake, and shutdown. The waits are real ones on the
// loop's backend descriptor, so each timing assertion is a lower bound only. A limited poll keeps
// its limit on the clock the test reads, so the bound is the limit itself.
final class PollerSpec extends munit.FunSuite:

  // A poller whose registrations libuv's backend has been told of. Until its first pass a new loop
  // still holds the registration of its own wake handles.
  private def settled(): LibUVPoller =
    val poller = new LibUVPoller(LoopConfig.default, _ => true)
    assert(poller.dispatch())
    poller

  private def timer(poller: LibUVPoller): Ptr[Byte] =
    val handle = stdlib.calloc(1.toCSize, LibUV.uv_handle_size(LibUV.UV_TIMER))
    assertEquals(LibUV.uv_timer_init(poller.loop, handle), 0)
    handle

  private def nanosSince(started: Long): Long = System.nanoTime() - started

  private def waited(started: Long, limit: Long): Unit =
    val elapsed = nanosSince(started)
    assert(elapsed >= limit, s"returned after $elapsed ns of $limit")

  // An unlimited poll, run where a wake that never comes fails the row instead of hanging the
  // suite. The poller is used by one thread at a time: this one resumes only once the poll is back.
  private def unlimited(poller: LibUVPoller): PollResult =
    val answer = Promise[PollResult]()
    val polling = new Thread(() => answer.success(poller.poll(-1L)): Unit)
    polling.setDaemon(true)
    polling.start()
    try Await.result(answer.future, 10.seconds)
    catch case _: TimeoutException => fail("an unlimited poll did not return in 10 s")

  test("a poll that may not wait hands over to the pass") {
    val poller = settled()
    assertEquals(poller.poll(0L), PollResult.Complete)
    poller.close()
  }

  // Were this waited on, nothing could end the wait: the wake handles are not yet registered.
  test("a new loop's unregistered handles are work poll does not wait on") {
    val poller = new LibUVPoller(LoopConfig.default, _ => true)
    assertEquals(poller.poll(2_000_000_000L), PollResult.Complete)
    poller.close()
  }

  test("a blocking poll with nothing to do reports that its limit passed") {
    val poller = settled()
    val started = System.nanoTime()
    assertEquals(poller.poll(50_000_000L), PollResult.Interrupted)
    waited(started, 50_000_000L)
    poller.close()
  }

  test("a limit under a millisecond is waited for") {
    val poller = settled()
    val started = System.nanoTime()
    assertEquals(poller.poll(400_000L), PollResult.Interrupted)
    waited(started, 400_000L)
    poller.close()
  }

  test("a submitted runnable runs in the next pass") {
    val poller = settled()
    val ran = new AtomicBoolean(false)
    assert(poller.submit(() => ran.set(true)))
    assert(poller.dispatch())
    assert(ran.get())
    poller.close()
  }

  test("a runnable another thread submits ends a blocking poll, and runs in the pass after it") {
    val poller = settled()
    val ran = new AtomicBoolean(false)
    val other = new Thread(() =>
      Thread.sleep(20)
      poller.submit(() => ran.set(true)): Unit
    )
    other.start()
    assertEquals(unlimited(poller), PollResult.Complete)
    assert(!ran.get(), "poll ran the runnable")
    assert(poller.dispatch())
    assert(ran.get())
    other.join()
    poller.close()
  }

  test("a wake from another thread ends a blocking poll, and a pass leaves nothing of it behind") {
    val poller = settled()
    val other = new Thread(() =>
      Thread.sleep(20)
      poller.interrupt()
    )
    other.start()
    assertEquals(unlimited(poller), PollResult.Complete)
    other.join()
    assert(poller.dispatch())
    val started = System.nanoTime()
    assertEquals(poller.poll(30_000_000L), PollResult.Interrupted)
    waited(started, 30_000_000L)
    poller.close()
  }

  test("a wake sent before the poll began ends it") {
    val poller = settled()
    poller.interrupt()
    assertEquals(poller.poll(2_000_000_000L), PollResult.Complete)
    poller.close()
  }

  // A closing handle is work no wait on the backend descriptor would ever show.
  test("a closing handle is work poll does not wait on, and its callback runs in the pass") {
    val poller = settled()
    val handle = timer(poller)
    PollerSpec.closed.set(false)
    LibUV.uv_close(handle, PollerSpec.closeCb)
    assertEquals(poller.poll(2_000_000_000L), PollResult.Complete)
    assert(!PollerSpec.closed.get(), "poll ran the close callback")
    assert(poller.dispatch())
    assert(PollerSpec.closed.get())
    poller.close()
  }

  // libuv starts a timer against its cached clock, so that is brought current first; the clock
  // counts whole milliseconds and may still trail the test's by a tick or two, so the bound is
  // short of the timer's 20 ms.
  test("a libuv timer bounds a blocking poll with no limit, and fires in the pass") {
    val poller = settled()
    val handle = timer(poller)
    PollerSpec.fired.set(false)
    val started = System.nanoTime()
    LibUV.uv_update_time(poller.loop)
    assertEquals(LibUV.uv_timer_start(handle, PollerSpec.timerCb, 20.toULong, 0.toULong), 0)
    assertEquals(unlimited(poller), PollResult.Complete)
    assert(nanosSince(started) >= 15_000_000L, s"returned after ${nanosSince(started)} ns")
    assert(!PollerSpec.fired.get(), "poll ran the timer callback")
    assert(poller.dispatch())
    assert(PollerSpec.fired.get())
    poller.close()
  }

  test("a limit shorter than the loop's next timer is the one that ends the poll") {
    val poller = settled()
    val handle = timer(poller)
    assertEquals(LibUV.uv_timer_start(handle, PollerSpec.timerCb, 5000.toULong, 0.toULong), 0)
    val started = System.nanoTime()
    assertEquals(poller.poll(30_000_000L), PollResult.Interrupted)
    waited(started, 30_000_000L)
    poller.close()
  }

  test("a closed poller reports no events, runs no pass and refuses a runnable") {
    val poller = settled()
    poller.close()
    assertEquals(poller.poll(0L), PollResult.Interrupted)
    assert(!poller.dispatch())
    assert(!poller.submit(() => ()))
  }

end PollerSpec

private object PollerSpec:
  val closed = new AtomicBoolean(false)
  val fired = new AtomicBoolean(false)
  val closeCb: LibUV.CloseCB = (handle: Ptr[Byte]) =>
    closed.set(true)
    stdlib.free(handle)
  val timerCb: LibUV.TimerCB = (_: Ptr[Byte]) => fired.set(true)
