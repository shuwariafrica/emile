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

import java.util.concurrent.atomic.AtomicLong
import scala.scalanative.libc.stdlib
import scala.scalanative.posix.pthread.pthread_self
import scala.scalanative.posix.signal.SIGPROF
import scala.scalanative.posix.signal.SIGUSR2
import scala.scalanative.posix.signal.pthread_kill
import scala.scalanative.unsafe.*
import scala.scalanative.unsigned.*

import cats.effect.unsafe.PollResult

import munit.FunSuite

import emile.unsafe.LibUV
import emile.unsafe.LibUVPoller
import emile.unsafe.LoopWait
import emile.unsafe.SignalDisposition

// Covers a worker's wait under a signal, which is this platform's to define: the profiler preset
// holds SIGPROF off for the length of the wait and keeps every signal the thread holds blocked,
// and a wait a signal does cut short is not a poll that ends before its limit.
final class LoopWaitSpec extends FunSuite:

  private val Limit = 100_000_000L

  // Runs `wait` on a settled poller while SIGPROF is sent to the waiting thread 20 ms in, and
  // checks that the send fell inside the wait and that the wait took its whole limit, less at most
  // `allowance`. A signal interrupts a wait only where it has a handler, so a second loop watches
  // it: libuv's handler is the one a profiled application has. libuv's last stop of a signal
  // leaves it at its default action, which for SIGPROF ends the process, so the disposition the
  // row found is put back.
  private def underSigprof(config: LoopConfig, allowance: Long)(wait: LibUVPoller => Unit): Unit =
    val saved = stdlib.calloc(1.toCSize, SignalDisposition.slotBytes.toCSize)
    SignalDisposition.capture(SIGPROF, saved)
    try
      val watching = new LibUVPoller(LoopConfig.default, _ => true)
      val watch = stdlib.calloc(1.toCSize, LibUV.uv_handle_size(LibUV.UV_SIGNAL))
      assertEquals(LibUV.uv_signal_init(watching.loop, watch), 0)
      assertEquals(LibUV.uv_signal_start(watch, LoopWaitSpec.ignoreCb, SIGPROF), 0)
      val poller = new LibUVPoller(config, _ => true)
      assert(poller.dispatch())
      val waiter = pthread_self()
      val sendBegan = new AtomicLong(0L)
      val sendEnded = new AtomicLong(0L)
      val sender = new Thread(() =>
        Thread.sleep(20)
        sendBegan.set(System.nanoTime())
        pthread_kill(waiter, SIGPROF): Unit
        sendEnded.set(System.nanoTime())
      )
      sender.start()
      val started = System.nanoTime()
      wait(poller)
      val ended = System.nanoTime()
      sender.join()
      poller.close()
      watching.close()
      assert(
        sendBegan.get() >= started && sendEnded.get() <= ended,
        s"SIGPROF was sent ${sendBegan.get() - started} ns into a wait of ${ended - started} ns"
      )
      assert(ended - started >= Limit - allowance, s"returned after ${ended - started} ns of $Limit")
    finally
      SignalDisposition.restore(SIGPROF, saved)
      stdlib.free(saved)
    end try
  end underSigprof

  // The wait is called directly here: ppoll keeps its limit on the kernel's timer, and the clock
  // the test reads may run a hundredth slow against it.
  test("the profiler preset's wait is not cut short by SIGPROF") {
    underSigprof(LoopConfig.profilerProfile, Limit / 100L): poller =>
      assert(!LoopWait.ready(poller.loop, LoopConfig.profilerProfile, Limit), "nothing was ready")
  }

  test("a poll a signal interrupts still waits out its limit") {
    underSigprof(LoopConfig.default, 0L): poller =>
      assertEquals(poller.poll(Limit), PollResult.Interrupted)
  }

  // A host may hold a signal blocked on its threads to take it with sigwait, and SIGPIPE left
  // blocked and pending ends the process the moment it is delivered. Runs `body` with `signum`
  // blocked on this thread and the counting handler of emile_wait_test.c installed, then lets the
  // signal through, so a handler that ran inside `body` is told apart from the one run after it.
  private def holdingBlocked(signum: CInt)(body: => Unit): Unit =
    assertEquals(LoopWaitTest.emile_wait_test_install(signum), 0)
    try
      assertEquals(LoopWaitTest.emile_wait_test_mask(signum, 1), 0)
      body
    finally
      LoopWaitTest.emile_wait_test_mask(signum, 0): Unit
      LoopWaitTest.emile_wait_test_restore(signum): Unit

  // Whether a handler ran during the wait, whether the signal is still pending after it, and
  // whether the handler ran once the thread let it through.
  private def heldThroughWait(signum: CInt): Unit =
    val handledDuring = LoopWaitTest.emile_wait_test_handled()
    val pendingAfter = LoopWaitTest.emile_wait_test_pending(signum)
    assertEquals(LoopWaitTest.emile_wait_test_mask(signum, 0), 0)
    val handledAfter = LoopWaitTest.emile_wait_test_handled()
    assertEquals(handledDuring, 0, "a handler ran during the wait")
    assert(pendingAfter != 0, "the signal was not pending after the wait")
    assertEquals(handledAfter, 1, "the handler did not run once the thread let the signal through")

  test("the profiler preset's wait keeps a signal the thread holds blocked") {
    holdingBlocked(SIGUSR2):
      val poller = new LibUVPoller(LoopConfig.profilerProfile, _ => true)
      assert(poller.dispatch())
      val waiter = pthread_self()
      val sendBegan = new AtomicLong(0L)
      val sendEnded = new AtomicLong(0L)
      val sender = new Thread(() =>
        Thread.sleep(20)
        sendBegan.set(System.nanoTime())
        pthread_kill(waiter, SIGUSR2): Unit
        sendEnded.set(System.nanoTime())
      )
      sender.start()
      val started = System.nanoTime()
      LoopWait.ready(poller.loop, LoopConfig.profilerProfile, Limit): Unit
      val ended = System.nanoTime()
      sender.join()
      heldThroughWait(SIGUSR2)
      poller.close()
      assert(
        sendBegan.get() >= started && sendEnded.get() <= ended,
        s"the signal was sent ${sendBegan.get() - started} ns into a wait of ${ended - started} ns"
      )
  }

end LoopWaitSpec

private object LoopWaitSpec:
  val ignoreCb: LibUV.SignalCB = (_: Ptr[Byte], _: Int) => ()

@extern
private object LoopWaitTest:
  def emile_wait_test_install(signum: CInt): CInt = extern
  def emile_wait_test_restore(signum: CInt): CInt = extern
  def emile_wait_test_handled(): CInt = extern
  def emile_wait_test_mask(signum: CInt, block: CInt): CInt = extern
  def emile_wait_test_pending(signum: CInt): CInt = extern
