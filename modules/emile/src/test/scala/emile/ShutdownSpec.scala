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

import scala.concurrent.Await
import scala.concurrent.Promise
import scala.concurrent.duration.*
import scala.scalanative.unsafe.*
import scala.scalanative.unsigned.*

import boilerplate.effect.*
import cats.effect.IO
import cats.effect.unsafe.IORuntime
import cats.effect.unsafe.IORuntimeConfig

// Covers what a runtime's shutdown leaves for a thread outside it. Shutdown abandons its fibres
// without running their finalisers, so an inbox a fibre still held is never released: the
// runtime closes it with its loop, and a host that posts afterwards is told to stop rather than
// waking a handle that has been freed.
final class ShutdownSpec extends munit.FunSuite:

  // EMILE_INBOX_CLOSED, from emile_inbox.h.
  private val Closed = 3

  test("an inbox left open when its runtime shuts down refuses a later post") {
    val runtime = joiningEveryWorker()
    val handle = Promise[Ptr[Byte]]()
    CInbox
      .resource(4096, 512)
      .use(inbox => IO(handle.success(inbox.unsafeHandle)) *> IO.never[Unit])
      .absolve
      .unsafeRunAndForget()(using runtime)
    val ring = Await.result(handle.future, 30.seconds)
    runtime.shutdown()
    assertEquals(InboxTest.emile_inbox_test_post(ring, 8.toCSize), Closed)
  }

  // Shutdown closes only the pollers of workers it joined, and the default budget of a second is
  // shared by every worker's join, so on a loaded host the inbox's loop could stay open and the row
  // would fail for a reason other than the one it covers.
  private def joiningEveryWorker(): IORuntime =
    val (compute, api, computeDown) =
      IORuntime.createWorkStealingComputeThreadPool(
        threads = 2,
        shutdownTimeout = Duration.Inf,
        pollingSystem = LibUVPollingSystem(LoopConfig.default)
      )
    val (blocking, blockingDown) = IORuntime.createDefaultBlockingExecutionContext()
    IORuntime(
      compute,
      blocking,
      compute,
      List(api),
      () =>
        computeDown()
        blockingDown()
      ,
      IORuntimeConfig()
    )
  end joiningEveryWorker

end ShutdownSpec
