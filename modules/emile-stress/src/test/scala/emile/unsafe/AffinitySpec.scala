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

import cats.effect.IO
import cats.syntax.all.*

import emile.LibUVPollingSystem

// Covers the `Routing.onOwner` contract without asking how ownership is decided: every thunk
// routed to one poller runs on that poller's loop thread, so no two of them ever overlap.
final class AffinitySpec extends StressSuite:

  // Large enough that the minimum auto-cede thresholds fire repeatedly and worker local queues stay
  // busy, so a thunk rescheduled between its ownership check and its run would surface.
  private val operations = 20000

  test("thunks routed to one loop never overlap under concurrent load") {
    LibUVPollingSystem.currentPoller.flatMap: poller =>
      val loop = new Exclusive
      List.range(0, operations).parTraverse_(_ => Routing.onOwner(poller)(loop.enter())) *>
        IO(assertEquals(loop.overlaps, 0))
  }

  // A blocking region hands the worker's poller to a replacement thread while the fibre carries on
  // on the retiree, and the retiree later returns as another worker: neither may still be taken
  // for the loop's driver.
  test("thunks routed to one loop never overlap across blocking hand-offs") {
    LibUVPollingSystem.currentPoller.flatMap: poller =>
      val loop = new Exclusive
      val step =
        IO.blocking(()) *> Routing.onOwner(poller)(loop.enter()) *> IO.cede *> Routing.onOwner(poller)(loop.enter())
      List.fill(64)(step.replicateA_(300)).parSequence_ *> IO(assertEquals(loop.overlaps, 0))
  }

end AffinitySpec

// A loop thread's exclusivity as a routed thunk sees it: each entry holds a flag for a few
// microseconds, and a second thread arriving meanwhile is an overlap.
final private class Exclusive:
  private val held = new AtomicBoolean(false)
  private val collisions = new AtomicInteger(0)
  private val work = new AtomicInteger(0)

  def overlaps: Int = collisions.get()

  def enter(): Unit =
    if !held.compareAndSet(false, true) then collisions.incrementAndGet(): Unit
    else
      // scalafix:off DisableSyntax
      var spins = 0
      while spins < 2000 do
        work.incrementAndGet(): Unit
        spins += 1
      // scalafix:on DisableSyntax
      held.set(false)
end Exclusive
