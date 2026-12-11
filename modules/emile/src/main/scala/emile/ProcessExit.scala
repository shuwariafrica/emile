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

import boilerplate.nullable.*
import cats.effect.IO

import emile.unsafe.LibUVPoller
import emile.unsafe.Routing

// A managed process's status, confined to its owning loop thread: the exit watch records the status
// and completes every waiter, and the release, once it has read the status a last time, answers every
// later waiter with the arm's status for a child released before its exit was recorded. A cats-effect
// Deferred cannot be completed from a raw libuv callback (no dispatcher), so this is the bridge.
final private[emile] class ProcessExit:
  var status: ExitStatus | Null = null // scalafix:ok DisableSyntax.var, DisableSyntax.null
  var waiters: List[ExitStatus => Unit] = Nil // scalafix:ok DisableSyntax.var
  var released: ExitStatus | Null = null // scalafix:ok DisableSyntax.var, DisableSyntax.null

// Outside capture checking, as every lending seam's implementation is: the waiters are callbacks the
// loop thread holds.
private[emile] object ProcessExit:

  // Awaits the status on the owning loop thread: at once where it is recorded or the process released,
  // else through a waiter the exit watch or the release completes, removed again if the fibre cancels.
  def await(poller: LibUVPoller, exit: ProcessExit): IO[ExitStatus] =
    IO.async[ExitStatus]: cb =>
      Routing.onOwner(poller):
        val done: ExitStatus | Null = exit.status
        val after: ExitStatus | Null = exit.released
        done.option
          .orElse(after.option)
          .fold[Option[IO[Unit]]] {
            val waiter: ExitStatus => Unit = es => cb(Right(es))
            exit.waiters = waiter :: exit.waiters
            Some(Routing.onOwner(poller)(exit.waiters = exit.waiters.filterNot(_ eq waiter)))
          } { value =>
            cb(Right(value))
            None
          }

  // The exit watch's record, on the owning loop thread. After the release no watch runs, so nothing is
  // recorded then.
  def complete(exit: ProcessExit, status: ExitStatus): Unit =
    if exit.status.option.isEmpty && exit.released.option.isEmpty then
      exit.status = status
      exit.waiters.foreach(waiter => waiter(status))
      exit.waiters = Nil

  // The release, on the owning loop thread: an exit found by the release's own read is recorded as the
  // watch would have recorded it; a process released with no exit recorded answers `unrecorded` to
  // every waiter, then and after.
  def release(exit: ProcessExit, found: Option[ExitStatus], unrecorded: ExitStatus): Unit =
    found.foreach(complete(exit, _))
    if exit.status.option.isEmpty then
      exit.released = unrecorded
      exit.waiters.foreach(waiter => waiter(unrecorded))
      exit.waiters = Nil

end ProcessExit
