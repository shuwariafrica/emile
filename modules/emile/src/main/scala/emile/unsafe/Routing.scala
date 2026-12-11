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

import scala.scalanative.libc.stdlib
import scala.scalanative.unsafe.Ptr
import scala.util.control.NonFatal

import cats.effect.IO

import emile.EmileError

// Worker-affinity routing: runs a thunk on the libuv loop thread that owns a `LibUVPoller`, with a
// cancellation finaliser on the cross-thread path.
private[emile] object Routing:

  // Run `thunk` on the thread that owns `poller`'s loop.
  //
  // The ownership check and the fast-path run of `thunk` occupy a single `IO.delay` node by design:
  // cats-effect can auto-cede between nodes and a stealing worker would otherwise run `thunk` - an off-thread
  // libuv call, i.e. a native data race on the loop. A rescheduled node re-runs and re-checks ownership
  // wholesale, so the guarantee survives work-stealing. Off the owner the node yields `Foreign` and the call
  // is submitted to the loop thread, with a finaliser that removes the still-queued runnable on cancellation.
  def onOwner[A](poller: LibUVPoller)(thunk: => A): IO[A] =
    IO.delay {
      // Fast path on the owner: only NonFatal is captured; a fatal throw propagates to cats-effect's
      // fatal handler. One ADT object, not a nested Either, on this per-op hot path.
      if poller.isOwnerThread then
        try Routed.Ran(thunk)
        catch case NonFatal(t) => Routed.Threw(t)
      else Routed.Foreign
    }.flatMap {
      case Routed.Ran(value) => IO.pure(value)
      case Routed.Threw(error) => IO.raiseError(error)
      case _ => // Foreign: the thunk was not run; submit it to the loop thread.
        IO.async[A]: cb =>
          IO.delay:
            val runnable: Runnable = () => cb(runOffOwner(thunk))
            if poller.submit(runnable) then Some(IO.delay { poller.remove(runnable): Unit; () })
            else
              cb(Left(EmileError.IO.AlreadyClosed))
              None
    }

  // The ownership-check outcome carried in the single fast-path node: the owner ran the thunk (a value
  // or a NonFatal throw), or the caller is off-owner and the thunk was not run.
  private enum Routed[+A]:
    case Ran(value: A)
    case Threw(error: Throwable)
    case Foreign

  // Cross-thread path from the submitted runnable: captures every throwable so the IO.async callback
  // always fires - a fatal escaping here is swallowed by the poller's taskDrainCb, hanging the fibre
  // on a callback that never completes.
  private def runOffOwner[A](thunk: => A): Either[Throwable, A] =
    try Right(thunk)
    catch case t: Throwable => Left(t)

  // Close `handle` on `poller`'s loop thread, completing once libuv's close callback has fired and freed the
  // handle's C memory - the canonical release step for a libuv handle. Any holder still in the handle's data
  // slot is released first, so a callback libuv runs before the close finds nothing.
  def closeHandle(poller: LibUVPoller, handle: Ptr[Byte]): IO[Unit] =
    IO.async[Unit]: cb =>
      onOwner(poller):
        Poller.clear(poller, handle)
        Poller.store(poller, handle, new CloseCompletion(cb))
        LibUV.uv_close(handle, closeHandleCb)
        None

  // The continuation a handle's close completes once the handle is freed. Shared with an abortive
  // `uv_tcp_close_reset`, which frees through the same `closeHandleCb`.
  final private[emile] class CloseCompletion(val cb: Either[Throwable, Unit] => Unit) extends Callback:
    def fault(t: Throwable): Unit = cb(Left(EmileError.IO.Unexpected(t)))

  // The `uv_close` callback shared by `closeHandle` and an abortive `uv_tcp_close_reset`: it frees the
  // handle exactly once, then completes the stored `CloseCompletion`.
  private[emile] val closeHandleCb: LibUV.CloseCB = (handle: Ptr[Byte]) =>
    Poller.enterFinal(handle)(stdlib.free(handle)) {
      case completion: CloseCompletion => completion.cb(Right(()))
      case _ => ()
    }

  // The close callback of a handle with no completion to run: frees it exactly once, releasing any
  // holder still in its data slot.
  private[emile] val freeHandleCb: LibUV.CloseCB = (handle: Ptr[Byte]) => Poller.enterFinal(handle)(stdlib.free(handle))(_ => ())

end Routing
