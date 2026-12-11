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

import scala.scalanative.libc.stdlib
import scala.scalanative.unsafe.CInt
import scala.scalanative.unsafe.Ptr
import scala.scalanative.unsigned.*

import boilerplate.EnumSet
import boilerplate.effect.Eff
import boilerplate.effect.EffResource
import boilerplate.nullable.*
import boilerplate.stream.EffStream
import cats.effect.IO
import fs2.Stream

import emile.unsafe.Callback
import emile.unsafe.LibUV
import emile.unsafe.LibUVPoller
import emile.unsafe.LiveHandle
import emile.unsafe.Poller
import emile.unsafe.Routing

/** A readiness condition on a polled file descriptor. */
enum FDEvent derives CanEqual, EnumSet.Cases:
  case Readable, Writable, Disconnect, Prioritized

/** libuv's readiness bits for [[FDEvent]]. */
object FDEvent:
  given mask: EnumSet.Mask[FDEvent] = EnumSet.Mask {
    case Readable => LibUV.UV_READABLE.toLong
    case Writable => LibUV.UV_WRITABLE.toLong
    case Disconnect => LibUV.UV_DISCONNECT.toLong
    case Prioritized => LibUV.UV_PRIORITIZED.toLong
  }

final private class FDPollState(val live: LiveHandle, val eventMask: Int, val ownedFd: Option[Int]):
  // The parked await's continuation, non-null exactly while one waits: the single-waiter guard, since a
  // concurrent await/awaits would replace this one's holder. Owner-confined - set/cleared only inside
  // Routing.onOwner and the poll callback, both on the loop thread - so a plain var with no barrier.
  var parked: (Either[Throwable, EnumSet[FDEvent]] => Unit) | Null = null // scalafix:ok DisableSyntax.var, DisableSyntax.null

/** A file-descriptor readiness watcher, backed by a libuv `uv_poll_t`. Acquired through
  * [[FDPoll$ FDPoll]]. Readiness is a single shared condition, so a watcher serves one waiter: a
  * concurrent `await` / `awaits` on the same [[FDPoll]] fails fast with
  * [[EmileError.IO.ConflictingOperation]]. Consume from one fibre.
  */
opaque type FDPoll = FDPollState

/** Resource, the one-shot and persistent readiness operations, and equality for [[FDPoll]]. */
object FDPoll:

  export FDPollPlatform.*

  given canEqual: CanEqual[FDPoll, FDPoll] = CanEqual.derived

  extension (poll: FDPoll)
    /** Completes with the readiness conditions for which the descriptor next becomes ready.
      * One-shot: polling is armed for this call and stopped when the events arrive or the effect is
      * cancelled. Using the watcher after its resource has released is a typed
      * [[EmileError.IO.AlreadyClosed]].
      */
    def await: Eff[EmileError.IO, EnumSet[FDEvent]] =
      Eff.attempt(startPoll(poll), EmileError.IO.Unexpected(_))

    /** A readiness stream holding the one handle across deliveries, rather than re-acquiring per
      * readiness - for an external descriptor watched repeatedly. The watch is disarmed between
      * elements and re-armed on the next pull, so a slow consumer cannot busy-loop the
      * level-triggered poll, while re-arming still catches a descriptor that is already ready. A
      * poll error ends the stream on the [[EmileError.IO]] channel.
      */
    def awaits: EffStream[EmileError.IO, EnumSet[FDEvent]] =
      Stream.repeatEval[Eff.Of[EmileError.IO], EnumSet[FDEvent]](poll.await)
  end extension

  private def poller(poll: FDPoll): LibUVPoller = LiveHandle.poller(poll.live)

  // Create the watcher over `fd`, `owned` deciding whether release closes the descriptor - the one path the
  // platform entry points (`FDPollPlatform.watch`, `FDPollPlatform.adopt`) come through.
  private[emile] def open(fd: Int, events: EnumSet[FDEvent], owned: Boolean): Eff[EmileError.IO, FDPoll] =
    Eff.lift:
      LibUVPollingSystem.currentPoller.flatMap(poller =>
        // The platform's admission check and uv_poll_init are ONE owner-thread step: across two, the
        // descriptor could be closed and its number reused between the check and the watch. The
        // handle is allocated only once admission has passed, so a refusal allocates nothing.
        Routing.onOwner(poller)(FDPollPlatform.admit(fd).flatMap(_ => install(poller, allocHandle(), fd, events, owned)))
      )

  // Reclaim the poll handle and, where the watcher adopted the descriptor, close it - after `uv_close` has
  // completed, so libuv is finished with the descriptor before its number can be reused.
  private[emile] def release(poll: FDPoll): IO[Unit] =
    LiveHandle
      .closeOnOwner(poll.live) { handle =>
        // A parked await's holder is released with the handle: complete it here or the fibre waits on
        // a watcher that is gone.
        poll.parked.fold(()) { cb =>
          stopPoll(poll, handle)
          cb(Left(EmileError.IO.AlreadyClosed))
        }
      }
      .flatMap(_ => FDPollPlatform.closeOwned(poll.ownedFd))

  private def install(
    poller: LibUVPoller,
    handle: Ptr[Byte],
    fd: Int,
    events: EnumSet[FDEvent],
    owned: Boolean
  ): Either[EmileError.IO, FDPoll] =
    val rc = LibUV.uv_poll_init(poller.loop, handle, fd)
    if rc != 0 then
      stdlib.free(handle)
      Left(IOMapping.fromCode(ErrorCode(rc)))
    else Right(new FDPollState(LiveHandle(poller, handle), events.mask.toInt, if owned then Some(fd) else None))

  private def startPoll(poll: FDPoll): IO[EnumSet[FDEvent]] =
    IO.async[EnumSet[FDEvent]]: cb =>
      Routing.onOwner(poller(poll)):
        LiveHandle.tryUse(poll.live, closedAsync(cb)): handle =>
          if poll.parked.option.isDefined then
            // A wait is already in flight on this watcher; a second would strand the first's callback.
            cb(Left(EmileError.IO.ConflictingOperation))
            None
          else
            poll.parked = cb
            Poller.store(poller(poll), handle, new PollHolder(poll, cb))
            val rc = LibUV.uv_poll_start(handle, poll.eventMask, pollCb)
            if rc < 0 then
              stopPoll(poll, handle)
              cb(Left(IOMapping.fromCode(ErrorCode(rc))))
              None
            else Some(Routing.onOwner(poller(poll))(LiveHandle.tryUse(poll.live, ())(handle => stopPoll(poll, handle))))

  // tryUse closed branch for the IO.async: fail the callback and register no finaliser. By-name in
  // tryUse, so it fires only when the handle is already closed.
  private def closedAsync(cb: Either[Throwable, EnumSet[FDEvent]] => Unit): Option[IO[Unit]] =
    cb(Left(EmileError.IO.AlreadyClosed))
    None

  // Both the one-shot trampoline and the cancellation finaliser run this; uv_poll_stop is idempotent.
  // Clears the parked wait so the next await may arm, and releases the handle's holder.
  private def stopPoll(state: FDPollState, handle: Ptr[Byte]): Unit =
    LibUV.uv_poll_stop(handle): Unit
    state.parked = null // scalafix:ok DisableSyntax.null
    Poller.clear(LiveHandle.poller(state.live), handle)

  // Carries the state so the trampoline's stopPoll can clear the holder and the parked wait.
  final private class PollHolder(val state: FDPollState, val cb: Either[Throwable, EnumSet[FDEvent]] => Unit) extends Callback:
    def fault(t: Throwable): Unit = cb(Left(EmileError.IO.Unexpected(t)))

  // uv_poll_t allocation: a null calloc result is OOM, surfaced by a throw.
  // scalafix:off DisableSyntax
  private def allocHandle(): Ptr[Byte] =
    val handle = stdlib.calloc(1.toCSize, LibUV.uv_handle_size(LibUV.UV_POLL))
    if handle == null then throw new OutOfMemoryError("emile: uv_poll_t allocation failed")
    else handle
  // scalafix:on DisableSyntax

  // uv_poll_cb: deliver the readiness event off the live handle libuv passed, then stop the one-shot
  // poll. Stopping before completing the callback leaves the watch disarmed between deliveries.
  private val pollCb: LibUV.PollCB = (handle: Ptr[Byte], status: CInt, events: CInt) =>
    Poller.enter(handle)(LibUV.uv_poll_stop(handle): Unit) {
      case holder: PollHolder =>
        stopPoll(holder.state, handle)
        if status < 0 then holder.cb(Left(IOMapping.fromCode(ErrorCode(status))))
        else holder.cb(Right(EnumSet[FDEvent](events.toLong)))
      case _ => LibUV.uv_poll_stop(handle): Unit
    }

end FDPoll
