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
import scala.scalanative.libc.stdlib
import scala.scalanative.unsafe.*
import scala.scalanative.unsigned.*

import boilerplate.NativeBuffer
import boilerplate.Read
import boilerplate.Slice
import boilerplate.effect.Eff
import boilerplate.nullable.*
import cats.effect.IO
import cats.effect.std.unsafe.UnboundedQueue
import fs2.Chunk

import emile.unsafe.Buffers
import emile.unsafe.Callback
import emile.unsafe.LibUV
import emile.unsafe.LibUVPoller
import emile.unsafe.Poller
import emile.unsafe.Routing

// What the installed drain answers about the message it was just handed: keep going, stop with the
// message still at head and the drain installed (the buffer behind it is full and a later wake
// resumes it), or stop for good - the consuming effect already completed, so the terminal error's
// type stays inside the generic `consume` that built it.
private[emile] enum DrainOutcome derives CanEqual:
  case Consumed, Deferred, Failed

final private[emile] class CInboxState(
  val poller: LibUVPoller,
  val async: Ptr[Byte],
  val handle: Ptr[Byte],
  // The ring's bytes, which the host's posts write and the drain lends views of.
  val ring: NativeBuffer
) extends Callback:
  // A drain whose body threw ends the consume with the defect, as a refusal would.
  def fault(t: Throwable): Unit = CInboxCore.end(this, EmileError.IO.Unexpected(t))

  // The installed drain, and with it the single-consumer guard. Owner-confined: set and read only on
  // the loop thread, so a plain var with no barrier.
  // scalafix:off DisableSyntax
  var consumer: (Slice[Read] => DrainOutcome) | Null = null
  // How the consuming effect ends when the inbox releases under it. Set and cleared with `consumer`;
  // a release with one installed completes it, since nothing else ever will.
  var terminate: (EmileError.IO => Unit) | Null = null
  // Set by release before it closes the wake handle and frees the ring: from then on no drain is
  // installed and none resumes.
  var released: Boolean = false
  // scalafix:on DisableSyntax
end CInboxState

// CInbox's implementation, outside capture checking as every lending seam's implementation is: the
// drain it installs and the wake's callbacks are closures the loop thread holds.
private[emile] object CInboxCore:

  // FFI: handle and inbox allocation with throw-on-OOM, and the lent ring view.
  // scalafix:off DisableSyntax

  private[emile] def acquire(capacityBytes: Int, maxMessage: Int): Eff[EmileError.IO, CInboxState] =
    validate(capacityBytes, maxMessage) match
      case Some(detail) => Eff.fail(EmileError.IO.InvalidArgument(detail))
      case None =>
        Eff.lift:
          for
            poller <- LibUVPollingSystem.currentPoller
            result <- Routing.onOwner(poller)(install(poller, capacityBytes, maxMessage))
          yield result

  // The ring's own four-byte length prefix (emile_inbox.c), which every message pays on top of its
  // bytes.
  private inline val MessageHeader = 4

  private def validate(capacityBytes: Int, maxMessage: Int): Option[String] =
    if capacityBytes <= 0 then Some("an inbox capacity must be a positive number of bytes")
    else if maxMessage < 0 then Some("an inbox maximum message length cannot be negative")
    else if MessageHeader + maxMessage > capacityBytes / 2 then
      Some(
        "a message of maxMessage bytes must fit in half the capacity: the ring pads on wrap, so a larger message can be refused on an empty ring"
      )
    else None

  private def install(poller: LibUVPoller, capacityBytes: Int, maxMessage: Int): Either[EmileError.IO, CInboxState] =
    val async = stdlib.calloc(1.toCSize, LibUV.uv_handle_size(LibUV.UV_ASYNC))
    if async == null then throw new OutOfMemoryError("emile: uv_async_t allocation failed")
    val initRc = LibUV.uv_async_init(poller.loop, async, drainCb)
    if initRc != 0 then
      stdlib.free(async)
      Left(IOMapping.fromCode(ErrorCode(initRc)))
    else
      // Never grown, so its address holds for the ring's life.
      val ring = Buffers.allocate(capacityBytes)
      val handle = InboxNative.emile_inbox_create(async, Buffers.address(ring, capacityBytes), capacityBytes.toCSize, maxMessage.toCSize)
      if handle == null then
        LibUV.uv_close(async, freeAsyncCb)
        ring.free()
        throw new OutOfMemoryError("emile: inbox allocation failed")
      val state = new CInboxState(poller, async, handle, ring)
      Poller.store(poller, async, state)
      // A runtime that shuts down with this inbox still open frees the wake handle with the rest
      // of its loop, and the host may be posting from a thread no shutdown can reach.
      poller.quiesceAtClose(async, () => InboxNative.emile_inbox_close(handle))
      Right(state)
    end if
  end install

  // Close first so a posting host thread is refused, then await the posters already inside the ring's
  // critical section, then close the wake handle, and only then free the ring: freeing before the
  // uv_close callback has run would leave libuv holding a pointer into freed memory.
  private[emile] def release(inbox: CInboxState): IO[Unit] =
    Routing
      .onOwner(inbox.poller) {
        inbox.released = true
        inbox.poller.quiesced(inbox.async)
        InboxNative.emile_inbox_close(inbox.handle)
        terminate(inbox, EmileError.IO.AlreadyClosed)
      }
      .flatMap(_ => Routing.closeHandle(inbox.poller, inbox.async))
      .flatMap(_ => IO { InboxNative.emile_inbox_free(inbox.handle); inbox.ring.free() })

  // asyncAttempt folds a registration-time throwable only, so it never sees - and so never mis-wraps -
  // the typed outcome the drain delivers on the same channel.
  private[emile] def consumeOn[E <: Throwable](inbox: CInboxState, f: Slice[Read] => Either[E, Unit]): Eff[EmileError.IO | E, Unit] =
    installConsumer[E](
      inbox,
      cb =>
        slice =>
          // The program's function: its own throw fails the consume, as the boundary would.
          val outcome: Either[EmileError.IO | E, Unit] =
            try f(slice)
            catch case scala.util.control.NonFatal(t) => Left(EmileError.IO.Unexpected(t))
          outcome match
            case Right(()) => DrainOutcome.Consumed
            case left =>
              inbox.consumer = null
              inbox.terminate = null
              cb(left)
              DrainOutcome.Failed
    )

  // The single-consumer installation both drain surfaces share. `build` receives the callback that
  // completes the consuming effect, so a drain that ends terminally reports through it before
  // answering Failed.
  private def installConsumer[E <: Throwable](
    inbox: CInboxState,
    build: (Either[EmileError.IO | E, Unit] => Unit) => (Slice[Read] => DrainOutcome)
  ): Eff[EmileError.IO | E, Unit] =
    Eff.asyncAttempt[EmileError.IO | E, Unit](EmileError.IO.Unexpected(_)) { cb =>
      Routing.onOwner(inbox.poller):
        if inbox.released then
          cb(Left(EmileError.IO.AlreadyClosed))
          Option.empty[IO[Unit]]
        else
          inbox.consumer.fold {
            val installed = build(cb)
            inbox.consumer = installed
            inbox.terminate = error => cb(Left(error))
            // Whatever the host posted before this drain was installed is already in the ring, so a
            // wake is requested now rather than waiting for the next post.
            LibUV.uv_async_send(inbox.async): Unit
            // Only its own: a drain that ended on a terminal Left has already left the slot, and
            // another consume may hold it by the time this runs.
            Some(Routing.onOwner(inbox.poller) {
              if inbox.consumer.fold(false)(_ eq installed) then
                inbox.consumer = null
                inbox.terminate = null
            })
          } { _ =>
            cb(Left(EmileError.IO.ConflictingOperation))
            Option.empty[IO[Unit]]
          }
    }

  // The bound is counted rather than delegated to a bounded queue: cats-effect's unsafe bounded
  // queue is a ring of at least two slots, and `chunks(1)` - hold nothing beyond the message in
  // hand - is a reasonable thing to ask for.
  private[emile] def copyInto(
    inbox: CInboxState,
    queue: UnboundedQueue[IO, Chunk[Byte]],
    held: AtomicInteger,
    buffered: Int
  ): Eff[EmileError.IO, Unit] =
    installConsumer[Nothing](
      inbox,
      _ =>
        slice =>
          if held.get() >= buffered then DrainOutcome.Deferred
          else
            held.incrementAndGet(): Unit
            queue.unsafeOffer(Chunk.array(slice.toArray))
            DrainOutcome.Consumed
    )

  // uv_async_cb on the loop thread: drain every queued message per wake, since uv_async_send
  // coalesces and N posts may collapse to one callback. The drain runs the program's function, so
  // with the pass's SIGPIPE span suspended; a throw ends the consumer, through the holder's fault.
  private val drainCb: LibUV.AsyncCB = (async: Ptr[Byte]) =>
    Poller.enterUser(async)(()) {
      case state: CInboxState => redrain(state)
      case _ => ()
    }

  private[emile] def redrain(state: CInboxState): Unit =
    state.consumer.fold(())(consumer => drain(state, consumer))

  // Ends whatever consume is installed with `error`, leaving the slot free.
  private[emile] def end(state: CInboxState, error: EmileError.IO): Unit = terminate(state, error)

  private def terminate(state: CInboxState, error: EmileError.IO): Unit =
    val parked = state.terminate
    state.consumer = null
    state.terminate = null
    parked.fold(())(end => end(error))

  // The message is released only once the consumer has accepted it: a refusal, terminal or deferred,
  // leaves it in the ring rather than silently consuming what it declined. A zero-length message is
  // a message like any other, which is why presence and length are separate answers.
  private def drain(state: CInboxState, consumer: Slice[Read] => DrainOutcome): Unit =
    val out = stackalloc[Ptr[Byte]]()
    val length = stackalloc[CSize]()
    var pending = InboxNative.emile_inbox_peek(state.handle, out, length) != 0
    while pending do
      Buffers.lendAt(state.ring, !out, (!length).toInt)(consumer) match
        case DrainOutcome.Consumed =>
          InboxNative.emile_inbox_advance(state.handle, !length)
          pending = InboxNative.emile_inbox_peek(state.handle, out, length) != 0
        case DrainOutcome.Deferred | DrainOutcome.Failed => pending = false

  private val freeAsyncCb: LibUV.CloseCB = Routing.freeHandleCb

  // scalafix:on DisableSyntax

end CInboxCore

// The shipped C at `resources/scala-native/emile_inbox.c`: the ring the host posts into and the
// loop drains. `emile_inbox_post` is deliberately absent here - it is the embedder's entry, called
// from C, never from Scala.
@extern private object InboxNative:
  def emile_inbox_create(async: Ptr[Byte], data: Ptr[Byte], cap: CSize, maxMsg: CSize): Ptr[Byte] = extern
  def emile_inbox_peek(inbox: Ptr[Byte], out: Ptr[Ptr[Byte]], len: Ptr[CSize]): CInt = extern
  def emile_inbox_advance(inbox: Ptr[Byte], len: CSize): Unit = extern
  def emile_inbox_close(inbox: Ptr[Byte]): Unit = extern
  def emile_inbox_free(inbox: Ptr[Byte]): Unit = extern
