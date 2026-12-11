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
import scala.annotation.targetName
import scala.scalanative.libc.stdlib
import scala.scalanative.unsafe.*
import scala.scalanative.unsigned.*

import boilerplate.Slice
import boilerplate.effect.Eff
import boilerplate.effect.EffResource
import boilerplate.nullable.*
import boilerplate.stream.EffStream
import cats.effect.IO
import cats.effect.std.unsafe.UnboundedQueue
import fs2.Chunk
import fs2.Stream

import emile.unsafe.CallbackBridge
import emile.unsafe.LibUV
import emile.unsafe.LibUVPoller
import emile.unsafe.Routing

// What the installed drain answers about the message it was just handed: keep going, stop with the
// message still at head and the drain installed (the buffer behind it is full and a later wake
// resumes it), or stop for good - the consuming effect already completed, so the terminal error's
// type stays inside the generic `consume` that built it.
private enum DrainOutcome derives CanEqual:
  case Consumed, Deferred, Failed

final private class InboxState(val poller: LibUVPoller, val async: Ptr[Byte], val handle: Ptr[Byte]):
  // The installed drain, and with it the single-consumer guard. Owner-confined: set and read only on
  // the loop thread, so a plain var with no barrier.
  // scalafix:off DisableSyntax
  var consumer: (Slice => DrainOutcome) | Null = null
  // How the consuming effect ends when the inbox releases under it. Set and cleared with `consumer`;
  // a release with one installed completes it, since nothing else ever will.
  var terminate: (EmileError.IO => Unit) | Null = null
  // Set by release before it closes the wake handle and frees the ring: from then on no drain is
  // installed and none resumes.
  var released: Boolean = false
  // scalafix:on DisableSyntax

/** A bounded message queue a foreign thread posts into and the owning worker's loop drains - the
  * one crossing an embedding host needs, and the only one it may use.
  *
  * A thread the Scala Native runtime did not create must never execute Scala: allocation faults and
  * monitor identity aliases. So the post side is C that emile ships - `emile_inbox_post(inbox, ptr,
  * len)` against [[Inbox.unsafeHandle]] - and the first Scala on the path runs on the loop thread,
  * after libuv has woken it. Acquired through [[Inbox$ Inbox]].
  */
opaque type Inbox = InboxState

/** The [[Inbox]] resource and its drain surfaces. */
object Inbox:

  /** An inbox on the acquiring worker's loop, holding at most `capacityBytes` of queued messages
    * and refusing any single message longer than `maxMessage`.
    *
    * `capacityBytes` is a byte budget, not a message count: each message costs its own length plus
    * a four-byte header, and a message that would not fit contiguously before the ring's end costs
    * the remainder as padding too - which is why a `maxMessage` that does not fit within half the
    * capacity is refused here rather than becoming a message the ring can never accept. Release
    * closes the inbox to further posts, waits for the posts already in flight, closes the wake
    * handle, and only then frees the ring - so a host thread posting as the resource releases is
    * refused rather than left writing into freed memory.
    */
  def resource(capacityBytes: Int, maxMessage: Int): EffResource[EmileError.IO, Inbox] =
    EffResource.make[EmileError.IO, Inbox](acquire(capacityBytes, maxMessage))(release)

  given canEqual: CanEqual[Inbox, Inbox] = CanEqual.derived

  extension (inbox: Inbox)

    /** Drains posted messages on the loop thread, handing `f` a borrowed
      * [[boilerplate.Slice Slice]] over each one in post order, until the effect is cancelled.
      *
      * `f` runs inline on the worker that owns the inbox, so it must neither block - it would stall
      * that worker's I/O - nor retain its slice past returning, which points into the ring and is
      * released the moment `f` returns. A `Left(e)` is terminal: the drain stops, the error
      * surfaces, and the refused message stays in the inbox, so a later `consume` receives it
      * first; a consumer that judges a message unprocessable reports it and answers `Right(())`,
      * which is what skips it. A second concurrent `consume` or [[chunks]] fails fast with
      * [[EmileError.IO.ConflictingOperation]] rather than splitting the messages between them.
      */
    def consume[E <: Throwable](f: Slice => Either[E, Unit]): Eff[EmileError.IO | E, Unit] =
      consumeOn(inbox, f)

    /** As the refusing [[consume]], for a dispatch that cannot refuse: every message is taken, and
      * the drain ends only when the effect is cancelled or the inbox releases.
      */
    @targetName("consumeAll")
    def consume(f: Slice => Unit): Eff[EmileError.IO, Unit] =
      consumeOn[Nothing](inbox, slice => Right(f(slice)))

    /** Every posted message, copied out of the ring as its own [[fs2.Chunk Chunk]] - the
      * convenience for a consumer that must keep a message past the callback, at the cost of a copy
      * per message.
      *
      * At most `buffered` messages are held ahead of the consumer; a `buffered` below one fails the
      * stream with [[EmileError.IO.InvalidArgument]]. Once that many are waiting the drain stops
      * with the next message left in the ring, and posts are refused with `EMILE_INBOX_FULL` once
      * the ring itself fills - so `buffered` plus the inbox's capacity is the whole end-to-end
      * bound. Each take resumes the drain. Single-subscriber, as [[consume]] is. What has been
      * copied out but not yet taken belongs to the stream: ending or cancelling it discards that
      * much, where [[consume]] leaves every undelivered message in the ring - so a consumer that
      * must lose nothing across a restart drains with [[consume]].
      */
    def chunks(buffered: Int): EffStream[EmileError.IO, Chunk[Byte]] =
      if buffered < 1 then
        Stream.eval[Eff.Of[EmileError.IO], Chunk[Byte]](Eff.fail(EmileError.IO.InvalidArgument("chunks holds at least one message")))
      else
        Stream
          .eval[Eff.Of[EmileError.IO], (UnboundedQueue[IO, Chunk[Byte]], AtomicInteger)](
            UnboundedQueue[IO, Chunk[Byte]].map(queue => (queue, new AtomicInteger(0)))
          )
          .flatMap((queue, held) =>
            Stream
              // A cancelled take ends this stream, and the queue and its count with it, so the
              // pair needs no mask. Every take resumes the drain on the loop thread: a message the
              // full buffer deferred is still at the ring's head, and nothing else revisits it.
              .repeatEval[Eff.Of[EmileError.IO], Chunk[Byte]](
                queue.take.map { chunk => held.decrementAndGet(): Unit; chunk }
                  <* Routing.onOwner(inbox.poller)(redrain(inbox))
              )
              .concurrently(Stream.eval[Eff.Of[EmileError.IO], Unit](copyInto(inbox, queue, held, buffered)))
          )

    /** The pointer an embedder's C passes to `emile_inbox_post(inbox, ptr, len)`, the C-callable
      * post entry emile ships.
      *
      * `emile_inbox_post` is safe from ANY thread, including one the Scala Native runtime never
      * created or registered, and executes no Scala. It answers `EMILE_INBOX_ACCEPTED` (0), or one
      * of three refusals the host acts on differently: `EMILE_INBOX_FULL` (1) is worth retrying
      * once the loop has drained, `EMILE_INBOX_OVERSIZE` (2) never fits, and `EMILE_INBOX_CLOSED`
      * (3) means stop posting. The declarations are in `emile_inbox.h`, shipped beside the
      * implementation for the host to include. The embedder must stop posting before the inbox's
      * resource releases; the close path refuses late posts, but a host that keeps posting after
      * release holds a pointer to freed memory. A runtime that shuts down with the inbox still open
      * closes it and keeps its memory, so a post after that answers `EMILE_INBOX_CLOSED`.
      */
    def unsafeHandle: Ptr[Byte] = inbox.handle

  end extension

  // FFI: handle and inbox allocation with throw-on-OOM, the borrowed ring view, and the callback
  // reinterpretation the drain needs.
  // scalafix:off DisableSyntax

  private def acquire(capacityBytes: Int, maxMessage: Int): Eff[EmileError.IO, Inbox] =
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

  private def install(poller: LibUVPoller, capacityBytes: Int, maxMessage: Int): Either[EmileError.IO, Inbox] =
    val async = stdlib.calloc(1.toCSize, LibUV.uv_handle_size(LibUV.UV_ASYNC))
    if async == null then throw new OutOfMemoryError("emile: uv_async_t allocation failed")
    val initRc = LibUV.uv_async_init(poller.loop, async, drainCb)
    if initRc != 0 then
      stdlib.free(async)
      Left(IOMapping.fromCode(ErrorCode(initRc)))
    else
      val handle = InboxNative.emile_inbox_create(async, capacityBytes.toCSize, maxMessage.toCSize)
      if handle == null then
        LibUV.uv_close(async, freeAsyncCb)
        throw new OutOfMemoryError("emile: inbox ring allocation failed")
      val state = new InboxState(poller, async, handle)
      CallbackBridge.store(poller, async, state)
      // A runtime that shuts down with this inbox still open frees the wake handle with the rest
      // of its loop, and the host may be posting from a thread no shutdown can reach.
      poller.quiesceAtClose(async, () => InboxNative.emile_inbox_close(handle))
      Right(state)
  end install

  // Close first so a posting host thread is refused, then await the posters already inside the ring's
  // critical section, then close the wake handle, and only then free the ring: freeing before the
  // uv_close callback has run would leave libuv holding a pointer into freed memory.
  private def release(inbox: Inbox): IO[Unit] =
    Routing
      .onOwner(inbox.poller) {
        inbox.released = true
        inbox.poller.quiesced(inbox.async)
        InboxNative.emile_inbox_close(inbox.handle)
        terminate(inbox, EmileError.IO.AlreadyClosed)
      }
      .flatMap(_ => Routing.closeHandle(inbox.poller, inbox.async))
      .flatMap(_ => IO(InboxNative.emile_inbox_free(inbox.handle)))

  // asyncAttempt folds a registration-time throwable only, so it never sees - and so never mis-wraps -
  // the typed outcome the drain delivers on the same channel.
  private def consumeOn[E <: Throwable](inbox: Inbox, f: Slice => Either[E, Unit]): Eff[EmileError.IO | E, Unit] =
    installConsumer[E](
      inbox,
      cb =>
        slice =>
          val outcome: Either[EmileError.IO | E, Unit] =
            try f(slice)
            catch case t: Throwable => Left(EmileError.IO.Unexpected(t))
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
    inbox: Inbox,
    build: (Either[EmileError.IO | E, Unit] => Unit) => (Slice => DrainOutcome)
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
  private def copyInto(
    inbox: Inbox,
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
  // coalesces and N posts may collapse to one callback. A throw must not unwind through libuv's
  // frames - it would leave the loop's handle list half-walked and end the worker - so whatever
  // escapes a drain ends the consumer instead.
  private val drainCb: LibUV.AsyncCB = (async: Ptr[Byte]) =>
    try
      val state = CallbackBridge.load[InboxState](async)
      try redrain(state)
      catch case t: Throwable => terminate(state, EmileError.IO.Unexpected(t))
    catch case _: Throwable => ()

  private def redrain(state: InboxState): Unit =
    state.consumer.fold(())(consumer => drain(state, consumer))

  // Ends whatever consume is installed with `error`, leaving the slot free.
  private def terminate(state: InboxState, error: EmileError.IO): Unit =
    val parked = state.terminate
    state.consumer = null
    state.terminate = null
    parked.fold(())(end => end(error))

  // The message is released only once the consumer has accepted it: a refusal, terminal or deferred,
  // leaves it in the ring rather than silently consuming what it declined. A zero-length message is
  // a message like any other, which is why presence and length are separate answers.
  private def drain(state: InboxState, consumer: Slice => DrainOutcome): Unit =
    val out = stackalloc[Ptr[Byte]]()
    val length = stackalloc[CSize]()
    var pending = InboxNative.emile_inbox_peek(state.handle, out, length) != 0
    while pending do
      consumer(Slice.of(!out, (!length).toInt)) match
        case DrainOutcome.Consumed =>
          InboxNative.emile_inbox_advance(state.handle, !length)
          pending = InboxNative.emile_inbox_peek(state.handle, out, length) != 0
        case DrainOutcome.Deferred | DrainOutcome.Failed => pending = false

  private val freeAsyncCb: LibUV.CloseCB = (handle: Ptr[Byte]) => stdlib.free(handle)

  // scalafix:on DisableSyntax

end Inbox

// The shipped C at `resources/scala-native/emile_inbox.c`: the ring the host posts into and the
// loop drains. `emile_inbox_post` is deliberately absent here - it is the embedder's entry, called
// from C, never from Scala.
@extern private object InboxNative:
  def emile_inbox_create(async: Ptr[Byte], cap: CSize, maxMsg: CSize): Ptr[Byte] = extern
  def emile_inbox_peek(inbox: Ptr[Byte], out: Ptr[Ptr[Byte]], len: Ptr[CSize]): CInt = extern
  def emile_inbox_advance(inbox: Ptr[Byte], len: CSize): Unit = extern
  def emile_inbox_close(inbox: Ptr[Byte]): Unit = extern
  def emile_inbox_free(inbox: Ptr[Byte]): Unit = extern
