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
import scala.language.experimental.captureChecking
import scala.scalanative.unsafe.*

import boilerplate.effect.Eff
import boilerplate.effect.EffResource
import boilerplate.stream.EffStream
import cats.effect.IO
import cats.effect.std.unsafe.UnboundedQueue
import fs2.Chunk
import fs2.Stream

import emile.unsafe.Routing

/** A bounded message queue a foreign thread posts into and the owning worker's loop drains - the
  * one crossing an embedding host needs, and the only one it may use.
  *
  * Scala Native 0.5.13 lets a thread it did not create run Scala through an exported method or a
  * function-pointer callback, but emile's runtime and cats-effect are not shown to work from such a
  * thread, so a host thread crosses into emile through this queue's C post, which runs no Scala:
  * `emile_inbox_post(inbox, ptr, len)` against [[CInbox.unsafeHandle]]. The first Scala on the path
  * runs on the loop thread, after libuv has woken it. Acquired through [[CInbox$ CInbox]].
  */
opaque type CInbox = CInboxState

/** The [[CInbox]] resource and its drain surfaces. */
object CInbox:

  export CInboxSeams.*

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
  def resource(capacityBytes: Int, maxMessage: Int): EffResource[EmileError.IO, CInbox] =
    EffResource.make[EmileError.IO, CInbox](CInboxCore.acquire(capacityBytes, maxMessage))(CInboxCore.release)

  given canEqual: CanEqual[CInbox, CInbox] = CanEqual.derived

  // The inbox state behind an inbox, for the seams that lend its messages.
  private[emile] def state(inbox: CInbox): CInboxState = inbox

  extension (inbox: CInbox)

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
                  <* Routing.onOwner(inbox.poller)(CInboxCore.redrain(inbox))
              )
              .concurrently(Stream.eval[Eff.Of[EmileError.IO], Unit](CInboxCore.copyInto(inbox, queue, held, buffered)))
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

end CInbox
