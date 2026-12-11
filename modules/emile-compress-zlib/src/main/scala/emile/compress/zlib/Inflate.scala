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
package emile.compress.zlib

import scala.language.experimental.captureChecking
import scala.scalanative.unsafe.*

import boilerplate.Read
import boilerplate.Slice
import boilerplate.effect.Eff
import boilerplate.effect.EffResource
import boilerplate.stream.EffPipe
import boilerplate.stream.toSlice
import cats.effect.IO
import fs2.Chunk
import fs2.Stream

import emile.compress.Budget
import emile.compress.CompressError
import emile.compress.Decoding

/** Streaming DEFLATE decompression over zlib-ng, expecting the [[Framing]] the parameters name and
  * enforcing their [[Budget]] on the output. The Level-1 [[Inflate.decompress]] pipe decompresses a
  * whole stream; the Level-2 [[Inflate.session]] exposes the incremental context that RFC 7692
  * permessage-deflate drives with [[Inflate.Session.reset]] per message.
  *
  * Decompression fails with a [[CompressError]] on a corrupt stream, a premature end, or a budget
  * breach. Every decompressing call runs on emile's offload lane: what it costs is what the sender
  * of the bytes chose.
  */
object Inflate:

  /** An incremental inflate context bound to one zlib-ng stream. Drive it from a single fibre: the
    * native stream, its output scratch, and the running output total are mutable and
    * unsynchronised.
    */
  final class Session private[zlib] (
    private[zlib] val stream: Ptr[ZngStream],
    private[zlib] val scratch: Ptr[Byte],
    private[zlib] val window: Ptr[Byte],
    private[zlib] val ending: Ending,
    private[zlib] val budget: Budget
  ):
    private[zlib] var total: Long = 0L // scalafix:ok DisableSyntax.var
    private[zlib] var place: InflatePlace = InflatePlace.start // scalafix:ok DisableSyntax.var
    // Set by the release before it frees anything; a plain flag, as one fibre drives a session.
    private[zlib] var released: Boolean = false // scalafix:ok DisableSyntax.var

    // Decompresses the bytes `input` views, for the seam.
    private[zlib] def updateView(input: Slice[Read]): Eff[CompressError, Chunk[Byte]] =
      Decoding.run(
        Eff.delay(
          Native.inflate(live, scratch, window, ending, input, budget, total, place) match
            case Right(step) =>
              total = step.total
              place = step.place
              Right(step.output)
            case Left(error) => Left(error)
        )
      )

    /** Reset to an empty LZ77 window and clear the budget tally, so the next message decompresses
      * independently - the `no_context_takeover` behaviour RFC 7692 requires.
      */
    def reset: Eff[Nothing, Unit] =
      IO {
        val _ = zlibng.zng_inflateReset(live)
        total = 0L
        place = InflatePlace.start
      }

    // Fails with Truncated when the pipe's input ended inside a member or stream, or held none.
    private[zlib] def finishCheck: Eff[CompressError, Unit] =
      Eff.delay {
        val _ = live
        if ending == Ending.Continues || (place.atBoundary && place.completed > 0) then Right(()) else Left(CompressError.Truncated)
      }

    // The stream, for a call: a session used after its release is the program's error, and reaches no
    // freed state.
    private def live: Ptr[ZngStream] =
      if released then throw new IllegalStateException("emile: a zlib-ng inflate session was used after its release") // scalafix:ok DisableSyntax.throw
      stream
  end Session

  /** The [[Session]]'s update, from [[InflateSeams]]. */
  object Session:
    export InflateSeams.*

  /** An inflate context, released (freeing the native stream) when the resource closes. Over
    * [[Framing.Gzip]] it decodes a series of members, zero padding between them skipped; over
    * [[Framing.Zlib]] one stream, data after it [[CompressError.Malformed]]; over a [[Framing.Raw]]
    * it goes on after a final block over the same window, as RFC 7692's messages do. A call after
    * the release fails as a defect.
    */
  def session(params: InflateParams): EffResource[Nothing, Session] =
    EffResource.make[Nothing, Session](acquire(params, endingOf(params.framing, raw = Ending.Continues)))(release)

  /** Decompress a byte stream under `params`: a gzip stream's members in turn, past zero padding
    * between them; any other framing's one stream, data after it [[CompressError.Malformed]]. Fails
    * with [[CompressError.Truncated]] if it ends inside a member or stream, or holds none.
    */
  def decompress(params: InflateParams): EffPipe[CompressError, Byte, Byte] =
    input =>
      Stream
        .resource(EffResource.make[Nothing, Session](acquire(params, endingOf(params.framing, raw = Ending.One)))(release).absolve)
        .flatMap: session =>
          input.chunks.evalMap(chunk => session.updateView(chunk.toSlice)).flatMap(Stream.chunk) ++
            Stream.exec(session.finishCheck)

  private def endingOf(framing: Framing, raw: Ending): Ending = framing match
    case Framing.Gzip => Ending.Members
    case Framing.Zlib => Ending.One
    case _: Framing.Raw => raw

  private def acquire(params: InflateParams, ending: Ending): Eff[Nothing, Session] =

    IO(Native.create()).flatMap: stream =>
      IO(zlibng.zng_inflateInit2(stream, Framing.bits(params.framing)))
        .flatMap: code =>
          if code == ZConst.Ok then
            IO(
              new Session(
                stream,
                Native.scratch(),
                if ending == Ending.Continues then Native.window() else Native.none,
                ending,
                params.budget
              )
            )
          else
            IO(Native.freeStream(stream)) *>
              IO.raiseError(CompressError.Unexpected(new IllegalStateException(s"zlib-ng inflateInit2 failed with code $code")))

  // A second release does nothing.
  private def release(session: Session): Eff[Nothing, Unit] =
    IO {
      if !session.released then
        session.released = true
        val _ = zlibng.zng_inflateEnd(session.stream)
        Native.free(session.scratch)
        if session.ending == Ending.Continues then Native.free(session.window)
        Native.freeStream(session.stream)
    }
end Inflate
