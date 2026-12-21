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

import emile.compress.CompressError
import emile.compress.Placement

/** Streaming DEFLATE compression over zlib-ng, in the [[Framing]] the parameters select. The
  * Level-1 [[Deflate.compress]] pipe compresses a whole byte stream; the Level-2
  * [[Deflate.session]] exposes the underlying incremental context for bespoke framing - notably RFC
  * 7692 permessage-deflate, which drives [[Deflate.Session.flush]] and [[Deflate.Session.reset]]
  * per message.
  *
  * Compression of valid input cannot fail, so both surfaces carry an infallible error channel. A
  * call runs on the calling loop worker when its measured cost for the work it may do is within
  * about 100 microseconds, and on emile's offload lane otherwise, a session's first call among
  * them.
  */
object Deflate:

  /** An incremental DEFLATE context bound to one zlib-ng stream. Drive it from a single fibre: the
    * native stream and its output scratch are mutable and hold no internal synchronisation.
    */
  final class Session private[zlib] (
    private[zlib] val stream: Ptr[ZngStream],
    private[zlib] val scratch: Ptr[Byte],
    private[zlib] val placement: Placement
  ):
    // Set by the release before it frees anything; a plain flag, as one fibre drives a session.
    private[zlib] var released: Boolean = false // scalafix:ok DisableSyntax.var

    // Compresses the bytes `input` views, for the seam.
    private[zlib] def updateView(input: Slice[Read]): Eff[Nothing, Chunk[Byte]] =
      Placement.run(placement, input.length.toLong, ends = false)(Native.deflate(live, scratch, input, ZConst.NoFlush))

    /** Flush pending output at a byte boundary with Z_SYNC_FLUSH; the emitted block ends with the
      * `00 00 ff ff` empty stored block RFC 7692 strips.
      */
    def flush: Eff[Nothing, Chunk[Byte]] =
      Placement.run(placement, 0L, ends = true)(Native.deflate(live, scratch, Slice.of(scratch, 0), ZConst.SyncFlush))

    /** Finish the stream with Z_FINISH, emitting the trailer and any remaining output. */
    def finish: Eff[Nothing, Chunk[Byte]] =
      Placement.run(placement, 0L, ends = true)(Native.deflate(live, scratch, Slice.of(scratch, 0), ZConst.Finish))

    /** Reset to an empty LZ77 window, so the next message compresses independently of this one -
      * the `no_context_takeover` behaviour RFC 7692 requires.
      */
    def reset: Eff[Nothing, Unit] =
      IO { val _ = zlibng.zng_deflateReset(live) }

    // The stream, for a call: a session used after its release is the program's error, and reaches no
    // freed state.
    private def live: Ptr[ZngStream] =
      if released then throw new IllegalStateException("emile: a zlib-ng deflate session was used after its release") // scalafix:ok DisableSyntax.throw
      stream
  end Session

  /** The [[Session]]'s update, from [[DeflateSeams]]. */
  object Session:
    export DeflateSeams.*

  /** A DEFLATE compression context, released (freeing the native stream) when the resource closes.
    * A call after the release fails as a defect.
    */
  def session(params: DeflateParams): EffResource[Nothing, Session] =
    EffResource.make[Nothing, Session](acquire(params))(release)

  /** Compress a byte stream end to end under `params`, closing it with Z_FINISH. */
  def compress(params: DeflateParams): EffPipe[Nothing, Byte, Byte] =
    input =>
      Stream
        .resource(session(params).absolve)
        .flatMap: session =>
          input.chunks.evalMap(chunk => session.updateView(chunk.toSlice)).flatMap(Stream.chunk) ++
            Stream.eval(session.finish).flatMap(Stream.chunk)

  private def acquire(params: DeflateParams): Eff[Nothing, Session] =

    IO(Native.create()).flatMap: stream =>
      IO(
        zlibng.zng_deflateInit2(
          stream,
          params.level,
          ZConst.Deflated,
          Framing.bits(params.framing),
          params.memLevel,
          Strategy.code(params.strategy)
        )
      )
        .flatMap: code =>
          if code == ZConst.Ok then IO(new Session(stream, Native.scratch(), Placement.deflate(params.level)))
          else
            IO(Native.freeStream(stream)) *>
              IO.raiseError(CompressError.Unexpected(new IllegalStateException(s"zlib-ng deflateInit2 failed with code $code")))

  // A second release does nothing.
  private def release(session: Session): Eff[Nothing, Unit] =
    IO {
      if !session.released then
        session.released = true
        val _ = zlibng.zng_deflateEnd(session.stream)
        Native.free(session.scratch)
        Native.freeStream(session.stream)
    }
end Deflate
