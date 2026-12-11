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
package emile.compress.zstd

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
import emile.compress.Placement

/** Streaming zstd compression. The Level-1 [[Encoder.compress]] pipe compresses a whole stream; the
  * Level-2 [[Encoder.session]] exposes the incremental context with an explicit
  * [[Encoder.Session.flush]] and [[Encoder.Session.reset]]. Compression of valid input cannot fail,
  * so both carry an infallible channel. A call runs on the calling loop worker when its measured
  * cost for the work it may do is within about 100 microseconds, and on emile's offload lane
  * otherwise, a session's first call among them.
  */
object Encoder:

  /** An incremental zstd encoder bound to one ZSTD_CStream. Drive it from a single fibre: the
    * context and its output scratch are mutable and hold no internal synchronisation.
    */
  final class Session private[zstd] (
    private[zstd] val cctx: Ptr[Byte],
    private[zstd] val scratch: Ptr[Byte],
    private[zstd] val placement: Placement
  ):

    // Compresses the bytes `input` views, for the seam.
    private[zstd] def updateView(input: Slice[Read]): Eff[Nothing, Chunk[Byte]] =
      Placement.run(placement, input.length.toLong, ends = false)(Native.encode(cctx, scratch, input, ZConst.EContinue))

    /** Flush pending output without ending the frame. */
    def flush: Eff[Nothing, Chunk[Byte]] =
      Placement.run(placement, 0L, ends = true)(Native.encode(cctx, scratch, Slice.of(scratch, 0), ZConst.EFlush))

    /** Finish the frame, emitting any remaining output. */
    def finish: Eff[Nothing, Chunk[Byte]] =
      Placement.run(placement, 0L, ends = true)(Native.encode(cctx, scratch, Slice.of(scratch, 0), ZConst.EEnd))

    /** Reset the session, so the next input starts a fresh frame independent of this one. */
    def reset: Eff[Nothing, Unit] =
      IO { val _ = zstd.ZSTD_CCtx_reset(cctx, ZConst.ResetSessionOnly) }
  end Session

  /** The [[Session]]'s update, from [[EncoderSeams]]. */
  object Session:
    export EncoderSeams.*

  /** A zstd encoder, released (freeing the context) when the resource closes. */
  def session(params: ZstdParams): EffResource[Nothing, Session] =
    EffResource.make[Nothing, Session](acquire(params))(release)

  /** Compress a byte stream end to end under `params`, closing the frame. */
  def compress(params: ZstdParams): EffPipe[Nothing, Byte, Byte] =
    input =>
      Stream
        .resource(session(params).absolve)
        .flatMap: session =>
          input.chunks.evalMap(chunk => session.updateView(chunk.toSlice)).flatMap(Stream.chunk) ++
            Stream.eval(session.finish).flatMap(Stream.chunk)

  private def acquire(params: ZstdParams): Eff[Nothing, Session] =

    IO(Native.createEncoder(params.level)).flatMap: cctx =>
      if Native.isNull(cctx) then IO.raiseError(CompressError.Unexpected(new IllegalStateException("zstd CStream allocation failed")))
      else IO(new Session(cctx, Native.scratch(), Placement.zstd(params.level)))

  private def release(session: Session): Eff[Nothing, Unit] =
    IO {
      val _ = zstd.ZSTD_freeCStream(session.cctx)
      Native.free(session.scratch)
    }
end Encoder

/** Streaming zstd decompression, enforcing the parameters' [[Budget]] on the output and the
  * `windowLogMax` memory cap on the frame. The Level-1 [[Decoder.decompress]] pipe decompresses a
  * whole stream; the Level-2 [[Decoder.session]] exposes the incremental context. Decompression
  * fails with a [[CompressError]] on a corrupt or over-large-window stream, a premature end, or a
  * budget breach. Every decompressing call runs on emile's offload lane: what it costs is what the
  * sender of the bytes chose.
  */
object Decoder:

  /** An incremental zstd decoder bound to one ZSTD_DStream. Drive it from a single fibre: the
    * context, its output scratch, and the running output total are mutable and unsynchronised.
    */
  final class Session private[zstd] (
    private[zstd] val dctx: Ptr[Byte],
    private[zstd] val scratch: Ptr[Byte],
    private[zstd] val budget: Budget):
    private[zstd] var total: Long = 0L // scalafix:ok DisableSyntax.var
    private[zstd] var finished: Boolean = false // scalafix:ok DisableSyntax.var

    // Decompresses the bytes `input` views, for the seam.
    private[zstd] def updateView(input: Slice[Read]): Eff[CompressError, Chunk[Byte]] =
      Decoding.run(
        Eff.delay(
          Native.decode(dctx, scratch, input, budget, total) match
            case Right(step) =>
              total = step.total
              finished = step.finished
              Right(step.output)
            case Left(error) => Left(error)
        )
      )

    /** Reset the session, so the next input decodes a fresh frame independent of this one. */
    def reset: Eff[Nothing, Unit] =
      IO {
        val _ = zstd.ZSTD_DCtx_reset(dctx, ZConst.ResetSessionOnly)
        total = 0L
        finished = false
      }

    private[zstd] def finishCheck: Eff[CompressError, Unit] =
      Eff.delay(if finished then Right(()) else Left(CompressError.Truncated))
  end Session

  /** The [[Session]]'s update, from [[DecoderSeams]]. */
  object Session:
    export DecoderSeams.*

  /** A zstd decoder, released (freeing the context) when the resource closes. */
  def session(params: ZstdDecodeParams): EffResource[Nothing, Session] =
    EffResource.make[Nothing, Session](acquire(params))(release)

  /** Decompress a byte stream under `params`, failing with [[CompressError.Truncated]] if it ends
    * before the frame completes.
    */
  def decompress(params: ZstdDecodeParams): EffPipe[CompressError, Byte, Byte] =
    input =>
      Stream
        .resource(session(params).absolve)
        .flatMap: session =>
          input.chunks.evalMap(chunk => session.updateView(chunk.toSlice)).flatMap(Stream.chunk) ++
            Stream.exec(session.finishCheck)

  private def acquire(params: ZstdDecodeParams): Eff[Nothing, Session] =

    IO(Native.createDecoder(params.windowLogMax)).flatMap: dctx =>
      if Native.isNull(dctx) then IO.raiseError(CompressError.Unexpected(new IllegalStateException("zstd DStream allocation failed")))
      else IO(new Session(dctx, Native.scratch(), params.budget))

  private def release(session: Session): Eff[Nothing, Unit] =
    IO {
      val _ = zstd.ZSTD_freeDStream(session.dctx)
      Native.free(session.scratch)
    }
end Decoder
