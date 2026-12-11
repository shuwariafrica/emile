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
package emile.compress.brotli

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
import emile.compress.Decoding
import emile.compress.Placement

/** Streaming brotli compression. The Level-1 [[Encoder.compress]] pipe compresses a whole stream;
  * the Level-2 [[Encoder.session]] exposes the incremental context with an explicit
  * [[Encoder.Session.flush]]. Compression of valid input cannot fail, so both carry an infallible
  * channel.
  *
  * Brotli has no encoder reset: a fresh message is a fresh session. A call runs on the calling loop
  * worker when its measured cost for the work it may do is within about 100 microseconds, and on
  * emile's offload lane otherwise, a session's first call among them.
  */
object Encoder:

  /** An incremental brotli encoder bound to one native state. Drive it from a single fibre: the
    * state and its output scratch are mutable and hold no internal synchronisation.
    */
  final class Session private[brotli] (
    private[brotli] val state: Ptr[Byte],
    private[brotli] val scratch: Ptr[Byte],
    private[brotli] val placement: Placement
  ):
    // Set by the release before it frees anything; a plain flag, as one fibre drives a session.
    private[brotli] var released: Boolean = false // scalafix:ok DisableSyntax.var

    // Compresses the bytes `input` views, for the seam.
    private[brotli] def updateView(input: Slice[Read]): Eff[Nothing, Chunk[Byte]] =
      Placement.run(placement, input.length.toLong, ends = false)(Native.encode(live, scratch, input, BConst.OpProcess))

    /** Flush pending output at a byte boundary without ending the stream. */
    def flush: Eff[Nothing, Chunk[Byte]] =
      Placement.run(placement, 0L, ends = true)(Native.encode(live, scratch, Slice.of(scratch, 0), BConst.OpFlush))

    /** Finish the stream, emitting any remaining output. */
    def finish: Eff[Nothing, Chunk[Byte]] =
      Placement.run(placement, 0L, ends = true)(Native.encode(live, scratch, Slice.of(scratch, 0), BConst.OpFinish))

    // The state, for a call: a session used after its release is the program's error, and reaches no
    // freed state.
    private def live: Ptr[Byte] =
      if released then throw new IllegalStateException("emile: a brotli encoder session was used after its release") // scalafix:ok DisableSyntax.throw
      state
  end Session

  /** The [[Session]]'s update, from [[EncoderSeams]]. */
  object Session:
    export EncoderSeams.*

  /** A brotli encoder, released (freeing the native state) when the resource closes. A call after
    * the release fails as a defect.
    */
  def session(params: BrotliParams): EffResource[Nothing, Session] =
    EffResource.make[Nothing, Session](acquire(params))(release)

  /** Compress a byte stream end to end under `params`. */
  def compress(params: BrotliParams): EffPipe[Nothing, Byte, Byte] =
    input =>
      Stream
        .resource(session(params).absolve)
        .flatMap: session =>
          input.chunks.evalMap(chunk => session.updateView(chunk.toSlice)).flatMap(Stream.chunk) ++
            Stream.eval(session.finish).flatMap(Stream.chunk)

  private def acquire(params: BrotliParams): Eff[Nothing, Session] =

    IO(Native.createEncoder(params)).flatMap: state =>
      if Native.isNull(state) then IO.raiseError(CompressError.Unexpected(new IllegalStateException("brotli encoder allocation failed")))
      else IO(new Session(state, Native.scratch(), Placement.brotli(params.quality, params.lgWin)))

  // A second release does nothing.
  private def release(session: Session): Eff[Nothing, Unit] =
    IO {
      if !session.released then
        session.released = true
        brotli.BrotliEncoderDestroyInstance(session.state)
        Native.free(session.scratch)
    }
end Encoder

/** Streaming brotli decompression, enforcing the parameters' [[emile.compress.Budget Budget]] on
  * the output. The Level-1 [[Decoder.decompress]] pipe decompresses a whole stream; the Level-2
  * [[Decoder.session]] exposes the incremental context. Decompression fails with a
  * [[CompressError]] on a corrupt stream, a premature end, or a budget breach. Every decompressing
  * call runs on emile's offload lane: what it costs is what the sender of the bytes chose.
  */
object Decoder:

  /** An incremental brotli decoder bound to one native state. Drive it from a single fibre: the
    * state, its output scratch, and the running output total are mutable and unsynchronised.
    */
  final class Session private[brotli] (
    private[brotli] val state: Ptr[Byte],
    private[brotli] val scratch: Ptr[Byte],
    private[brotli] val budget: emile.compress.Budget):
    private[brotli] var total: Long = 0L // scalafix:ok DisableSyntax.var
    private[brotli] var finished: Boolean = false // scalafix:ok DisableSyntax.var
    // Set by the release before it frees anything; a plain flag, as one fibre drives a session.
    private[brotli] var released: Boolean = false // scalafix:ok DisableSyntax.var

    // Decompresses the bytes `input` views, for the seam.
    private[brotli] def updateView(input: Slice[Read]): Eff[CompressError, Chunk[Byte]] =
      Decoding.run(
        Eff.delay(
          Native.decode(live, scratch, input, budget, total, finished) match
            case Right(step) =>
              total = step.total
              finished = step.finished
              Right(step.output)
            case Left(error) => Left(error)
        )
      )

    private[brotli] def finishCheck: Eff[CompressError, Unit] =
      Eff.delay {
        val _ = live
        if finished then Right(()) else Left(CompressError.Truncated)
      }

    // The state, for a call: a session used after its release is the program's error, and reaches no
    // freed state.
    private def live: Ptr[Byte] =
      if released then throw new IllegalStateException("emile: a brotli decoder session was used after its release") // scalafix:ok DisableSyntax.throw
      state
  end Session

  /** The [[Session]]'s update, from [[DecoderSeams]]. */
  object Session:
    export DecoderSeams.*

  /** A brotli decoder, released (freeing the native state) when the resource closes. Its data is
    * one stream: a byte after its end is [[CompressError.Malformed]]. A call after the release
    * fails as a defect.
    */
  def session(params: BrotliDecodeParams): EffResource[Nothing, Session] =
    EffResource.make[Nothing, Session](acquire(params))(release)

  /** Decompress a byte stream under `params`, failing with [[CompressError.Truncated]] if it ends
    * before the brotli stream completes.
    */
  def decompress(params: BrotliDecodeParams): EffPipe[CompressError, Byte, Byte] =
    input =>
      Stream
        .resource(session(params).absolve)
        .flatMap: session =>
          input.chunks.evalMap(chunk => session.updateView(chunk.toSlice)).flatMap(Stream.chunk) ++
            Stream.exec(session.finishCheck)

  private def acquire(params: BrotliDecodeParams): Eff[Nothing, Session] =

    IO(Native.createDecoder(params.largeWindow)).flatMap: state =>
      if Native.isNull(state) then IO.raiseError(CompressError.Unexpected(new IllegalStateException("brotli decoder allocation failed")))
      else IO(new Session(state, Native.scratch(), params.budget))

  // A second release does nothing.
  private def release(session: Session): Eff[Nothing, Unit] =
    IO {
      if !session.released then
        session.released = true
        brotli.BrotliDecoderDestroyInstance(session.state)
        Native.free(session.scratch)
    }
end Decoder
