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

import java.nio.file.Path
import scala.language.experimental.captureChecking
import scala.scalanative.libc.stdlib
import scala.scalanative.unsafe.*
import scala.scalanative.unsigned.*

import boilerplate.NativeBuffer
import boilerplate.Read
import boilerplate.Slice
import boilerplate.effect.Eff
import boilerplate.effect.EffResource
import boilerplate.stream.EffPipe
import boilerplate.stream.EffStream
import boilerplate.stream.toSlice
import cats.effect.IO
import fs2.Chunk
import fs2.Stream

import emile.unsafe.Buffers
import emile.unsafe.Finish
import emile.unsafe.HandOver
import emile.unsafe.InFlight
import emile.unsafe.LibUV
import emile.unsafe.LibUVPoller
import emile.unsafe.Poller
import emile.unsafe.RequestCompletion
import emile.unsafe.Routing

final private class OpenFileState(val file: Int, val poller: LibUVPoller):
  // Every request on the descriptor counts here until its final callback, and the release closes the
  // descriptor only once none is in flight, so no request reaches a closed or reused number.
  val requests: InFlight = new InFlight

/** A file open through libuv, backed by a `uv_file` descriptor. Acquired through
  * [[OpenFile$ OpenFile]]; whether it may be read, written, or both follows the [[OpenMode]] it was
  * opened with. After the resource releases, every operation fails with
  * [[EmileError.IO.AlreadyClosed]]. The release closes the descriptor once no operation is in
  * flight on it: one a worker has begun runs to its end, and the descriptor stays open until it
  * returns.
  */
opaque type OpenFile = OpenFileState

/** Resource, read and write operations, metadata, and equality for [[OpenFile]]. Every file
  * operation runs on libuv's process-wide worker threadpool - shared with [[DNS$ DNS]] resolution
  * across every loop, four threads by default - so set `UV_THREADPOOL_SIZE` in the environment
  * before startup when concurrent file I/O saturates it.
  */
object OpenFile:

  export OpenFilePlatform.*
  export OpenFileSeams.*

  /** Opens `path` read-only; the file must already exist. The descriptor is closed when the
    * resource releases, and while open the same file may serve repeated reads.
    */
  def open(path: Path): EffResource[EmileError.IO, OpenFile] =
    openWith(path, LibUV.UV_FS_O_RDONLY, 0)

  /** Opens `path` per `mode`, creating it with permission `0644` where the mode creates. */
  def open(path: Path, mode: OpenMode): EffResource[EmileError.IO, OpenFile] =
    openWith(path, OpenMode.flags(mode), DefaultCreatePermissions)

  // Open `path` with a raw libuv flag word and mode - the seam the platform's own `open` overload reaches,
  // since the permission word is a platform concept.
  private[emile] def openWith(path: Path, flags: Int, permissions: Int): EffResource[EmileError.IO, OpenFile] =
    EffResource.makeFull[EmileError.IO, OpenFile] { poll =>
      LibUVPollingSystem.currentPoller
        .flatMap: poller =>
          // poll wraps only the open's async, and nothing but error handling stands between it and the
          // adoption, so a descriptor the fibre receives reaches the resource; one it never receives is
          // closed by the open's hand-over.
          poll(Eff.attempt(openFile(poller, path, flags, permissions), EmileError.IO.Unexpected(_)).absolve)
            .map(new OpenFileState(_, poller))
    }(release)

  given canEqual: CanEqual[OpenFile, OpenFile] = CanEqual.derived

  /** Read-chunk size for [[reads]]. */
  inline val DefaultReadSize = 65536

  // The permission a two-argument create-mode open uses (0644 octal): owner read/write, others read.
  private inline val DefaultCreatePermissions = 0x1a4

  extension (file: OpenFile)
    /** The file's size in bytes. */
    def size: Eff[EmileError.IO, Long] =
      Eff.attempt(statSize(file), EmileError.IO.Unexpected(_))

    /** Read up to `maxBytes` from the current position, advancing it; `None` at end of file. */
    def read(maxBytes: Int): Eff[EmileError.IO, Option[Chunk[Byte]]] =
      readOnce(file, maxBytes)

    /** The file's bytes from the current position as a stream - the backpressure-correct large-body
      * source for `file.reads.through(socket.writes)`.
      */
    def reads: EffStream[EmileError.IO, Byte] =
      Stream.resource(readsResource(file).absolve).flatMap(state => Stream.repeatEval(readsRead(state))).unNoneTerminate.unchunks

    /** A sink writing every byte the source emits at the current position, chunk by chunk - the
      * append-a-record shape for a file logger over `stream.through(file.writes)`.
      */
    def writes: EffPipe[EmileError.IO, Byte, Nothing] =
      _.chunks.foreach(chunk => writeChunkAt(file, chunk))

    /** Truncates or extends the file to `size` bytes (`ftruncate`); an extension reads back as
      * zeros.
      */
    def truncate(size: Long): Eff[EmileError.IO, Unit] =
      fsUnit(file)(req => LibUV.uv_fs_ftruncate(file.poller.loop, req, file.file, size, fsDeliveryCb))

    /** Flushes buffered data and metadata to the storage device (`fsync`). */
    def sync: Eff[EmileError.IO, Unit] =
      fsUnit(file)(req => LibUV.uv_fs_fsync(file.poller.loop, req, file.file, fsDeliveryCb))

    /** Flushes buffered data - but not size-unchanged metadata - to the storage device
      * (`fdatasync`).
      */
    def datasync: Eff[EmileError.IO, Unit] =
      fsUnit(file)(req => LibUV.uv_fs_fdatasync(file.poller.loop, req, file.file, fsDeliveryCb))

    /** The file's full [[FileStatus]] (`fstat`). */
    def stat: Eff[EmileError.IO, FileStatus] =
      Eff.attempt(
        fsRequest(file, noBuffer, lent = false)(req => LibUV.uv_fs_fstat(file.poller.loop, req, file.file, fsDeliveryCb))(statusResult),
        EmileError.IO.Unexpected(_)
      )

    /** Sets the file's access and modification times, each to the nanosecond, as
      * [[FS$ FS]].setTimes sets a path's.
      */
    def setTimes(atime: SetTime, mtime: SetTime): Eff[EmileError.IO, Unit] =
      FSPlatform.setTimesOf(IO.pure(file.poller), Right(file), atime, mtime)
  end extension

  // Adopts an already-open descriptor (from mkstemp) into an OpenFile on `poller`; closed through the
  // shared release. The file supports the operations its underlying open flags allow.
  private[emile] def fromDescriptor(poller: LibUVPoller, fd: Int): OpenFile = new OpenFileState(fd, poller)

  private[emile] def close(file: OpenFile): IO[Unit] = release(file)

  // Writes every byte `slice` views, at `offset` (-1: the current position), for the seams.
  private[emile] def writeView(file: OpenFile, slice: Slice[Read], offset: Long): Eff[EmileError.IO, Unit] =
    Eff.attempt(writeAll(file, slice, offset, lent = true), EmileError.IO.Unexpected(_))

  // Counts a request about to start on `file`, from whichever loop runs it; false once released.
  private[emile] def enter(file: OpenFile): Boolean = file.requests.enter()

  // Ends a request's count from its final callback on `poller`'s loop, which closes the descriptor
  // where this was the last request on a released file: a descriptor is the process's, not a loop's.
  private[emile] def exit(file: OpenFile, poller: LibUVPoller): Unit =
    if file.requests.exit() then closeOrphan(poller, file.file)

  // Marks the file released: the descriptor's close runs now where no request is in flight, and the
  // release waits for it; otherwise the last request's completion closes it.
  private def release(file: OpenFile): IO[Unit] =
    IO.async[Unit]: cb =>
      Routing.onOwner(file.poller):
        if file.requests.release() then closeFile(file, cb) else cb(Right(()))
        None

  // uv_fs_open; the request result is the uv_file descriptor, handed to the fibre once or closed.
  private def openFile(poller: LibUVPoller, path: Path, flags: Int, permissions: Int): IO[Int] =
    IO.async[Int]: cb =>
      Routing.onOwner(poller):
        CTexts.path(path) match
          case Left(refused) =>
            cb(Left(refused))
            None
          case Right(text) =>
            val req = allocRequest()
            val handOver = HandOver[Int](cb, fd => closeOrphan(poller, fd))
            val completion = RequestCompletion(r => handOver.completed(intResult(r)), t => cb(Left(EmileError.IO.Unexpected(t))))
            val token = Poller.storeWork(poller, req, completion)
            val rc = LibUV.uv_fs_open(poller.loop, req, text.unsafePtr, flags, permissions, fsDeliveryCb)
            if rc < 0 then
              failRequest(poller, req, cb, rc)
              None
            else Some(Routing.onOwner(poller)(handOver.cancelled(Poller.cancelWork(poller, req, token, completion))))

  private def statSize(file: OpenFile): IO[Long] =
    fsRequest(file, noBuffer, lent = false)(req => LibUV.uv_fs_fstat(file.poller.loop, req, file.file, fsDeliveryCb))(sizeResult)

  private def readOnce(file: OpenFile, maxBytes: Int): Eff[EmileError.IO, Option[Chunk[Byte]]] =
    Eff.attempt(readFile(file, maxBytes), EmileError.IO.Unexpected(_))

  // A read into a buffer of its own, which its completion frees once the bytes are copied out: a
  // cancelled read a worker has begun still writes into it until then.
  private def readFile(file: OpenFile, maxBytes: Int): IO[Option[Chunk[Byte]]] =
    if maxBytes < 1 then IO.raiseError(EmileError.IO.InvalidArgument(s"read size must be at least 1, was $maxBytes"))
    else
      IO.async[Option[Chunk[Byte]]]: cb =>
        Routing.onOwner(file.poller):
          val req = allocRequest()
          if !file.requests.enter() then refuse(req, cb)
          else
            val buffer = Buffers.allocate(maxBytes)
            val bufs = stackalloc[LibUV.Buf]()
            bufs._1 = Buffers.address(buffer, maxBytes)
            bufs._2 = maxBytes.toCSize
            val completion = RequestCompletion(
              r =>
                try
                  val outcome = readResult(r, buffer)
                  buffer.free()
                  cb(outcome)
                finally exit(file, file.poller),
              t => cb(Left(EmileError.IO.Unexpected(t))),
              buffer
            )
            val token = Poller.storeWork(file.poller, req, completion)
            val rc = LibUV.uv_fs_read(file.poller.loop, req, file.file, bufs, 1.toUInt, -1L, fsDeliveryCb)
            if rc < 0 then
              buffer.free()
              failRequest(file.poller, req, cb, rc)
              exit(file, file.poller)
              None
            else Poller.cancelling(file.poller, req, token, completion)
          end if

  // uv_fs_close, once the file is released with no request in flight; the descriptor is treated as
  // released whatever the close result.
  private def closeFile(file: OpenFile, cb: Either[Throwable, Unit] => Unit): Unit =
    val req = allocRequest()
    Poller.storeWork(file.poller, req, RequestCompletion(_ => cb(Right(())), t => cb(Left(EmileError.IO.Unexpected(t))))): Unit
    val rc = LibUV.uv_fs_close(file.poller.loop, req, file.file, fsDeliveryCb)
    if rc < 0 then
      Poller.unstoreReq(file.poller, req)
      cleanupRequest(req)
      cb(Right(()))

  // Synchronous uv_fs_* failure: libuv will not call back, so the holder is released here and the
  // request cleaned up.
  private def failRequest[A](poller: LibUVPoller, req: Ptr[Byte], cb: Either[Throwable, A] => Unit, rc: Int): Unit =
    Poller.unstoreReq(poller, req)
    cleanupRequest(req)
    cb(Left(IOMapping.fromCode(ErrorCode(rc))))

  // A request on a released file: refused before libuv sees it.
  private def refuse[A](req: Ptr[Byte], cb: Either[Throwable, A] => Unit): Option[IO[Unit]] =
    stdlib.free(req)
    cb(Left(EmileError.IO.AlreadyClosed))
    None

  // A close no fibre awaits - a descriptor delivered to a fibre that was gone, or a released file's
  // after its last request - as a threadpool request, so no loop waits on a slow filesystem.
  private[emile] def closeOrphan(poller: LibUVPoller, fd: Int): Unit =
    val req = allocRequest()
    if LibUV.uv_fs_close(poller.loop, req, fd, orphanCloseCb) < 0 then cleanupRequest(req)

  private val orphanCloseCb: LibUV.FSCB = (req: Ptr[Byte]) => cleanupRequest(req)

  private def sizeResult(req: Ptr[Byte]): Either[EmileError.IO, Long] =
    val result = LibUV.uv_fs_get_result(req).toInt
    if result < 0 then Left(IOMapping.fromCode(ErrorCode(result))) else Right(LibUV.uv_fs_get_statbuf(req)._8.toLong)

  // A read's outcome: the bytes the worker wrote into `buffer`, copied into an owned Chunk.
  private def readResult(req: Ptr[Byte], buffer: NativeBuffer): Either[EmileError.IO, Option[Chunk[Byte]]] =
    val result = LibUV.uv_fs_get_result(req).toInt
    if result < 0 then Left(IOMapping.fromCode(ErrorCode(result)))
    else if result == 0 then Right(None)
    else Right(Some(Chunk.array(Buffers.view(buffer, result).toArray)))

  // reads reuses one buffer across the stream's sequential chunks instead of a malloc per chunk (the
  // one-shot read keeps its own buffer - independent reads cannot share one). The read arm, its deliver,
  // and the release all run on the loop thread, so reading / releasePending are owner-confined; the
  // deliver runs after the threadpool worker has finished writing, so freeing there - or at release when
  // no read is in flight - never frees a buffer a worker is still writing. A naive per-stream buffer,
  // freed unconditionally at release, would race that off-loop write; this deferred free closes it.
  final private class ReadsState(val file: OpenFileState, val buffer: NativeBuffer):
    var reading: Boolean = false // scalafix:ok DisableSyntax.var
    var releasePending: Boolean = false // scalafix:ok DisableSyntax.var

  private def readsResource(file: OpenFileState): EffResource[EmileError.IO, ReadsState] =
    EffResource.make[EmileError.IO, ReadsState](IO(new ReadsState(file, Buffers.allocate(DefaultReadSize))))(
      readsRelease
    )

  private def readsRelease(state: ReadsState): IO[Unit] =

    Routing.onOwner(state.file.poller):
      if state.reading then state.releasePending = true
      else state.buffer.free()

  private def readsRead(state: ReadsState): Eff[EmileError.IO, Option[Chunk[Byte]]] =
    Eff.attempt(
      IO.async[Option[Chunk[Byte]]]: cb =>
        Routing.onOwner(state.file.poller):
          val poller = state.file.poller
          val req = allocRequest()
          if !state.file.requests.enter() then refuse(req, cb)
          else
            val bufs = stackalloc[LibUV.Buf]()
            bufs._1 = Buffers.address(state.buffer, DefaultReadSize)
            bufs._2 = DefaultReadSize.toCSize
            val completion = readsCompletion(state, cb)
            val token = Poller.storeWork(poller, req, completion)
            val rc = LibUV.uv_fs_read(poller.loop, req, state.file.file, bufs, 1.toUInt, -1L, fsDeliveryCb)
            if rc < 0 then
              failRequest(poller, req, cb, rc)
              exit(state.file, poller)
              None
            else
              state.reading = true
              Poller.cancelling(poller, req, token, completion)
      ,
      EmileError.IO.Unexpected(_)
    )

  private def readsCompletion(state: ReadsState, cb: Either[Throwable, Option[Chunk[Byte]]] => Unit): RequestCompletion =
    def settle(outcome: Either[Throwable, Option[Chunk[Byte]]]): Unit =
      state.reading = false
      // The release deferred the free to here - the worker has finished, so the buffer is now idle.
      if state.releasePending then state.buffer.free()
      cb(outcome)
    RequestCompletion(
      req =>
        // Copy into the owned Chunk before any free; the reused buffer is overwritten by the next read.
        try settle(readResult(req, state.buffer))
        finally exit(state.file, state.file.poller),
      t => settle(Left(EmileError.IO.Unexpected(t))),
      state.buffer
    )

  // Loop-to-completion write: uv_fs_write can report a short count when a late error is swallowed
  // (never a benign short write - it retries EINTR and short kernel writes internally), so the
  // remainder is resubmitted until complete; the swallowed error then surfaces on the resubmit, whose
  // fresh attempt returns it. A positioned write advances its offset by the bytes written; a
  // current-position write keeps offset -1.
  private def writeAll(file: OpenFile, slice: Slice[Read], offset: Long, lent: Boolean): IO[Unit] =
    if slice.isEmpty then IO.unit
    else
      writeOnce(file, slice, offset, lent).flatMap: written =>
        if written >= slice.length then IO.unit
        else writeAll(file, slice.drop(written), if offset < 0L then -1L else offset + written, lent)

  // One uv_fs_write; the slice is the keep-alive, holding its backing region reachable for the whole
  // in-flight write. The stack bufs array is copied by uv_fs_write during the call, so it need not
  // outlive it.
  private def writeOnce(file: OpenFile, slice: Slice[Read], offset: Long, lent: Boolean): IO[Int] =
    fsRequest(file, slice, lent) { req =>
      val bufs = stackalloc[LibUV.Buf]()
      bufs._1 = slice.unsafePtr
      bufs._2 = slice.length.toCSize
      LibUV.uv_fs_write(file.poller.loop, req, file.file, bufs, 1.toUInt, offset, fsDeliveryCb)
    }(intResult)

  // Each chunk viewed read-only for the shared write-to-completion path.
  private def writeChunkAt(file: OpenFile, chunk: Chunk[Byte]): Eff[EmileError.IO, Unit] =
    if chunk.isEmpty then Eff.succeed(())
    else Eff.attempt(writeAll(file, chunk.toSlice, -1L, lent = false), EmileError.IO.Unexpected(_))

  // A result-0-or-typed-error fs op on `file`'s loop.
  private def fsUnit(file: OpenFile)(submit: Ptr[Byte] => Int): Eff[EmileError.IO, Unit] =
    Eff.attempt(fsRequest(file, noBuffer, lent = false)(submit)(unitResult), EmileError.IO.Unexpected(_))

  // Submit an fs op on `file`'s loop, counted against its release, and deliver its typed result.
  // `submit(req)` issues the uv_fs_* call (returning its rc); `interpret(req)` reads the outcome from
  // the completed request, before the cleanup that frees it. `keepAlive` is held reachable until the
  // callback fires. A request over `lent` memory ends its cancelled effect only once its final
  // callback has run; any other ends at once, its request still counted until it returns.
  private def fsRequest[A](file: OpenFile, keepAlive: Any, lent: Boolean)(submit: Ptr[Byte] => Int)(
    interpret: Ptr[Byte] => Either[EmileError.IO, A]): IO[A] =
    IO.async[A]: cb =>
      Routing.onOwner(file.poller):
        val req = allocRequest()
        if !file.requests.enter() then refuse(req, cb)
        else
          val finish = new Finish
          val completion = RequestCompletion(
            r =>
              try cb(interpret(r))
              finally
                finish.run()
                exit(file, file.poller)
            ,
            t => cb(Left(EmileError.IO.Unexpected(t))),
            keepAlive
          )
          val token = Poller.storeWork(file.poller, req, completion)
          val rc = submit(req)
          if rc < 0 then
            failRequest(file.poller, req, cb, rc)
            exit(file, file.poller)
            None
          else if lent then Poller.cancellingAfter(file.poller, req, token, completion, finish)
          else Poller.cancelling(file.poller, req, token, completion)
        end if

  // Every filesystem request's callback: its completion reads the result, and the request is then
  // cleaned up and freed exactly once.
  private[emile] val fsDeliveryCb: LibUV.FSCB = (req: Ptr[Byte]) =>
    Poller.enterFinalReq(req)(cleanupRequest(req)) {
      case completion: RequestCompletion => completion.complete(req)
      case _ => ()
    }

  // The file's loop, descriptor, and unit-result submission - the seam a raw `uv_fs_*` call reaches,
  // whether from the shared `sendFile` or from the platform's own mode-bits and ownership operations.
  private[emile] def loopOf(file: OpenFile): Ptr[Byte] = file.poller.loop

  private[emile] def descriptor(file: OpenFile): Int = file.file

  private[emile] def fileUnitOp(file: OpenFile)(submit: Ptr[Byte] => Int): Eff[EmileError.IO, Unit] =
    fsUnit(file)(submit)

  // Keep-alive for ops that borrow no caller buffer.
  private val noBuffer: Any = RequestCompletion.nothing

  private def unitResult(req: Ptr[Byte]): Either[EmileError.IO, Unit] =
    val result = LibUV.uv_fs_get_result(req).toInt
    if result < 0 then Left(IOMapping.fromCode(ErrorCode(result))) else Right(())

  private def intResult(req: Ptr[Byte]): Either[EmileError.IO, Int] =
    val result = LibUV.uv_fs_get_result(req).toInt
    if result < 0 then Left(IOMapping.fromCode(ErrorCode(result))) else Right(result)

  private def statusResult(req: Ptr[Byte]): Either[EmileError.IO, FileStatus] =
    val result = LibUV.uv_fs_get_result(req).toInt
    if result < 0 then Left(IOMapping.fromCode(ErrorCode(result))) else Right(FileStatus.fromStat(LibUV.uv_fs_get_statbuf(req)))

  private def cleanupRequest(req: Ptr[Byte]): Unit =
    LibUV.uv_fs_req_cleanup(req)
    stdlib.free(req)

  // uv_fs_t allocation: a null calloc result is OOM, surfaced by a throw.
  // scalafix:off DisableSyntax
  private def allocRequest(): Ptr[Byte] =
    val req = stdlib.calloc(1.toCSize, LibUV.uv_req_size(LibUV.UV_FS))
    if req == null then throw new OutOfMemoryError("emile: uv_fs_t allocation failed")
    else req
  // scalafix:on DisableSyntax

end OpenFile
