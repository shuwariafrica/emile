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

import scala.annotation.targetName
import scala.concurrent.duration.DurationInt
import scala.language.experimental.captureChecking
import scala.scalanative.libc.errno as libcErrno
import scala.scalanative.libc.stdlib
import scala.scalanative.posix.errno as posixErrno
import scala.scalanative.posix.netinet.in
import scala.scalanative.posix.netinet.tcp
import scala.scalanative.posix.sys.socket as posixSocket
import scala.scalanative.unsafe.*
import scala.scalanative.unsigned.*

import boilerplate.NativeBuffer
import boilerplate.effect.Eff
import boilerplate.effect.EffResource
import boilerplate.nullable.*
import boilerplate.stream.EffPipe
import boilerplate.stream.EffStream
import cats.effect.IO
import fs2.Chunk
import com.comcast.ip4s.IpAddress
import com.comcast.ip4s.SocketAddress

import emile.unsafe.Buffers
import emile.unsafe.LibUV
import emile.unsafe.LibUVPoller
import emile.unsafe.LiveHandle
import emile.unsafe.Poller
import emile.unsafe.RequestCompletion
import emile.unsafe.Routing
import emile.unsafe.SockAddr
import emile.unsafe.SocketOptions
import emile.unsafe.StatusCompletion

// The per-socket state: the shared stream state (live handle, read buffer, read/write guards) plus the
// captured local and peer addresses, reinterpreted at the socket's AddressOf[K] by the accessors.
final private class StreamSocketState(
  live: LiveHandle,
  val address: Matchable,
  val peerAddress: Matchable,
  readBuffer: NativeBuffer
) extends StreamState(live, readBuffer)

/** The kind of a connected stream socket - the phantom tag that distinguishes a TCP socket from an
  * [[IPC$ IPC]] (Unix-domain / named-pipe) one at the type level while they share one byte-stream
  * implementation. Erased at runtime. The variants live in [[SocketKind$ SocketKind]].
  */
sealed trait SocketKind

/** The [[SocketKind]] variants. */
object SocketKind:

  /** A TCP stream socket. */
  sealed trait TCP extends SocketKind

  /** A local inter-process stream socket - a Unix-domain socket on Unix, a named pipe on Windows. */
  sealed trait IPC extends SocketKind

/** A connected stream socket, parameterised by its [[SocketKind]] - the shared byte-stream surface
  * of TCP and [[IPC$ IPC]] (Unix-domain / named-pipe) sockets. Covariant in `K`, so a [[TCPSocket]]
  * is usable as an [[AnySocket]]. Read, write, and lifecycle operations are on [[Socket$ Socket]].
  */
opaque type Socket[+K <: SocketKind] = StreamSocketState

/** A connected TCP socket, acquired through [[TCP$ TCP]] or [[StreamServer]]. */
type TCPSocket = Socket[SocketKind.TCP]

/** A connected [[IPC$ IPC]] (Unix-domain / named-pipe) stream socket. */
type IPCSocket = Socket[SocketKind.IPC]

/** A stream socket of any kind - the neutral spelling over which the shared operations resolve. */
type AnySocket = Socket[SocketKind]

/** The address type of a socket or server of kind `K` - an IP socket address for
  * [[SocketKind.TCP]], an [[IPCAddress]] for [[SocketKind.IPC]] - letting `address` / `peerAddress`
  * return the precise type per kind with no partial downcast.
  */
type AddressOf[K <: SocketKind] = K match
  case SocketKind.TCP => SocketAddress[IpAddress]
  case SocketKind.IPC => IPCAddress

/** Operations, factories, and equality for [[Socket]]. The byte-stream surface resolves once over
  * `Socket[K]` and is shared with [[Tty$ Tty]]; kind-specific operations (for example TCP's
  * [[setNoDelay]]) are separate extensions resolved only on the matching kind. Every native
  * operation reaches the raw handle through [[emile.unsafe.LiveHandle LiveHandle]], so use after
  * the socket's resource has released is a typed [[EmileError.IO.AlreadyClosed]], not a
  * use-after-free.
  *
  * The read modes ([[reads]], [[read]], [[readN]], [[consume]]) share one per-socket buffer, so a
  * socket has a single reader: starting one while another is in flight fails fast with
  * [[EmileError.IO.ConflictingOperation]]. Reading and writing concurrently is fine - they are
  * independent directions.
  */
object Socket:

  given canEqual: [K <: SocketKind] => CanEqual[Socket[K], Socket[K]] = CanEqual.derived

  export SocketSeams.*

  extension [K <: SocketKind](socket: Socket[K])

    /** The local address this socket is bound to - captured at connect / accept. */
    def address: AddressOf[K] = addrOf[K](socket.address)

    /** The peer address this socket is connected to - captured at connect / accept. */
    def peerAddress: AddressOf[K] = addrOf[K](socket.peerAddress)

    /** A back-pressured byte stream over a persistent libuv read. The watcher is armed once per
      * stream; if the consumer falls behind, libuv is paused with `uv_read_stop` and resumed when
      * the consumer pulls.
      */
    def reads: EffStream[EmileError.IO, Byte] = StreamCore.reads(socket)

    /** A pipe that writes every byte the source emits to the socket, chunk-by-chunk. */
    def writes: EffPipe[EmileError.IO, Byte, Nothing] = StreamCore.writes(socket)

    /** Half-close the write side via `uv_shutdown`; pending writes drain to the kernel first. Fails
      * with [[EmileError.IO.ConflictingOperation]] if a raw-fd [[sendFile]] is in flight, whose
      * bytes the FIN would otherwise truncate.
      */
    def endOfOutput: Eff[EmileError.IO, Unit] =
      Eff.attempt(shutdownWrite(socket), EmileError.IO.Unexpected(_))

    /** Stop accepting further data from the peer - `shutdown(fd, SHUT_RD)` on the underlying
      * descriptor. `ENOTCONN` is treated as success: the connection already ended.
      */
    def endOfInput: Eff[EmileError.IO, Unit] =
      Eff.lift(
        Routing.onOwner(poller(socket))(LiveHandle.tryUse(socket.live, closedIo)(handle => shutdownRead(handle)))
      )

    /** Read up to `maxBytes`. `Some(chunk)` for data, `None` once the peer half-closes the write
      * side.
      */
    @targetName("ext_read")
    inline def read(maxBytes: Int): Eff[EmileError.IO, Option[Chunk[Byte]]] =
      StreamCore.readOnce(socket, maxBytes)

    /** Read exactly `numBytes`, accumulating across libuv reads. Fails with
      * [[EmileError.IO.EndOfStream]] if the peer half-closes before `numBytes` arrives.
      */
    @targetName("ext_readN")
    inline def readN(numBytes: Int): Eff[EmileError.IO, Chunk[Byte]] =
      StreamCore.readNBytes(socket, numBytes)

    /** Write `chunk`. The buffer is held reachable across the in-flight `uv_write`. */
    @targetName("ext_write")
    inline def write(chunk: Chunk[Byte]): Eff[EmileError.IO, Unit] =
      StreamCore.writeChunk(socket, chunk)

    /** Write `chunks` as one ordered, atomic `uv_write` - a single syscall gathering every buffer,
      * so a batch of small frames cannot interleave with a concurrent writer. Empty chunks are
      * skipped; each backing buffer is held reachable across the in-flight write.
      */
    @targetName("ext_writeChunks")
    inline def write(chunks: Seq[Chunk[Byte]]): Eff[EmileError.IO, Unit] =
      StreamCore.writeChunks(socket, chunks)

    /** Zero-copy kernel-to-socket via `uv_fs_sendfile` - one best-effort syscall, returning the
      * bytes actually sent, which may be fewer than `length` (0 when the socket send buffer is
      * full). It bypasses libuv's write queue, so a concurrent [[write]] or [[endOfOutput]] on the
      * same socket fails fast with [[EmileError.IO.ConflictingOperation]] rather than interleaving
      * on the wire or truncating at the half-close (sequential `write` then `sendFile` is fine). A
      * cancelled `sendFile` a worker has begun runs to its end, and a release of the socket or the
      * file meanwhile closes its descriptor once it returns. For a backpressured whole-file
      * transfer use `file.reads.through(socket.writes)`.
      */
    @targetName("ext_sendFile")
    inline def sendFile(file: OpenFile, offset: Long, length: Long): Eff[EmileError.IO, Long] =
      sendFileFromOpen(socket, file, offset, length)

    /** Runs `thunk` on the socket's owning loop thread, so thread-unsafe C state - a stateful
      * native protocol codec, say - can be confined to the one thread that also drives this
      * socket's I/O. Like [[consume]], `thunk` must not block: it holds up that worker's I/O until
      * it returns.
      */
    @targetName("ext_onLoop")
    inline def onLoop[E <: Throwable, A](thunk: => Either[E, A]): Eff[EmileError.IO | E, A] =
      runOnLoop(socket, thunk)

  end extension

  extension (socket: TCPSocket)

    /** Enable or disable Nagle's algorithm via `TCP_NODELAY`; disabling coalescing lowers latency
      * for small writes at the cost of more packets.
      */
    @targetName("ext_setNoDelay")
    inline def setNoDelay(enabled: Boolean): Eff[EmileError.IO, Unit] =
      noDelayOn(socket, enabled)

    /** The live `TCP_NODELAY` state, read through `getsockopt` - the read counterpart to
      * [[setNoDelay]].
      */
    def noDelay: Eff[EmileError.IO, Boolean] =
      optionBool(socket, in.IPPROTO_TCP, tcp.TCP_NODELAY)

    /** Configure keep-alive probing; `None` disables it. */
    @targetName("ext_setKeepAlive")
    inline def setKeepAlive(keepAlive: Option[TCPKeepAlive]): Eff[EmileError.IO, Unit] =
      keepAliveOn(socket, keepAlive)

    /** The live keep-alive configuration - `None` when `SO_KEEPALIVE` is off, otherwise the idle,
      * interval, and probe count read back from the socket. The read counterpart to
      * [[setKeepAlive]].
      */
    def keepAlive: Eff[EmileError.IO, Option[TCPKeepAlive]] =
      keepAliveConfig(socket)

    /** Abortively close the connection with a TCP RST rather than a graceful FIN, discarding any
      * queued output - for error paths, reverse proxies, and avoiding TIME_WAIT accumulation. The
      * socket is closed afterwards, so a later operation is a typed
      * [[EmileError.IO.AlreadyClosed]]. Fails with [[EmileError.IO.ConflictingOperation]] if a
      * [[sendFile]] is in flight or the write side is already half-closed with [[endOfOutput]],
      * neither of which libuv allows a reset to race.
      */
    def closeReset: Eff[EmileError.IO, Unit] =
      resetConnection(socket)
  end extension

  extension (socket: IPCSocket)

    /** The identity the kernel attests for the connected peer process - what a server authorises a
      * local client against. See [[PeerIdentity]] for what the platform attests and for how far the
      * snapshot can be trusted.
      */
    def peerIdentity: Eff[EmileError.IO, PeerIdentity] =
      Eff.lift(Routing.onOwner(poller(socket))(LiveHandle.tryUse(socket.live, closedPeerIdentity)(readPeerIdentity)))

  /** A connected pair of local stream sockets - a full-duplex in-process channel with no name and
    * no filesystem entry, for handing one end to a subprocess or splitting work across fibres. Both
    * ends are on the acquiring worker's loop, and both are closed on release.
    *
    * The pair's [[SocketKind]] is [[PairKind]], which is whatever the platform's local pair really
    * is - on Linux a Unix-domain stream pair, so both ends carry `peerIdentity`.
    */
  def pair: EffResource[EmileError.IO, (Socket[PairKind], Socket[PairKind])] = SocketPairPlatform.pair

  /** Splice two connected sockets into a bidirectional pipe - the reverse-proxy / sidecar building
    * block. Each direction is copied, and when one side reaches end of input its half-close is
    * propagated to the other, so a shutdown on one connection reaches the other; the pipe completes
    * once both directions close, and a failure on either tears down the other. The sockets may be
    * of different kinds - a TCP front spliced to an [[IPC$ IPC]] backend, for instance.
    */
  def proxy(a: AnySocket, b: AnySocket): Eff[EmileError.IO, Unit] =
    val aToB = a.reads.through(b.writes).compile.drain.flatMap(_ => b.endOfOutput)
    val bToA = b.reads.through(a.writes).compile.drain.flatMap(_ => a.endOfOutput)
    // absolve is the projection onto IO's channel, where a typed failure already rides, so IO.both
    // cancels the still-running sibling. Unexpected is idempotent, so re-typing wraps only a defect.
    Eff.attempt(IO.both(aToB.absolve, bToA.absolve).void, EmileError.IO.Unexpected(_))

  // Build a `Socket` of kind `K` over an already-initialised libuv handle - called once the transport entry
  // (`uv_*_init` + `uv_*_connect` or `uv_accept`) and the address capture have succeeded. The stored
  // addresses must be the `AddressOf` for `K`; the `address` / `peerAddress` accessors reinterpret them at
  // that type.
  private[emile] def construct[K <: SocketKind](
    handle: Ptr[Byte],
    poller: LibUVPoller,
    address: Matchable,
    peerAddress: Matchable
  ): Socket[K] =
    new StreamSocketState(LiveHandle(poller, handle), address, peerAddress, Buffers.allocate(StreamCore.DefaultReadSize))

  // The stream state behind a socket, for the seams that lend and take its bytes.
  private[emile] def state(socket: AnySocket): StreamState = socket

  // The canonical release for a socket - the shared `StreamCore` reclamation: stop any
  // in-flight read, reclaim the handle, and free the per-socket buffer.
  private[emile] def release(socket: AnySocket): IO[Unit] =
    StreamCore.release(socket)

  // Apply the per-socket TCP tuning in `options` - the one finish-socket step shared by connect and accept.
  // Takes `AnySocket` so the kind-erased accept finish can carry it; it is only ever applied to a TCP
  // socket.
  private[emile] def applyOptions(socket: AnySocket, options: TCPOptions): Eff[EmileError.IO, Unit] =
    val noDelayStep = if options.noDelay then socket.setNoDelay(true) else Eff.succeed(())
    val keepAliveStep = options.keepAlive match
      case None => Eff.succeed(())
      case Some(ka) => socket.setKeepAlive(Some(ka))
    noDelayStep.flatMap(_ => keepAliveStep)

  // Read the local address of a bound / connected `uv_tcp_t` handle. Run on the owner thread. `Left(rc)` for
  // a libuv error; `Left(0)` for the should-never-happen unsupported-address-family result of
  // `SockAddr.read`.
  private[emile] def localAddressOf(handle: Ptr[Byte]): Either[Int, SocketAddress[IpAddress]] =
    addressOf(LibUV.uv_tcp_getsockname, handle)

  // Read the peer address of a connected `uv_tcp_t` handle. Same contract as `localAddressOf`.
  private[emile] def peerAddressOf(handle: Ptr[Byte]): Either[Int, SocketAddress[IpAddress]] =
    addressOf(LibUV.uv_tcp_getpeername, handle)

  // The owning loop's poller - always valid (it is stored alongside the handle, not freed with it).
  private def poller(socket: StreamSocketState): LibUVPoller = LiveHandle.poller(socket.live)

  // The closed-branch result for a handle access that returns a typed Either.
  private val closedIo: Either[EmileError.IO, Unit] = Left(EmileError.IO.AlreadyClosed)

  // The closed-branch result for peerIdentity.
  private val closedPeerIdentity: Either[EmileError.IO, PeerIdentity] = Left(EmileError.IO.AlreadyClosed)

  // phantom-guided: construct[K] stores exactly the AddressOf[K] for this kind in the address slots.
  private def addrOf[K <: SocketKind](address: Matchable): AddressOf[K] =
    address.asInstanceOf[AddressOf[K]] // scalafix:ok DisableSyntax.asInstanceOf

  private def addressOf(
    getter: (Ptr[Byte], Ptr[Byte], Ptr[CInt]) => CInt,
    handle: Ptr[Byte]
  ): Either[Int, SocketAddress[IpAddress]] =
    val storage = stackalloc[Byte](SockAddr.storageSize.toCSize)
    val nameLen = stackalloc[CInt]()
    !nameLen = SockAddr.storageSize
    val rc = getter(handle, storage, nameLen)
    if rc != 0 then Left(rc)
    else SockAddr.read(storage).toRight(0)

  // FFI: handle/req allocation null-checks, stackalloc fd cell for uv_fileno.
  // scalafix:off DisableSyntax

  private def shutdownWrite(socket: StreamSocketState): IO[Unit] =
    IO.async[Unit]: cb =>
      Routing.onOwner(poller(socket)):
        LiveHandle.tryUse(socket.live, closedAsync(cb)): handle =>
          // A raw-fd sendFile is in flight outside libuv's write queue; uv_shutdown would send FIN past
          // it and truncate the stream. Fail fast rather than corrupt the transfer.
          if socket.sendFileActive then cb(Left(EmileError.IO.ConflictingOperation))
          else
            val req = allocShutdownReq()
            Poller.storeReq(poller(socket), req, shutdownCompletion(cb))
            val rc = LibUV.uv_shutdown(req, handle, shutdownCb)
            if rc < 0 then
              Poller.unstoreReq(poller(socket), req)
              stdlib.free(req)
              cb(Left(IOMapping.fromCode(ErrorCode(rc))))
            else socket.outputShutdown = true
          None

  private def shutdownCompletion(cb: Either[Throwable, Unit] => Unit): StatusCompletion =
    StatusCompletion(
      status => if status < 0 then cb(Left(IOMapping.fromCode(ErrorCode(status)))) else cb(Right(())),
      t => cb(Left(EmileError.IO.Unexpected(t)))
    )

  private val shutdownCb: LibUV.ShutdownCB = (req: Ptr[Byte], status: CInt) =>
    Poller.enterFinalReq(req)(stdlib.free(req)) {
      case completion: StatusCompletion => completion.complete(status)
      case _ => ()
    }

  // uv_shutdown half-closes only the write side, so the read half-close is a raw shutdown(fd, SHUT_RD);
  // on Linux a libuv error is -errno, so failures still map through IOMapping.
  private def shutdownRead(handle: Ptr[Byte]): Either[EmileError.IO, Unit] =
    val fdCell = stackalloc[CInt]()
    val rc1 = LibUV.uv_fileno(handle, fdCell)
    if rc1 < 0 then Left(IOMapping.fromCode(ErrorCode(rc1)))
    else
      val rc2 = posixSocket.shutdown(!fdCell, 0)
      if rc2 < 0 then
        val err = libcErrno.errno
        // ENOTCONN: the connection already ended - treat the half-close as a no-op.
        if err == posixErrno.ENOTCONN then Right(())
        else Left(IOMapping.fromCode(ErrorCode(-err)))
      else Right(())

  private def resetConnection(socket: StreamSocketState): Eff[EmileError.IO, Unit] =
    Eff.attempt(
      IO.async[Unit] { cb =>
        Routing.onOwner(poller(socket)):
          LiveHandle.tryUse(socket.live, closedAsync(cb)): handle =>
            // A raw-fd sendFile would race the fd's close in the threadpool, and libuv forbids mixing a
            // reset with an in-flight uv_shutdown. Queued writes are fine: the RST discards them and
            // libuv cancels their requests (each write callback fires UV_ECANCELED).
            if socket.sendFileActive || socket.outputShutdown then
              cb(Left(EmileError.IO.ConflictingOperation))
              None
            else
              // Complete a concurrent in-flight read before stopping it and repurposing the data slot,
              // or its continuation would never fire. The local side initiated the reset, so the reader
              // sees AlreadyClosed (ConnectionReset would falsely imply the peer).
              socket.readTerminate.fold(()): terminate =>
                socket.readTerminate = null
                terminate(EmileError.IO.AlreadyClosed)
              LibUV.uv_read_stop(handle): Unit
              // The close callback frees the handle, as closeHandle's does; the reset sends a RST rather
              // than a FIN. Any read receiver in the slot is released first (the read is stopped).
              Poller.clear(poller(socket), handle)
              Poller.store(poller(socket), handle, new Routing.CloseCompletion(cb))
              val rc = LibUV.uv_tcp_close_reset(handle, Routing.closeHandleCb)
              if rc < 0 then
                // libuv declined to close (a pending shutdown, or a refused SO_LINGER); the handle stays
                // live for the socket's own release. Drop the completion holder and surface the code.
                Poller.clear(poller(socket), handle)
                cb(Left(IOMapping.fromCode(ErrorCode(rc))))
                None
              else
                // Mark closed so the socket's release does not uv_close the already-reset handle.
                LiveHandle.markClosed(socket.live): Unit
                None
      },
      EmileError.IO.Unexpected(_)
    )

  private def readPeerIdentity(handle: Ptr[Byte]): Either[EmileError.IO, PeerIdentity] =
    val fdCell = stackalloc[CInt]()
    val rc = LibUV.uv_fileno(handle, fdCell)
    if rc < 0 then Left(IOMapping.fromCode(ErrorCode(rc)))
    else PeerIdentity.read(!fdCell).left.map(IOMapping.fromCode)

  private def sendFileFromOpen(
    socket: StreamSocketState,
    file: OpenFile,
    offset: Long,
    length: Long
  ): Eff[EmileError.IO, Long] =
    Eff.attempt(
      IO.async[Long] { cb =>
        Routing.onOwner(poller(socket)):
          LiveHandle.tryUse(socket.live, closedAsync(cb)): handle =>
            // A queued write, another sendFile in flight, or a half-closed write side would interleave
            // with or truncate this raw-fd write (it bypasses libuv's write queue and FIN ordering).
            if socket.pendingWrites > 0 || socket.sendFileActive || socket.outputShutdown then
              cb(Left(EmileError.IO.ConflictingOperation))
              None
            else startSendFile(socket, handle, file, offset, length, cb)
      },
      EmileError.IO.Unexpected(_)
    )

  private def startSendFile(
    socket: StreamSocketState,
    handle: Ptr[Byte],
    file: OpenFile,
    offset: Long,
    length: Long,
    cb: Either[Throwable, Long] => Unit
  ): Option[IO[Unit]] =
    val fdCell = stackalloc[CInt]()
    val rc1 = LibUV.uv_fileno(handle, fdCell)
    if rc1 < 0 then
      cb(Left(IOMapping.fromCode(ErrorCode(rc1))))
      None
    else if !OpenFile.enter(file) then
      cb(Left(EmileError.IO.AlreadyClosed))
      None
    else
      val req = allocFsReq()
      val completion = sendFileCompletion(socket, file, cb)
      val token = Poller.storeWork(poller(socket), req, completion)
      val rc2 = LibUV.uv_fs_sendfile(poller(socket).loop, req, !fdCell, OpenFile.descriptor(file), offset, length.toCSize, fsCb)
      if rc2 < 0 then
        Poller.unstoreReq(poller(socket), req)
        cleanupFsReq(req)
        cb(Left(IOMapping.fromCode(ErrorCode(rc2))))
        OpenFile.exit(file, poller(socket))
        None
      else
        socket.sendFileActive = true
        Poller.cancelling(poller(socket), req, token, completion)
    end if
  end startSendFile

  // The worker reads both descriptors until this runs: the file's count ends here, and a release of
  // the socket meanwhile left its close to this completion.
  private def sendFileCompletion(socket: StreamSocketState, file: OpenFile, cb: Either[Throwable, Long] => Unit): RequestCompletion =
    def settle(outcome: Either[Throwable, Long]): Unit =
      socket.sendFileActive = false
      cb(outcome)
      OpenFile.exit(file, poller(socket))
      if socket.closeLeft then
        socket.closeLeft = false
        LiveHandle.closeLeft(socket.live)
    RequestCompletion(
      req =>
        val result = LibUV.uv_fs_get_result(req).toLong
        // A full send buffer surfaces as UV_EAGAIN; report it as 0 bytes sent (as tryWrite does),
        // matching the best-effort "bytes actually sent" contract.
        settle(
          if result >= 0L then Right(result)
          else if result.toInt == ErrorCode.EAGAIN.value then Right(0L)
          else Left(IOMapping.fromCode(ErrorCode(result.toInt)))
        )
      ,
      t => settle(Left(EmileError.IO.Unexpected(t)))
    )
  end sendFileCompletion

  private val fsCb: LibUV.FSCB = (req: Ptr[Byte]) =>
    Poller.enterFinalReq(req)(cleanupFsReq(req)) {
      case completion: RequestCompletion => completion.complete(req)
      case _ => ()
    }

  private def noDelayOn(socket: StreamSocketState, enabled: Boolean): Eff[EmileError.IO, Unit] =
    Eff.lift(
      Routing.onOwner(poller(socket)):
        LiveHandle.tryUse(socket.live, closedIo): handle =>
          val rc = LibUV.uv_tcp_nodelay(handle, if enabled then 1 else 0)
          if rc < 0 then Left(IOMapping.fromCode(ErrorCode(rc))) else Right(())
    )

  private def keepAliveOn(socket: StreamSocketState, keepAlive: Option[TCPKeepAlive]): Eff[EmileError.IO, Unit] =
    Eff.lift(
      Routing.onOwner(poller(socket)):
        LiveHandle.tryUse(socket.live, closedIo): handle =>
          keepAlive match
            case None => resultOf(LibUV.uv_tcp_keepalive(handle, 0, 0.toUInt))
            case Some(ka) => enableKeepAlive(handle, ka)
    )

  // uv_tcp_keepalive sets SO_KEEPALIVE and TCP_KEEPIDLE; the probe interval and count are set by the
  // setsockopt below. A sub-second idle/interval or a zero count is an argument emile rejects itself
  // (with a typed InvalidArgument), before truncating to seconds - so a sub-second window fails
  // clearly rather than rounding to zero and reaching libuv as a bare EINVAL.
  private def enableKeepAlive(handle: Ptr[Byte], ka: TCPKeepAlive): Either[EmileError.IO, Unit] =
    if ka.idle < 1.second || ka.interval < 1.second || ka.count < 1 then
      Left(EmileError.IO.InvalidArgument("keep-alive idle and interval must be at least 1 second and count at least 1"))
    else
      val rc = LibUV.uv_tcp_keepalive(handle, 1, ka.idle.toSeconds.toInt.toUInt)
      if rc < 0 then Left(IOMapping.fromCode(ErrorCode(rc))) else setKeepAliveProbes(handle, ka)

  private def setKeepAliveProbes(handle: Ptr[Byte], ka: TCPKeepAlive): Either[EmileError.IO, Unit] =
    val fdCell = stackalloc[CInt]()
    val fdRc = LibUV.uv_fileno(handle, fdCell)
    if fdRc < 0 then Left(IOMapping.fromCode(ErrorCode(fdRc)))
    else
      val intvlRc = setKeepAliveOption(!fdCell, SocketOptions.TcpKeepIntvl, ka.interval.toSeconds.toInt)
      if intvlRc < 0 then Left(IOMapping.fromCode(ErrorCode(intvlRc)))
      else resultOf(setKeepAliveOption(!fdCell, SocketOptions.TcpKeepCnt, ka.count))

  // setsockopt returns 0 or -1 (setting errno); report -errno so IOMapping maps it as a libuv code.
  private def setKeepAliveOption(fd: Int, option: Int, value: Int): Int =
    val cell = stackalloc[CInt]()
    !cell = value
    val rc = posixSocket.setsockopt(fd, in.IPPROTO_TCP, option, cell.asInstanceOf[CVoidPtr], sizeof[CInt].toUInt)
    if rc < 0 then -libcErrno.errno else 0

  private def resultOf(rc: Int): Either[EmileError.IO, Unit] =
    if rc < 0 then Left(IOMapping.fromCode(ErrorCode(rc))) else Right(())

  private def optionBool(socket: StreamSocketState, level: Int, option: Int): Eff[EmileError.IO, Boolean] =
    Eff.lift(Routing.onOwner(poller(socket))(LiveHandle.tryUse(socket.live, closedBoolOption)(readOptionBool(_, level, option))))

  private val closedBoolOption: Either[EmileError.IO, Boolean] = Left(EmileError.IO.AlreadyClosed)

  private def keepAliveConfig(socket: StreamSocketState): Eff[EmileError.IO, Option[TCPKeepAlive]] =
    Eff.lift(Routing.onOwner(poller(socket))(LiveHandle.tryUse(socket.live, closedKeepAlive)(readKeepAliveConfig(_))))

  private val closedKeepAlive: Either[EmileError.IO, Option[TCPKeepAlive]] = Left(EmileError.IO.AlreadyClosed)

  // getsockopt on the socket's fd - the keep-alive and TCP_NODELAY options are always valid on a
  // connected stream socket, so a failure is a genuine typed error. -errno is the libuv-style code.
  private def readOptionInt(handle: Ptr[Byte], level: Int, option: Int): Either[EmileError.IO, Int] =
    val fdCell = stackalloc[CInt]()
    val rc1 = LibUV.uv_fileno(handle, fdCell)
    if rc1 < 0 then Left(IOMapping.fromCode(ErrorCode(rc1)))
    else
      val cell = stackalloc[CInt]()
      val len = stackalloc[posixSocket.socklen_t]()
      !len = sizeof[CInt].toUInt
      val rc2 = posixSocket.getsockopt(!fdCell, level, option, cell.asInstanceOf[CVoidPtr], len)
      if rc2 < 0 then Left(IOMapping.fromCode(ErrorCode(-libcErrno.errno)))
      else Right(!cell)

  private def readOptionBool(handle: Ptr[Byte], level: Int, option: Int): Either[EmileError.IO, Boolean] =
    readOptionInt(handle, level, option).map(_ != 0)

  // The live keep-alive read: the SO_KEEPALIVE flag, then (when on) the idle/interval/count probes, so
  // the result mirrors what setKeepAlive wrote.
  private def readKeepAliveConfig(handle: Ptr[Byte]): Either[EmileError.IO, Option[TCPKeepAlive]] =
    readOptionBool(handle, posixSocket.SOL_SOCKET, posixSocket.SO_KEEPALIVE).flatMap: on =>
      if !on then Right(Option.empty[TCPKeepAlive])
      else
        for
          idle <- readOptionInt(handle, in.IPPROTO_TCP, SocketOptions.TcpKeepIdle)
          intvl <- readOptionInt(handle, in.IPPROTO_TCP, SocketOptions.TcpKeepIntvl)
          count <- readOptionInt(handle, in.IPPROTO_TCP, SocketOptions.TcpKeepCnt)
        yield Some(TCPKeepAlive(idle.seconds, intvl.seconds, count))

  // onLoop touches no emile handle, so routing alone is the contract and no liveness guard applies.
  // The thunk's Left is the E arm; a NonFatal throw, or a routing failure when the loop is gone, is the
  // EmileError.IO arm.
  private def runOnLoop[E <: Throwable, A](socket: StreamSocketState, thunk: => Either[E, A]): Eff[EmileError.IO | E, A] =
    // Guard the socket's liveness like every other operation: once released, onLoop declines rather than
    // running loop-thread code against a torn-down socket context.
    val closed: Either[EmileError.IO | E, A] = Left(EmileError.IO.AlreadyClosed)
    Eff.lift(Routing.onOwner(poller(socket))(LiveHandle.tryUse(socket.live, closed)(_ => guardThunk(thunk))).handleError(faultLeft))

  private def guardThunk[E <: Throwable, A](thunk: => Either[E, A]): Either[EmileError.IO | E, A] =
    try thunk
    catch case scala.util.control.NonFatal(t) => Left(EmileError.IO.Unexpected(t))

  // Routing.onOwner raises on the Throwable channel only when the loop is gone; keep onLoop's failure
  // surface typed by mapping that onto the EmileError.IO arm.
  private def faultLeft[E <: Throwable, A](t: Throwable): Either[EmileError.IO | E, A] = t match
    case e: EmileError.IO => Left(e)
    case other => Left(EmileError.IO.Unexpected(other))

  // The closed-branch result for a handle access registered through IO.async: fail the callback with
  // AlreadyClosed and register no finaliser. By-name in tryUse, so it fires only when closed.
  private def closedAsync[A](cb: Either[Throwable, A] => Unit): Option[IO[Unit]] =
    cb(Left(EmileError.IO.AlreadyClosed))
    Option.empty[IO[Unit]]

  private def allocShutdownReq(): Ptr[Byte] =
    val req = stdlib.calloc(1.toCSize, LibUV.uv_req_size(LibUV.UV_SHUTDOWN))
    if req == null then throw new OutOfMemoryError("emile: uv_shutdown_t allocation failed")
    else req

  private def allocFsReq(): Ptr[Byte] =
    val req = stdlib.calloc(1.toCSize, LibUV.uv_req_size(LibUV.UV_FS))
    if req == null then throw new OutOfMemoryError("emile: uv_fs_t allocation failed")
    else req

  private def cleanupFsReq(req: Ptr[Byte]): Unit =
    LibUV.uv_fs_req_cleanup(req)
    stdlib.free(req)

  // scalafix:on DisableSyntax

end Socket
