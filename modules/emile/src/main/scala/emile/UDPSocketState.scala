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

import scala.collection.mutable
import scala.scalanative.libc.stdlib
import scala.scalanative.runtime.Intrinsics
import scala.scalanative.runtime.fromRawPtr
import scala.scalanative.unsafe.*
import scala.scalanative.unsigned.*

import boilerplate.CText
import boilerplate.NativeBuffer
import boilerplate.Read
import boilerplate.Slice
import boilerplate.effect.Eff
import boilerplate.effect.EffResource
import boilerplate.nullable.*
import boilerplate.stream.EffStream
import cats.effect.IO
import cats.effect.std.unsafe.BoundedQueue
import fs2.Chunk
import fs2.Stream
import com.comcast.ip4s.IpAddress
import com.comcast.ip4s.Ipv6Address
import com.comcast.ip4s.SocketAddress

import emile.unsafe.Buffers
import emile.unsafe.Callback
import emile.unsafe.LibUV
import emile.unsafe.LibUVPoller
import emile.unsafe.LiveHandle
import emile.unsafe.Poller
import emile.unsafe.Routing
import emile.unsafe.SockAddr
import emile.unsafe.ZoneRefusal
import emile.unsafe.ZoneScope

// The per-socket state: the live handle, whether the handle was initialised for batched (recvmmsg)
// receive, the captured bind address, and the one shared receive buffer with its single-reader guard.
final private[emile] class UDPSocketState(
  val live: LiveHandle,
  val batched: Boolean,
  val localAddress: SocketAddress[IpAddress],
  val recvBuffer: NativeBuffer
):
  // Single-receiver guard. Every receive mode drives the one recvBuffer and the handle's single
  // recv-callback slot, so a second concurrent receiver would corrupt the first. Owner-confined -
  // set / cleared only on the loop thread - so a plain var with no barrier.
  var receiving: Boolean = false // scalafix:ok DisableSyntax.var
  // The armed receive's terminal action, non-null exactly while a receiver holds the recv-callback slot,
  // so a release can end it.
  var receiveTerminate: (EmileError.IO => Unit) | Null = null // scalafix:ok DisableSyntax.var, DisableSyntax.null

// UDPSocket's implementation, outside capture checking as every lending seam's implementation is: its
// callbacks and receivers are closures the loop thread holds.
private[emile] object UDPSocketCore:

  // Buffer for a single non-batched datagram: the 64 KiB max UDP payload, so UV_UDP_PARTIAL truncation
  // cannot occur and every datagram arrives whole.
  private[emile] inline val SingleRecvSize = 65536
  // Batched (recvmmsg) buffer: N max-datagram chunks, so one recvmmsg gathers up to N datagrams. libuv
  // caps its own gather at 20 chunks regardless.
  private[emile] inline val BatchedRecvChunks = 8
  private[emile] inline val BatchedRecvSize = BatchedRecvChunks * SingleRecvSize
  // Received-datagram queue depth behind the copy-out receive stream; the pending overflow absorbs a
  // recvmmsg batch that arrives while the queue is full.
  private[emile] inline val ReceiveQueueCapacity = 64

  private[emile] def bindAcquire(address: SocketAddress[IpAddress], options: UDPOptions): Eff[EmileError.Bind, UDPSocketState] =
    Eff.attempt(
      for
        poller <- LibUVPollingSystem.currentPoller
        result <- Routing.onOwner(poller)(bindInstall(poller, address, options))
        socket <- IO.fromEither(result)
      yield socket,
      EmileError.Bind.Unexpected(_)
    )

  // The shared reclamation: stop any in-flight receive, reclaim the handle, then free the receive buffer.
  private[emile] def release(socket: UDPSocketState): IO[Unit] =
    LiveHandle
      .closeOnOwner(socket.live) { handle =>
        // The armed receive is ended before its slot is cleared: a released socket signals nothing,
        // so a consuming effect or a stream left waiting here would wait for good.
        socket.receiveTerminate.fold(())(terminate => terminate(EmileError.IO.AlreadyClosed))
        stopReceive(socket, handle)
      }
      .flatMap(_ => IO(socket.recvBuffer.free()))

  // FFI: handle / req / sockaddr calloc null-checks, receiver var sentinels, uv_close cleanup paths.
  // scalafix:off DisableSyntax

  private[emile] def bindInstall(
    poller: LibUVPoller,
    address: SocketAddress[IpAddress],
    options: UDPOptions
  ): Either[EmileError.Bind, UDPSocketState] =
    val handle = stdlib.calloc(1.toCSize, LibUV.uv_handle_size(LibUV.UV_UDP))
    if handle == null then throw new OutOfMemoryError("emile: uv_udp_t allocation failed")
    val initRc =
      if options.batchedReceive then LibUV.uv_udp_init_ex(poller.loop, handle, LibUV.UV_UDP_RECVMMSG.toUInt)
      else LibUV.uv_udp_init(poller.loop, handle)
    if initRc != 0 then
      stdlib.free(handle)
      Left(BindMapping.fromCode(ErrorCode(initRc)))
    else bindHandle(poller, handle, address, options)

  private[emile] def bindHandle(
    poller: LibUVPoller,
    handle: Ptr[Byte],
    address: SocketAddress[IpAddress],
    options: UDPOptions
  ): Either[EmileError.Bind, UDPSocketState] =
    val sockaddr = stdlib.calloc(1.toCSize, SockAddr.storageSize.toCSize)
    if sockaddr == null then
      LibUV.uv_close(handle, freeHandleCb)
      throw new OutOfMemoryError("emile: sockaddr allocation failed")
    val written = SockAddr.write(address, sockaddr)
    val bindRc = written.fold(_ => 0, _ => LibUV.uv_udp_bind(handle, sockaddr, bindFlags(options)))
    stdlib.free(sockaddr)
    written match
      case Left(detail) =>
        LibUV.uv_close(handle, freeHandleCb)
        Left(EmileError.Bind.InvalidAddress(detail))
      case Right(()) if bindRc != 0 =>
        LibUV.uv_close(handle, freeHandleCb)
        Left(BindMapping.fromCode(ErrorCode(bindRc)))
      case Right(()) =>
        localAddressOf(handle) match
          case Left(rc) =>
            LibUV.uv_close(handle, freeHandleCb)
            Left(if rc == 0 then EmileError.Bind.InvalidAddress("unsupported address family") else BindMapping.fromCode(ErrorCode(rc)))
          case Right(local) =>
            val buffer = Buffers.allocate(if options.batchedReceive then BatchedRecvSize else SingleRecvSize)
            Right(new UDPSocketState(LiveHandle(poller, handle), options.batchedReceive, local, buffer))
  end bindHandle

  private[emile] def bindFlags(options: UDPOptions): CUnsignedInt =
    val reuse = if options.reusePort then LibUV.UV_UDP_REUSEPORT else 0
    val ipv6 = if options.ipv6Only then LibUV.UV_UDP_IPV6ONLY else 0
    (reuse | ipv6).toUInt

  // The alloc / deliver pair a receive mode installs for the handle; the trampolines below find it.
  // alloc receives the live handle so it can size the buffer by uv_udp_using_recvmmsg.
  final private[emile] class UDPReceiver(
    val alloc: (Ptr[Byte], Ptr[LibUV.Buf]) => Unit,
    val deliver: (Ptr[Byte], CSSize, Ptr[LibUV.Buf], Ptr[Byte]) => Unit,
    // How this receive mode ends when the socket releases under it, or its callback's body throws: the
    // consuming effect's callback is failed, the stream's queue takes a terminal item. Nothing else will
    // ever wake either.
    val terminate: EmileError.IO => Unit
  ) extends Callback:
    def fault(t: Throwable): Unit = terminate(EmileError.IO.Unexpected(t))

  // A callback that finds no receiver gives libuv no room, which ends the receive there.
  private[emile] val allocCb: LibUV.AllocCB = (handle: Ptr[Byte], _: CSize, bufOut: Ptr[LibUV.Buf]) =>
    Poller.enter(handle)(noRoom(bufOut)) {
      case receiver: UDPReceiver => receiver.alloc(handle, bufOut)
      case _ => noRoom(bufOut)
    }

  private[emile] val recvCb: LibUV.UDPRecvCB = (handle: Ptr[Byte], nread: CSSize, buf: Ptr[LibUV.Buf], addr: Ptr[Byte], _: CUnsignedInt) =>
    Poller.enter(handle)(abandonReceive(handle)) {
      case receiver: UDPReceiver => receiver.deliver(handle, nread, buf, addr)
      case _ => abandonReceive(handle)
    }

  // A consume's receive callback runs the program's function, so with the pass's SIGPIPE span
  // suspended; otherwise as recvCb.
  private[emile] val consumeRecvCb: LibUV.UDPRecvCB =
    (handle: Ptr[Byte], nread: CSSize, buf: Ptr[LibUV.Buf], addr: Ptr[Byte], _: CUnsignedInt) =>
      Poller.enterUser(handle)(abandonReceive(handle)) {
        case receiver: UDPReceiver => receiver.deliver(handle, nread, buf, addr)
        case _ => abandonReceive(handle)
      }

  private[emile] def noRoom(bufOut: Ptr[LibUV.Buf]): Unit =
    bufOut._1 = fromRawPtr[Byte](Intrinsics.castLongToRawPtr(0L))
    bufOut._2 = 0.toCSize

  private[emile] def abandonReceive(handle: Ptr[Byte]): Unit =
    LibUV.uv_udp_recv_stop(handle): Unit
    Poller.of(LibUV.uv_handle_get_loop(handle))(())(p => Poller.clear(p, handle))

  // Every receive mode sizes the one buffer the same way: a full recvmmsg cluster when the handle uses
  // batched receive, else a single max datagram.
  private[emile] def datagramAlloc(state: UDPSocketState)(handle: Ptr[Byte], bufOut: Ptr[LibUV.Buf]): Unit =
    val cap = if LibUV.uv_udp_using_recvmmsg(handle) != 0 then BatchedRecvSize else SingleRecvSize
    bufOut._1 = Buffers.address(state.recvBuffer, cap)
    bufOut._2 = cap.toCSize

  // The single-receiver guard wrapping each receive entry, mirroring the socket read guard: the claim
  // is taken on the owner thread and released on every outcome. consume runs on the union channel.
  private[emile] def withReceiving[E <: Throwable, A](state: UDPSocketState)(
    body: => Eff[EmileError.IO | E, A]): Eff[EmileError.IO | E, A] =
    val acquired: Eff[EmileError.IO | E, Unit] = acquireReceiving(state)
    acquired.bracket(_ => body)(_ => releaseReceiving(state))

  private[emile] def acquireReceiving(state: UDPSocketState): Eff[EmileError.IO, Unit] =
    Eff.lift(Routing.onOwner(poller(state))(LiveHandle.tryUse(state.live, closedIo)(_ => claimReceiving(state))))

  private[emile] def claimReceiving(state: UDPSocketState): Either[EmileError.IO, Unit] =
    if state.receiving then Left(EmileError.IO.ConflictingOperation)
    else
      state.receiving = true
      Right(())

  private[emile] def releaseReceiving(state: UDPSocketState): IO[Unit] =
    Routing.onOwner(poller(state))(state.receiving = false)

  private[emile] def consumeAll[E <: Throwable](
    state: UDPSocketState,
    f: (SocketAddress[IpAddress], Slice[Read]) => Either[E, Unit]
  ): Eff[EmileError.IO | E, Unit] =
    withReceiving(state)(consumeArm(state, f))

  private[emile] def consumeArm[E <: Throwable](
    state: UDPSocketState,
    f: (SocketAddress[IpAddress], Slice[Read]) => Either[E, Unit]
  ): Eff[EmileError.IO | E, Unit] =
    Eff.asyncAttempt[EmileError.IO | E, Unit](EmileError.IO.Unexpected(_)) { cb =>
      Routing.onOwner(poller(state)):
        LiveHandle.tryUse(state.live, closedConsume(cb)): handle =>
          armReceiver(state, handle, consumeReceiver(state, cb, f))
          val rc = LibUV.uv_udp_recv_start(handle, allocCb, consumeRecvCb)
          if rc < 0 then
            clearReceiver(state, handle)
            cb(Left(IOMapping.fromCode(ErrorCode(rc))))
            None
          else stopReceiveFinaliser(state)
    }

  private[emile] def consumeReceiver[E <: Throwable](
    state: UDPSocketState,
    cb: Either[EmileError.IO | E, Unit] => Unit,
    f: (SocketAddress[IpAddress], Slice[Read]) => Either[E, Unit]
  ): UDPReceiver =
    UDPReceiver(
      terminate = error => cb(Left(error)),
      alloc = datagramAlloc(state),
      deliver = (handle, nread, buf, addr) =>
        val nreadInt = nread.toInt
        if nreadInt < 0 then
          stopReceive(state, handle)
          cb(Left(IOMapping.fromCode(ErrorCode(nreadInt))))
        // addr == NULL is the drained / recvmmsg-free sentinel: the reused buffer needs no free, so skip.
        else if addr != null then
          SockAddr.read(addr) match
            case None => () // non-INET family: not deliverable to an ip4s peer
            case Some(peer) =>
              // The program's function: its own throw fails the consume, as the boundary would.
              val outcome: Either[EmileError.IO | E, Unit] =
                try Buffers.lendAt(state.recvBuffer, buf._1, nreadInt)(view => f(peer, view))
                catch case scala.util.control.NonFatal(t) => Left(EmileError.IO.Unexpected(t))
              outcome match
                case Right(()) => () // keep the watcher armed for the next datagram
                case left =>
                  stopReceive(state, handle)
                  cb(left)
        end if
    )

  // The mutable per-stream state for the copy-out receive: the bounded queue the fs2 stream pulls, a
  // pending overflow for a batch that arrives while the queue is full, and the pause / terminate flags.
  final private[emile] class UDPReadsState(
    val state: UDPSocketState,
    val queue: BoundedQueue[IO, Either[EmileError.IO, Datagram]]
  ):
    // Touched only on the handle's loop thread.
    val pending: mutable.Queue[Either[EmileError.IO, Datagram]] = mutable.Queue.empty
    var paused: Boolean = false
    var terminated: Boolean = false

  private[emile] def receiveStream(state: UDPSocketState): EffStream[EmileError.IO, Datagram] =
    Stream.resource(receiveResource(state).absolve).flatMap(reads => Stream.repeatEval(receivePull(reads)))

  private[emile] def receiveResource(state: UDPSocketState): EffResource[EmileError.IO, UDPReadsState] =
    receivingResource(state).flatMap(_ => EffResource.make[EmileError.IO, UDPReadsState](receiveAcquire(state))(receiveRelease))

  private[emile] def receivingResource(state: UDPSocketState): EffResource[EmileError.IO, Unit] =
    EffResource.make[EmileError.IO, Unit](acquireReceiving(state))(_ => releaseReceiving(state))

  private[emile] def receiveAcquire(state: UDPSocketState): Eff[EmileError.IO, UDPReadsState] =
    Eff.lift(
      for
        queue <- BoundedQueue[IO, Either[EmileError.IO, Datagram]](ReceiveQueueCapacity)
        reads = new UDPReadsState(state, queue)
        result <- Routing.onOwner(poller(state))(receiveInstall(reads))
      yield result
    )

  private[emile] def receiveInstall(reads: UDPReadsState): Either[EmileError.IO, UDPReadsState] =
    LiveHandle.tryUse(reads.state.live, closedIo.map(_ => reads)): handle =>
      armReceiver(reads.state, handle, receiveReceiver(reads))
      val rc = LibUV.uv_udp_recv_start(handle, allocCb, recvCb)
      if rc < 0 then
        clearReceiver(reads.state, handle)
        Left(IOMapping.fromCode(ErrorCode(rc)))
      else Right(reads)

  private[emile] def receiveRelease(reads: UDPReadsState): IO[Unit] =
    Routing.onOwner(poller(reads.state))(LiveHandle.tryUse(reads.state.live, ())(handle => stopReceive(reads.state, handle)))

  private[emile] def receiveReceiver(reads: UDPReadsState): UDPReceiver =
    UDPReceiver(
      terminate = error => terminateReads(reads, error),
      alloc = datagramAlloc(reads.state),
      deliver = (handle, nread, buf, addr) =>
        val nreadInt = nread.toInt
        if nreadInt < 0 then
          reads.terminated = true
          offerOrPend(reads, Left(IOMapping.fromCode(ErrorCode(nreadInt))))
          LibUV.uv_udp_recv_stop(handle): Unit
        else if addr != null then
          SockAddr.read(addr).foreach { peer =>
            offerOrPend(reads, Right(Datagram(peer, Chunk.fromBytePtr(buf._1, nreadInt))))
            if reads.paused then LibUV.uv_udp_recv_stop(handle): Unit
          }
    )

  // Offer to the bounded queue; if it is full, stage in the pending overflow and mark paused, so a
  // recvmmsg batch that overruns the queue is not lost and the caller's next pull resumes it.
  private[emile] def offerOrPend(reads: UDPReadsState, item: Either[EmileError.IO, Datagram]): Unit =
    if !reads.queue.unsafeTryOffer(item) then
      reads.pending.enqueue(item)
      reads.paused = true

  private[emile] def receivePull(reads: UDPReadsState): Eff[EmileError.IO, Datagram] =
    Eff.lift(
      reads.queue.take.flatMap {
        case Right(dg) => Routing.onOwner(poller(reads.state))(receiveResume(reads)).as(Right(dg))
        case left => IO.pure(left)
      }
    )

  // On a pull, drain the pending overflow into the freed queue slot, then re-arm the paused watcher.
  private[emile] def receiveResume(reads: UDPReadsState): Unit =
    LiveHandle.tryUse(reads.state.live, terminateReads(reads, EmileError.IO.AlreadyClosed)): handle =>
      while reads.pending.nonEmpty && reads.queue.unsafeTryOffer(reads.pending.head) do reads.pending.dequeue(): Unit
      if reads.paused && reads.pending.isEmpty && !reads.terminated then
        reads.paused = false
        val rc = LibUV.uv_udp_recv_start(handle, allocCb, recvCb)
        if rc < 0 then terminateReads(reads, IOMapping.fromCode(ErrorCode(rc)))

  private[emile] def terminateReads(reads: UDPReadsState, err: EmileError.IO): Unit =
    if !reads.terminated then
      reads.terminated = true
      reads.queue.unsafeTryOffer(Left(err)): Unit

  private[emile] def sendDatagram(state: UDPSocketState, payload: Slice[Read], to: SocketAddress[IpAddress]): Eff[EmileError.IO, Unit] =
    Eff.attempt(
      IO.async[Unit] { cb =>
        Routing.onOwner(poller(state)):
          LiveHandle.tryUse(state.live, closedAsync(cb)): handle =>
            val sockaddr = stackalloc[Byte](SockAddr.storageSize.toCSize)
            SockAddr.write(to, sockaddr) match
              case Left(detail) => cb(Left(EmileError.IO.InvalidArgument(detail)))
              case Right(()) => submitSend(state, handle, payload, sockaddr, cb)
            None
      },
      EmileError.IO.Unexpected(_)
    )

  private[emile] def sendConnected(state: UDPSocketState, payload: Slice[Read]): Eff[EmileError.IO, Unit] =
    Eff.attempt(
      IO.async[Unit] { cb =>
        Routing.onOwner(poller(state)):
          LiveHandle.tryUse(state.live, closedAsync(cb)): handle =>
            submitSend(state, handle, payload, nullPtr[Byte], cb)
            None
      },
      EmileError.IO.Unexpected(_)
    )

  // The keep-alive is the payload Slice, held reachable across the in-flight uv_udp_send exactly as
  // the stream write path holds its buffer; libuv copies the destination into the request, so the
  // stack sockaddr need not outlive the call.
  final private[emile] class UDPSendState(
    val cb: Either[Throwable, Unit] => Unit,
    @scala.annotation.unused val keepAlive: AnyRef
  ) extends Callback:
    def fault(t: Throwable): Unit = cb(Left(EmileError.IO.Unexpected(t)))

  private[emile] def submitSend(
    state: UDPSocketState,
    handle: Ptr[Byte],
    payload: Slice[Read],
    sockaddr: Ptr[Byte],
    cb: Either[Throwable, Unit] => Unit
  ): Unit =
    val req = allocSendReq()
    val bufs = stackalloc[LibUV.Buf]()
    bufs._1 = payload.unsafePtr
    bufs._2 = payload.length.toCSize
    Poller.storeReq(poller(state), req, new UDPSendState(cb, payload))
    val rc = LibUV.uv_udp_send(req, handle, bufs, 1.toUInt, sockaddr, udpSendCb)
    if rc < 0 then
      Poller.unstoreReq(poller(state), req)
      stdlib.free(req)
      cb(Left(IOMapping.fromCode(ErrorCode(rc))))
  end submitSend

  private[emile] val udpSendCb: LibUV.UDPSendCB = (req: Ptr[Byte], status: CInt) =>
    Poller.enterFinalReq(req)(stdlib.free(req)) {
      case send: UDPSendState =>
        // A local close flushes queued sends with UV_ECANCELED; report it as AlreadyClosed, not a fault.
        if status == ErrorCode.ECANCELED.value then send.cb(Left(EmileError.IO.AlreadyClosed))
        else if status < 0 then send.cb(Left(IOMapping.fromCode(ErrorCode(status))))
        else send.cb(Right(()))
      case _ => ()
    }

  private[emile] def trySendDatagram(
    state: UDPSocketState,
    payload: Slice[Read],
    to: SocketAddress[IpAddress]): Eff[EmileError.IO, Boolean] =
    Eff.lift(
      Routing.onOwner(poller(state)):
        LiveHandle.tryUse[Either[EmileError.IO, Boolean]](state.live, closedBool): handle =>
          val sockaddr = stackalloc[Byte](SockAddr.storageSize.toCSize)
          SockAddr.write(to, sockaddr).left.map(EmileError.IO.InvalidArgument(_)).flatMap(_ => trySendResult(handle, payload, sockaddr))
    )

  private[emile] def trySendConnected(state: UDPSocketState, payload: Slice[Read]): Eff[EmileError.IO, Boolean] =
    Eff.lift(
      Routing.onOwner(poller(state)):
        LiveHandle.tryUse[Either[EmileError.IO, Boolean]](state.live, closedBool)(handle => trySendResult(handle, payload, nullPtr[Byte]))
    )

  private[emile] def trySendResult(handle: Ptr[Byte], payload: Slice[Read], sockaddr: Ptr[Byte]): Either[EmileError.IO, Boolean] =
    val bufs = stackalloc[LibUV.Buf]()
    bufs._1 = payload.unsafePtr
    bufs._2 = payload.length.toCSize
    val rc = LibUV.uv_udp_try_send(handle, bufs, 1.toUInt, sockaddr)
    // rc >= 0 is the byte count accepted; UV_EAGAIN is a full buffer or a still-pending async send.
    if rc >= 0 then Right(true)
    else if rc == ErrorCode.EAGAIN.value then Right(false)
    else Left(IOMapping.fromCode(ErrorCode(rc)))

  private[emile] def trySendBatch(state: UDPSocketState, datagrams: Seq[(Slice[Read], SocketAddress[IpAddress])]): Eff[EmileError.IO, Int] =
    if datagrams.isEmpty then Eff.succeed(0)
    else
      datagrams.iterator.map((_, to) => SockAddr.check(to)).collectFirst { case Left(detail) => detail } match
        case Some(detail) => Eff.fail(EmileError.IO.InvalidArgument(detail))
        case None => trySendChecked(state, datagrams)

  private[emile] def trySendChecked(
    state: UDPSocketState,
    datagrams: Seq[(Slice[Read], SocketAddress[IpAddress])]): Eff[EmileError.IO, Int] =
    Eff.lift(
      Routing.onOwner(poller(state)):
        // The handle is bound by construction, so uv_udp_try_send2's fd != -1 precondition holds -
        // the uniform pre-flight over the O3 divergence with uv_udp_try_send.
        LiveHandle.tryUse[Either[EmileError.IO, Int]](state.live, closedInt)(handle => trySend2(handle, datagrams))
    )

  private[emile] def trySend2(handle: Ptr[Byte], datagrams: Seq[(Slice[Read], SocketAddress[IpAddress])]): Either[EmileError.IO, Int] =
    val n = datagrams.size
    // uv_udp_try_send2 reads these only during the synchronous sendmmsg, so heap blocks freed right
    // after suffice; the payload bytes stay reachable through the in-scope datagrams sequence.
    val bufBlock = stdlib.calloc(n.toCSize, sizeof[LibUV.Buf])
    val bufPtrs = stdlib.calloc(n.toCSize, sizeof[Ptr[LibUV.Buf]])
    val nbufs = stdlib.calloc(n.toCSize, sizeof[CUnsignedInt])
    val addrBlock = stdlib.calloc(n.toCSize, SockAddr.storageSize.toCSize)
    val addrPtrs = stdlib.calloc(n.toCSize, sizeof[Ptr[Byte]])
    if bufBlock == null || bufPtrs == null || nbufs == null || addrBlock == null || addrPtrs == null then
      throw new OutOfMemoryError("emile: uv_udp_try_send2 batch allocation failed")
    val bufs = bufBlock.asInstanceOf[Ptr[LibUV.Buf]]
    val bufPtrArr = bufPtrs.asInstanceOf[Ptr[Ptr[LibUV.Buf]]]
    val nbufArr = nbufs.asInstanceOf[Ptr[CUnsignedInt]]
    val addrArr = addrPtrs.asInstanceOf[Ptr[Ptr[Byte]]]
    var i = 0
    val it = datagrams.iterator
    while it.hasNext do
      val (slice, to) = it.next()
      val buf = bufs + i
      buf._1 = slice.unsafePtr
      buf._2 = slice.length.toCSize
      bufPtrArr(i) = buf
      nbufArr(i) = 1.toUInt
      val addr = addrBlock + i.toLong * SockAddr.storageSize
      // trySendBatch checked every address, so none is refused here.
      SockAddr.write(to, addr): Unit
      addrArr(i) = addr
      i += 1
    val rc = LibUV.uv_udp_try_send2(handle, n.toUInt, bufPtrArr, nbufArr, addrArr, 0.toUInt)
    stdlib.free(bufBlock)
    stdlib.free(bufPtrs)
    stdlib.free(nbufs)
    stdlib.free(addrBlock)
    stdlib.free(addrPtrs)
    // rc is the count sent; a whole-batch EAGAIN is 0 sent; a negative is a first-datagram failure.
    if rc >= 0 then Right(rc)
    else if rc == ErrorCode.EAGAIN.value then Right(0)
    else Left(IOMapping.fromCode(ErrorCode(rc)))
  end trySend2

  private[emile] def connectPeer(state: UDPSocketState, peer: SocketAddress[IpAddress]): Eff[EmileError.IO, Unit] =
    Eff.lift(
      Routing.onOwner(poller(state)):
        LiveHandle.tryUse(state.live, closedIo): handle =>
          val sockaddr = stackalloc[Byte](SockAddr.storageSize.toCSize)
          SockAddr
            .write(peer, sockaddr)
            .left
            .map(EmileError.IO.InvalidArgument(_))
            .flatMap(_ => resultOf(LibUV.uv_udp_connect(handle, sockaddr)))
    )

  private[emile] def disconnectPeer(state: UDPSocketState): Eff[EmileError.IO, Unit] =
    Eff.lift(
      Routing.onOwner(poller(state))(LiveHandle.tryUse(state.live, closedIo)(handle => resultOf(LibUV.uv_udp_connect(handle, nullPtr[Byte]))))
    )

  private[emile] def peerAddressOf(state: UDPSocketState): Eff[EmileError.IO, SocketAddress[IpAddress]] =
    Eff.lift(Routing.onOwner(poller(state))(LiveHandle.tryUse(state.live, closedPeer)(readPeer)))

  private[emile] def readPeer(handle: Ptr[Byte]): Either[EmileError.IO, SocketAddress[IpAddress]] =
    val storage = stackalloc[Byte](SockAddr.storageSize.toCSize)
    val nameLen = stackalloc[CInt]()
    !nameLen = SockAddr.storageSize
    val rc = LibUV.uv_udp_getpeername(handle, storage, nameLen)
    if rc != 0 then Left(IOMapping.fromCode(ErrorCode(rc)))
    else SockAddr.read(storage).toRight(EmileError.IO.Unexpected(new IllegalStateException("emile: unsupported UDP address family")))

  // An IPv6 group's membership is set by interface index on the descriptor: libuv reads an IPv6
  // interface only as text, and answers an index, or a name no interface has, as the kernel's choice.
  // An IPv4 group keeps libuv's address text, which inet_pton reads whole.
  private[emile] def membership(
    state: UDPSocketState,
    group: IpAddress,
    interface: Option[IpAddress],
    action: Int
  ): Eff[EmileError.IO, Unit] =
    group match
      case v6: Ipv6Address =>
        interfaceIndex(interface).fold(
          Eff.fail(_),
          index => onDescriptor(state)(fd => resultOf(MulticastPlatform.membership(fd, v6.toBytes, index, action == LibUV.UV_JOIN_GROUP)))
        )
      case _ =>
        texts(addressText("group", group), interfaceText(interface)) { (g, i) =>
          onLive(state)(handle => resultOf(LibUV.uv_udp_set_membership(handle, g.unsafePtr, cOrNull(i), action)))
        }

  private[emile] def sourceMembership(
    state: UDPSocketState,
    group: IpAddress,
    source: IpAddress,
    interface: Option[IpAddress],
    action: Int
  ): Eff[EmileError.IO, Unit] =
    (group, source) match
      case (g: Ipv6Address, s: Ipv6Address) =>
        interfaceIndex(interface).fold(
          Eff.fail(_),
          index =>
            onDescriptor(state)(fd =>
              resultOf(MulticastPlatform.sourceMembership(fd, g.toBytes, s.toBytes, index, action == LibUV.UV_JOIN_GROUP))
            )
        )
      case (_: Ipv6Address, _) => Eff.fail(EmileError.IO.InvalidArgument(s"the source $source is IPv4, and the group $group IPv6"))
      case _ =>
        texts(addressText("group", group), interfaceText(interface)) { (g, i) =>
          addressText("source", source).fold(
            Eff.fail(_),
            src =>
              onLive(state)(handle => resultOf(LibUV.uv_udp_set_source_membership(handle, g.unsafePtr, cOrNull(i), src.unsafePtr, action)))
          )
        }

  // The sending interface: an IPv6 one by index, as a membership's is; an IPv4 one as libuv's text.
  private[emile] def multicastInterface(state: UDPSocketState, interface: IpAddress): Eff[EmileError.IO, Unit] =
    interface match
      case v6: Ipv6Address =>
        interfaceIndex(Some(v6)).fold(Eff.fail(_), index => onDescriptor(state)(fd => resultOf(MulticastPlatform.interface(fd, index))))
      case _ =>
        addressText("interface", interface).fold(
          Eff.fail(_),
          text => onLive(state)(handle => resultOf(LibUV.uv_udp_set_multicast_interface(handle, text.unsafePtr)))
        )

  // An IPv6 group's interface as an index: none for the kernel's choice, else the zone of an IPv6 address,
  // through the one lookup every zone takes. A lookup that itself failed is the system's error.
  private[emile] def interfaceIndex(interface: Option[IpAddress]): Either[EmileError.IO, Int] =
    interface match
      case None => Right(0)
      case Some(v6: Ipv6Address) =>
        v6.scopeId match
          case None => Left(EmileError.IO.InvalidArgument(s"the interface $v6 names no interface: an IPv6 group's interface is its zone"))
          case Some(zone) =>
            ZoneScope.of(zone).left.map {
              case ZoneRefusal.Failed(code) => EmileError.IO.System(code)
              case refusal => EmileError.IO.InvalidArgument(ZoneScope.detail(zone, refusal))
            }
      case Some(other) => Left(EmileError.IO.InvalidArgument(s"the interface $other is IPv4, and an IPv6 group's interface is an IPv6 zone"))

  private[emile] def onDescriptor(state: UDPSocketState)(f: Int => Either[EmileError.IO, Unit]): Eff[EmileError.IO, Unit] =
    onLive(state) { handle =>
      val fd = stackalloc[CInt]()
      val rc = LibUV.uv_fileno(handle, fd)
      if rc != 0 then Left(IOMapping.fromCode(ErrorCode(rc))) else f(!fd)
    }

  private[emile] def onLive(state: UDPSocketState)(f: Ptr[Byte] => Either[EmileError.IO, Unit]): Eff[EmileError.IO, Unit] =
    Eff.lift(Routing.onOwner(poller(state))(LiveHandle.tryUse(state.live, closedIo)(f)))

  // An address as C text: an IpAddress renders without U+0000, so this door's refusal is unreachable,
  // but text reaches C only through it.
  private[emile] def addressText(what: String, address: IpAddress): Either[EmileError.IO, CText] =
    CTexts.of(what, address.toString)(EmileError.IO.InvalidArgument(_))

  // The interface address as C text, or none for the kernel-chosen interface.
  private[emile] def interfaceText(interface: Option[IpAddress]): Either[EmileError.IO, Option[CText]] =
    interface.fold(Right(None))(a => addressText("interface", a).map(Some(_)))

  private[emile] def texts[A, B](a: Either[EmileError.IO, A], b: Either[EmileError.IO, B])(
    f: (A, B) => Eff[EmileError.IO, Unit]): Eff[EmileError.IO, Unit] =
    a.flatMap(x => b.map(y => (x, y))).fold(Eff.fail(_), (x, y) => f(x, y))

  private[emile] def cOrNull(text: Option[CText]): CString = text.fold(nullPtr[CChar])(_.unsafePtr)

  private[emile] def optionCall(state: UDPSocketState)(call: Ptr[Byte] => CInt): Eff[EmileError.IO, Unit] =
    Eff.lift(Routing.onOwner(poller(state))(LiveHandle.tryUse(state.live, closedIo)(handle => resultOf(call(handle)))))

  private[emile] def ttlCall(state: UDPSocketState, ttl: Int)(call: Ptr[Byte] => CInt): Eff[EmileError.IO, Unit] =
    if ttl < 1 || ttl > 255 then Eff.fail(EmileError.IO.InvalidArgument(s"TTL must be between 1 and 255, was $ttl"))
    else optionCall(state)(call)

  private[emile] def resultOf(rc: Int): Either[EmileError.IO, Unit] =
    if rc < 0 then Left(IOMapping.fromCode(ErrorCode(rc))) else Right(())

  private[emile] def localAddressOf(handle: Ptr[Byte]): Either[Int, SocketAddress[IpAddress]] =
    val storage = stackalloc[Byte](SockAddr.storageSize.toCSize)
    val nameLen = stackalloc[CInt]()
    !nameLen = SockAddr.storageSize
    val rc = LibUV.uv_udp_getsockname(handle, storage, nameLen)
    if rc != 0 then Left(rc) else SockAddr.read(storage).toRight(0)

  private[emile] def armReceiver(state: UDPSocketState, handle: Ptr[Byte], receiver: UDPReceiver): Unit =
    Poller.store(poller(state), handle, receiver)
    state.receiveTerminate = receiver.terminate

  private[emile] def clearReceiver(state: UDPSocketState, handle: Ptr[Byte]): Unit =
    Poller.clear(poller(state), handle)
    state.receiveTerminate = null

  private[emile] def stopReceive(state: UDPSocketState, handle: Ptr[Byte]): Unit =
    LibUV.uv_udp_recv_stop(handle): Unit
    clearReceiver(state, handle)

  private[emile] def stopReceiveFinaliser(state: UDPSocketState): Option[IO[Unit]] =
    Some(Routing.onOwner(poller(state))(LiveHandle.tryUse(state.live, ())(handle => stopReceive(state, handle))))

  private[emile] def poller(state: UDPSocketState): LibUVPoller = LiveHandle.poller(state.live)

  private[emile] val closedIo: Either[EmileError.IO, Unit] = Left(EmileError.IO.AlreadyClosed)
  private[emile] val closedBool: Either[EmileError.IO, Boolean] = Left(EmileError.IO.AlreadyClosed)
  private[emile] val closedInt: Either[EmileError.IO, Int] = Left(EmileError.IO.AlreadyClosed)
  private[emile] val closedPeer: Either[EmileError.IO, SocketAddress[IpAddress]] = Left(EmileError.IO.AlreadyClosed)

  private[emile] def closedAsync[A](cb: Either[Throwable, A] => Unit): Option[IO[Unit]] =
    cb(Left(EmileError.IO.AlreadyClosed))
    Option.empty[IO[Unit]]

  private[emile] def closedConsume[E <: Throwable](cb: Either[EmileError.IO | E, Unit] => Unit): Option[IO[Unit]] =
    cb(Left(EmileError.IO.AlreadyClosed))
    Option.empty[IO[Unit]]

  private[emile] def allocSendReq(): Ptr[Byte] =
    val req = stdlib.calloc(1.toCSize, LibUV.uv_req_size(LibUV.UV_UDP_SEND))
    if req == null then throw new OutOfMemoryError("emile: uv_udp_send_t allocation failed")
    else req

  private[emile] def nullPtr[T]: Ptr[T] = fromRawPtr(Intrinsics.castLongToRawPtr(0L))

  private[emile] val freeHandleCb: LibUV.CloseCB = Routing.freeHandleCb

  // The socket state behind a UDP socket, for the seams that lend and take its bytes.

  // scalafix:on DisableSyntax

end UDPSocketCore
