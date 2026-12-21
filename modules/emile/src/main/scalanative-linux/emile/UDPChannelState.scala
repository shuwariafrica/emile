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

import scala.scalanative.libc.errno as libcErrno
import scala.scalanative.libc.stdlib
import scala.scalanative.posix.errno as posixErrno
import scala.scalanative.runtime.Intrinsics
import scala.scalanative.runtime.fromRawPtr
import scala.scalanative.unsafe.*
import scala.scalanative.unsafe.Ptr
import scala.scalanative.unsigned.*
import scala.util.boundary
import scala.util.boundary.break

import boilerplate.NativeBuffer
import boilerplate.Read
import boilerplate.Slice
import boilerplate.effect.Eff
import boilerplate.effect.EffResource
import boilerplate.stream.EffStream
import cats.effect.IO
import cats.effect.std.unsafe.BoundedQueue
import fs2.Chunk
import fs2.Stream
import com.comcast.ip4s.IpAddress
import com.comcast.ip4s.Ipv4Address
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
import emile.unsafe.UDPSys

// The per-channel state: the uv_poll_t handle (guarded for close), the owned raw fd and its address
// family, the probed capabilities, whether PKTINFO is on, the bind address, and the persistent
// recvmmsg scatter/gather buffers with the single-receiver guard.
final private[emile] class UDPChannelState(
  val live: LiveHandle,
  val fd: Int,
  val family: Int,
  val dualStack: Boolean,
  val caps: ChannelCaps,
  val localAddress: SocketAddress[IpAddress],
  val mmsgVec: Ptr[Byte],
  val iovs: Ptr[Byte],
  val names: Ptr[Byte],
  val ctls: Ptr[Byte],
  val dataBuffer: NativeBuffer,
  val data: Ptr[Byte]
):
  var receiving: Boolean = false // scalafix:ok DisableSyntax.var

// UDPChannel's implementation, outside capture checking as every lending seam's implementation is: its
// callbacks and receivers are closures the loop thread holds.
private[emile] object UDPChannelCore:

  // Batched receive: VLEN messages per recvmmsg, each with a full max-datagram data slot (a GRO
  // coalesced buffer is one receive, up to the 64 KiB max) and its own control block for the
  // ECN / PKTINFO / GRO cmsgs.
  private[emile] inline val VLEN = 16

  // recvmmsg calls per readiness: 32 datagrams, libuv's own bound for its UDP receive (udp.c, "Prevent
  // loop starvation").
  private inline val DrainCalls = 2
  private[emile] inline val PerMsgData = 65536
  private[emile] inline val PerMsgCtl = 256
  // Send control block per datagram: an ECN cmsg (24) + an IPv6 PKTINFO cmsg (40) + a GSO cmsg (24).
  private[emile] inline val SendCtlMax = 128
  private[emile] inline val ReceiveQueueCapacity = 256

  private[emile] def bind(address: SocketAddress[IpAddress], config: ChannelConfig): EffResource[EmileError.Bind, UDPChannelState] =
    EffResource.make[EmileError.Bind, UDPChannelState](bindAcquire(address, config))(channel => release(channel))

  private[emile] def bindAcquire(address: SocketAddress[IpAddress], config: ChannelConfig): Eff[EmileError.Bind, UDPChannelState] =
    Eff.attempt(
      for
        poller <- LibUVPollingSystem.currentPoller
        result <- Routing.onOwner(poller)(construct(poller, address, config))
        channel <- IO.fromEither(result)
      yield channel,
      EmileError.Bind.Unexpected(_)
    )

  // FFI: fd / handle / buffer allocation and null-checks, cmsg pointer arithmetic, recvmmsg / sendmmsg
  // vector construction, C-bridge asInstanceOf recoveries.
  // scalafix:off DisableSyntax

  private[emile] def construct(
    poller: LibUVPoller,
    address: SocketAddress[IpAddress],
    config: ChannelConfig
  ): Either[EmileError.Bind, UDPChannelState] =
    val family = address.host.fold(_ => UDPSys.AF_INET, _ => UDPSys.AF_INET6)
    val fd = UDPSys.socket(family, UDPSys.SOCK_DGRAM | UDPSys.SOCK_NONBLOCK | UDPSys.SOCK_CLOEXEC, 0)
    if fd < 0 then Left(BindMapping.fromCode(ErrorCode(-libcErrno.errno)))
    else
      configureSocket(fd, family, config) match
        case Left(error) =>
          UDPSys.close(fd): Unit
          Left(error)
        case Right(()) => bindSocket(poller, fd, family, address, config)

  private[emile] def bindSocket(
    poller: LibUVPoller,
    fd: Int,
    family: Int,
    address: SocketAddress[IpAddress],
    config: ChannelConfig
  ): Either[EmileError.Bind, UDPChannelState] =
    val sockaddr = stackalloc[Byte](SockAddr.storageSize.toCSize)
    SockAddr.write(address, sockaddr) match
      case Left(detail) =>
        UDPSys.close(fd): Unit
        Left(EmileError.Bind.InvalidAddress(detail))
      case Right(()) =>
        if UDPSys.bind(fd, sockaddr, sockaddrLen(address).toUInt) != 0 then
          val err = -libcErrno.errno
          UDPSys.close(fd): Unit
          Left(BindMapping.fromCode(ErrorCode(err)))
        else
          readLocalAddress(fd) match
            case Left(rc) =>
              UDPSys.close(fd): Unit
              Left(if rc == 0 then EmileError.Bind.InvalidAddress("unsupported address family") else BindMapping.fromCode(ErrorCode(rc)))
            case Right(local) => installPoll(poller, fd, family, local, config)
  end bindSocket

  private[emile] def installPoll(
    poller: LibUVPoller,
    fd: Int,
    family: Int,
    local: SocketAddress[IpAddress],
    config: ChannelConfig
  ): Either[EmileError.Bind, UDPChannelState] =
    val caps = probeCaps(fd, config)
    val handle = stdlib.calloc(1.toCSize, LibUV.uv_handle_size(LibUV.UV_POLL))
    if handle == null then
      UDPSys.close(fd): Unit
      throw new OutOfMemoryError("emile: uv_poll_t allocation failed")
    val rc = LibUV.uv_poll_init(poller.loop, handle, fd)
    if rc != 0 then
      stdlib.free(handle)
      UDPSys.close(fd): Unit
      Left(BindMapping.fromCode(ErrorCode(rc)))
    else
      val state = allocateState(LiveHandle(poller, handle), fd, family, caps, local)
      Right(state)
  end installPoll

  private[emile] def allocateState(
    live: LiveHandle,
    fd: Int,
    family: Int,
    caps: ChannelCaps,
    local: SocketAddress[IpAddress]
  ): UDPChannelState =
    val mmsgVec = stdlib.calloc(VLEN.toCSize, sizeof[UDPSys.Mmsghdr])
    val iovs = stdlib.calloc(VLEN.toCSize, sizeof[UDPSys.Iovec])
    val names = stdlib.calloc(VLEN.toCSize, SockAddr.storageSize.toCSize)
    val ctls = stdlib.calloc(VLEN.toCSize, PerMsgCtl.toCSize)
    if mmsgVec == null || iovs == null || names == null || ctls == null then
      throw new OutOfMemoryError("emile: UDPChannelState receive buffer allocation failed")
    // The datagram bytes are lent to the consumer, so they live in a collector-managed buffer; the
    // headers and control blocks are never lent and stay C memory. Never grown, so its address holds.
    val dataBuffer = Buffers.allocate(VLEN * PerMsgData)
    val data = Buffers.address(dataBuffer, VLEN * PerMsgData)
    val dualStack = family == UDPSys.AF_INET6 && getInt(fd, UDPSys.IPPROTO_IPV6, UDPSys.IPV6_V6ONLY).contains(0)
    val state = new UDPChannelState(live, fd, family, dualStack, caps, local, mmsgVec, iovs, names, ctls, dataBuffer, data)
    initRecvVec(state)
    state
  end allocateState

  // ECN reception is always requested (cheap, required by the profile); PKTINFO, GRO, PMTUD, and
  // SO_REUSEPORT are applied per config. GSO / GRO support is probed separately (probeCaps); a failure
  // to apply a requested feature that is core to the channel fails the bind, GRO does not (it is an
  // optimisation).
  private[emile] def configureSocket(fd: Int, family: Int, config: ChannelConfig): Either[EmileError.Bind, Unit] =
    boundary:
      if config.reusePort then require(fd, UDPSys.SOL_SOCKET, UDPSys.SO_REUSEPORT, 1)
      if family == UDPSys.AF_INET then
        require(fd, UDPSys.IPPROTO_IP, UDPSys.IP_RECVTOS, 1)
        if config.pktinfo then require(fd, UDPSys.IPPROTO_IP, UDPSys.IP_PKTINFO, 1)
        require(fd, UDPSys.IPPROTO_IP, UDPSys.IP_MTU_DISCOVER, pmtudValue(config.pmtud))
      else
        require(fd, UDPSys.IPPROTO_IPV6, UDPSys.IPV6_RECVTCLASS, 1)
        if config.pktinfo then require(fd, UDPSys.IPPROTO_IPV6, UDPSys.IPV6_RECVPKTINFO, 1)
        require(fd, UDPSys.IPPROTO_IPV6, UDPSys.IPV6_MTU_DISCOVER, pmtudValue(config.pmtud))
        if config.pmtud != PmtudMode.Dont then require(fd, UDPSys.IPPROTO_IPV6, UDPSys.IPV6_DONTFRAG, 1)
      if config.gro then setInt(fd, UDPSys.SOL_UDP, UDPSys.UDP_GRO, 1): Unit
      Right(())

  // A setsockopt that must succeed, breaking the enclosing boundary with a typed Bind error otherwise.
  private[emile] def require(fd: Int, level: Int, option: Int, value: Int)(using boundary.Label[Either[EmileError.Bind, Unit]]): Unit =
    if setInt(fd, level, option, value) != 0 then break(Left(BindMapping.fromCode(ErrorCode(-libcErrno.errno))))

  private[emile] def probeCaps(fd: Int, config: ChannelConfig): ChannelCaps =
    // Detection sets UDP_SEGMENT to 0 (the default), so it leaves per-socket GSO off - sends carry the
    // segment size per datagram via cmsg instead.
    val gso = setInt(fd, UDPSys.SOL_UDP, UDPSys.UDP_SEGMENT, 0) == 0
    // GRO was applied in configureSocket only when requested; probe support directly here.
    val gro = setInt(fd, UDPSys.SOL_UDP, UDPSys.UDP_GRO, if config.gro then 1 else 0) == 0
    ChannelCaps(gso, gro, if gso then kernelMaxGsoSegments else 1)

  private[emile] def setInt(fd: Int, level: Int, option: Int, value: Int): Int =
    val cell = stackalloc[CInt]()
    !cell = value
    UDPSys.setsockopt(fd, level, option, cell.asInstanceOf[Ptr[Byte]], sizeof[CInt].toUInt)

  private[emile] def getInt(fd: Int, level: Int, option: Int): Either[Int, Int] =
    val cell = stackalloc[CInt]()
    val len = stackalloc[CUnsignedInt]()
    !len = sizeof[CInt].toUInt
    val rc = UDPSys.getsockopt(fd, level, option, cell.asInstanceOf[Ptr[Byte]], len)
    if rc != 0 then Left(-libcErrno.errno) else Right(!cell)

  private[emile] def pmtudValue(mode: PmtudMode): Int = mode match
    case PmtudMode.Dont => UDPSys.IP_PMTUDISC_DONT
    case PmtudMode.Want => UDPSys.IP_PMTUDISC_WANT
    case PmtudMode.Do => UDPSys.IP_PMTUDISC_DO
    case PmtudMode.Probe => UDPSys.IP_PMTUDISC_PROBE

  private[emile] def readLocalAddress(fd: Int): Either[Int, SocketAddress[IpAddress]] =
    val storage = stackalloc[Byte](SockAddr.storageSize.toCSize)
    val len = stackalloc[CUnsignedInt]()
    !len = SockAddr.storageSize.toUInt
    val rc = UDPSys.getsockname(fd, storage, len)
    if rc != 0 then Left(-libcErrno.errno) else SockAddr.read(storage).toRight(0)

  private[emile] def sockaddrLen(address: SocketAddress[IpAddress]): Int =
    address.host.fold(_ => 16, _ => 28)

  // UDP_MAX_SEGMENTS is a kernel-global constant, so it is measured once per process: a self-connected
  // loopback socket accepts a GSO send of up to that many one-byte segments and rejects more with
  // EINVAL. The largest accepted power of two is the cap (the kernel value is a power of two).
  private[emile] lazy val kernelMaxGsoSegments: Int = measureMaxGsoSegments()

  private[emile] def measureMaxGsoSegments(): Int =
    val fd = UDPSys.socket(UDPSys.AF_INET, UDPSys.SOCK_DGRAM, 0)
    if fd < 0 then 1
    else
      // A sockaddr_in for 127.0.0.1:0: family @0, port 0 @2, address bytes @4.
      val addr = stackalloc[Byte](16.toCSize)
      !addr.asInstanceOf[Ptr[CUnsignedShort]] = UDPSys.AF_INET.toUShort
      addr(4) = 127.toByte; addr(5) = 0.toByte; addr(6) = 0.toByte; addr(7) = 1.toByte
      val bound = UDPSys.bind(fd, addr, 16.toUInt) == 0
      val len = stackalloc[CUnsignedInt](); !len = 16.toUInt
      val named = UDPSys.getsockname(fd, addr, len) == 0
      val connected = named && UDPSys.connect(fd, addr, 16.toUInt) == 0
      val result =
        if bound && connected then
          var candidate = 1024
          var found = 1
          while candidate >= 1 && found == 1 do if gsoSendAccepts(fd, candidate) then found = candidate else candidate = candidate / 2
          found
        else 1
      UDPSys.close(fd): Unit
      result
    end if
  end measureMaxGsoSegments

  // A GSO send of `segments` one-byte segments to the self-connected fd; true unless the kernel rejects
  // it (EINVAL for exceeding UDP_MAX_SEGMENTS).
  private[emile] def gsoSendAccepts(fd: Int, segments: Int): Boolean =
    val payload = stdlib.calloc(segments.toCSize, 1.toCSize)
    val iov = stackalloc[UDPSys.Iovec]()
    iov._1 = payload
    iov._2 = segments.toCSize
    val ctl = stackalloc[Byte](24.toCSize)
    writeCmsgU16(ctl, UDPSys.SOL_UDP, UDPSys.UDP_SEGMENT, 1)
    val mh = stackalloc[UDPSys.Msghdr]()
    mh._1 = nullPtr[Byte]; mh._2 = 0.toUInt; mh._3 = iov; mh._4 = 1.toUSize
    mh._5 = ctl; mh._6 = cmsgSpace(2).toCSize; mh._7 = 0
    val mv = stackalloc[UDPSys.Mmsghdr]()
    val hdr = mv.at1
    hdr._1 = mh._1; hdr._2 = mh._2; hdr._3 = mh._3; hdr._4 = mh._4; hdr._5 = mh._5; hdr._6 = mh._6; hdr._7 = mh._7
    val rc = UDPSys.sendmmsg(fd, mv.asInstanceOf[Ptr[Byte]], 1.toUInt, UDPSys.MSG_DONTWAIT | UDPSys.MSG_NOSIGNAL)
    stdlib.free(payload)
    rc >= 0
  end gsoSendAccepts

  // Receive-vector layout, set once: each message points at its data slot, name slot, and control
  // slot; only the name and control lengths are reset before each recvmmsg (the kernel shrinks them).
  private[emile] def initRecvVec(state: UDPChannelState): Unit =
    val mmsg = state.mmsgVec.asInstanceOf[Ptr[UDPSys.Mmsghdr]]
    val iov = state.iovs.asInstanceOf[Ptr[UDPSys.Iovec]]
    var k = 0
    while k < VLEN do
      val io = iov + k
      io._1 = state.data + k.toLong * PerMsgData
      io._2 = PerMsgData.toCSize
      val h = (mmsg + k).at1
      h._1 = state.names + k.toLong * SockAddr.storageSize
      h._2 = SockAddr.storageSize.toUInt
      h._3 = io
      h._4 = 1.toUSize
      h._5 = state.ctls + k.toLong * PerMsgCtl
      h._6 = PerMsgCtl.toCSize
      h._7 = 0
      k += 1
  end initRecvVec

  private[emile] def resetRecvVec(state: UDPChannelState): Unit =
    val mmsg = state.mmsgVec.asInstanceOf[Ptr[UDPSys.Mmsghdr]]
    var k = 0
    while k < VLEN do
      val h = (mmsg + k).at1
      h._2 = SockAddr.storageSize.toUInt
      h._6 = PerMsgCtl.toCSize
      k += 1

  private[emile] def consumeChannel[E <: Throwable](
    channel: UDPChannelState,
    f: (Slice[Read], Envelope) => Either[E, Unit]): Eff[EmileError.IO | E, Unit] =
    withReceiving(channel)(consumeLoop(channel, f))

  private[emile] def consumeLoop[E <: Throwable](
    channel: UDPChannelState,
    f: (Slice[Read], Envelope) => Either[E, Unit]): Eff[EmileError.IO | E, Unit] =
    awaitReadable(channel)
      .flatMap(_ =>
        Eff.lift(
          Routing.onOwner(poller(channel))(
            LiveHandle.tryUse[Either[EmileError.IO | E, Unit]](channel.live, closedIo)(_ => drainReadable(channel, f))
          )
        )
      )
      .flatMap(_ => consumeLoop(channel, f))

  // Drains at most DrainCalls recvmmsg calls per readiness, delivering each (GRO-split) Inbound to f on
  // the loop thread, then returns: a peer that keeps the queue full would otherwise hold the loop, and
  // the level-triggered poll the next await re-arms fires again while datagrams remain. Right = drained,
  // re-arm; Left = stop with the error.
  private[emile] def drainReadable[E <: Throwable](
    channel: UDPChannelState,
    f: (Slice[Read], Envelope) => Either[E, Unit]): Either[EmileError.IO | E, Unit] =
    var calls = 0
    boundary:
      while true do
        resetRecvVec(channel)
        val got = UDPSys.recvmmsg(channel.fd, channel.mmsgVec, VLEN.toUInt, UDPSys.MSG_DONTWAIT, nullPtr[Byte])
        if got < 0 then
          val err = libcErrno.errno
          if err == posixErrno.EAGAIN || err == posixErrno.EWOULDBLOCK then break(Right(()))
          else break(Left(IOMapping.fromCode(ErrorCode(-err))))
        else
          var k = 0
          while k < got do
            deliverMessage(channel, k, f) match
              case Right(()) => ()
              case left => break(left)
            k += 1
          calls += 1
          if got < VLEN || calls == DrainCalls then break(Right(()))
      end while
      Right(())
  end drainReadable

  private[emile] def deliverMessage[E <: Throwable](
    channel: UDPChannelState,
    k: Int,
    f: (Slice[Read], Envelope) => Either[E, Unit]
  ): Either[EmileError.IO | E, Unit] =
    val mmsg = channel.mmsgVec.asInstanceOf[Ptr[UDPSys.Mmsghdr]]
    val len = (mmsg + k)._2.toInt
    val h = (mmsg + k).at1
    SockAddr.read(h._1) match
      case None => Right(()) // non-INET family: not deliverable to an ip4s peer
      case Some(peer) =>
        val parsed = parseControl(h._5, h._6.toLong)
        val dataPtr = channel.data + k.toLong * PerMsgData
        deliverSplit(channel, dataPtr, len, peer, parsed.ecn, parsed.local, parsed.groSegment, f)

  private[emile] def deliverSplit[E <: Throwable](
    channel: UDPChannelState,
    dataPtr: Ptr[Byte],
    len: Int,
    peer: SocketAddress[IpAddress],
    ecn: ECN,
    local: Option[LocalInfo],
    groSegment: Int,
    f: (Slice[Read], Envelope) => Either[E, Unit]
  ): Either[EmileError.IO | E, Unit] =
    if groSegment > 0 && len > groSegment then
      boundary:
        var off = 0
        while off < len do
          val seg = math.min(groSegment, len - off)
          deliverOne(channel, dataPtr + off, seg, peer, ecn, local, f) match
            case Right(()) => ()
            case left => break(left)
          off += seg
        Right(())
    else deliverOne(channel, dataPtr, len, peer, ecn, local, f)

  private[emile] def deliverOne[E <: Throwable](
    channel: UDPChannelState,
    ptr: Ptr[Byte],
    len: Int,
    peer: SocketAddress[IpAddress],
    ecn: ECN,
    local: Option[LocalInfo],
    f: (Slice[Read], Envelope) => Either[E, Unit]
  ): Either[EmileError.IO | E, Unit] =
    // The program's function: its own throw fails the consume, as the boundary would.
    try Buffers.lendAt(channel.dataBuffer, ptr, len)(view => f(view, Envelope(peer, ecn, local)))
    catch case scala.util.control.NonFatal(t) => Left(EmileError.IO.Unexpected(t))

  // The parsed ancillary data of one received datagram.
  final private[emile] case class Control(ecn: ECN, local: Option[LocalInfo], groSegment: Int)

  private[emile] def parseControl(ctl: Ptr[Byte], controllen: Long): Control =
    var ecn = ECN.NotEct
    var local = Option.empty[LocalInfo]
    var groSegment = -1
    if controllen >= 16 then
      var p = ctl
      var rem = controllen
      while rem >= 16 do
        val clen = (!p.asInstanceOf[Ptr[CSize]]).toLong
        val level = !(p + 8).asInstanceOf[Ptr[CInt]]
        val ctype = !(p + 12).asInstanceOf[Ptr[CInt]]
        val data = p + 16
        if level == UDPSys.IPPROTO_IP && ctype == UDPSys.IP_TOS then ecn = ecnOf((!data).toInt & 0x3)
        else if level == UDPSys.IPPROTO_IPV6 && ctype == UDPSys.IPV6_TCLASS then ecn = ecnOf(!data.asInstanceOf[Ptr[CInt]] & 0x3)
        else if level == UDPSys.IPPROTO_IP && ctype == UDPSys.IP_PKTINFO then local = readPktinfoV4(data)
        else if level == UDPSys.IPPROTO_IPV6 && ctype == UDPSys.IPV6_PKTINFO then local = readPktinfoV6(data)
        else if level == UDPSys.SOL_UDP && ctype == UDPSys.UDP_GRO then groSegment = !data.asInstanceOf[Ptr[CInt]]
        val adv = (clen + 7) & ~7L
        if adv <= 0 || adv > rem then rem = 0
        else
          p = p + adv; rem -= adv
    end if
    Control(ecn, local, groSegment)
  end parseControl

  private[emile] def ecnOf(codepoint: Int): ECN = ECN.fromOrdinal(codepoint & 0x3)

  // in_pktinfo: ipi_ifindex @0, ipi_addr @8 (the datagram's local destination address).
  private[emile] def readPktinfoV4(data: Ptr[Byte]): Option[LocalInfo] =
    val ifindex = !data.asInstanceOf[Ptr[CInt]]
    ipv4FromPtr(data + 8).map(a => LocalInfo(a, ifindex))

  // in6_pktinfo: ipi6_addr @0 (16 bytes), ipi6_ifindex @16.
  private[emile] def readPktinfoV6(data: Ptr[Byte]): Option[LocalInfo] =
    val ifindex = !(data + 16).asInstanceOf[Ptr[CInt]]
    ipv6FromPtr(data).map(a => LocalInfo(a, ifindex))

  private[emile] def ipv4FromPtr(p: Ptr[Byte]): Option[IpAddress] =
    val b = new Array[Byte](4)
    copyFromPtr(p, b)
    Ipv4Address.fromBytes(b)

  private[emile] def ipv6FromPtr(p: Ptr[Byte]): Option[IpAddress] =
    val b = new Array[Byte](16)
    copyFromPtr(p, b)
    Ipv6Address.fromBytes(b)

  private[emile] def copyFromPtr(src: Ptr[Byte], dst: Array[Byte]): Unit =
    var i = 0
    while i < dst.length do
      dst(i) = src(i)
      i += 1

  private[emile] def copyToPtr(src: Array[Byte], dst: Ptr[Byte]): Unit =
    var i = 0
    while i < src.length do
      dst(i) = src(i)
      i += 1

  private[emile] def receiveStream(channel: UDPChannelState): EffStream[EmileError.IO, Inbound] =
    val makeQueue: Eff[EmileError.IO, BoundedQueue[IO, Either[EmileError.IO, Inbound]]] =
      BoundedQueue[IO, Either[EmileError.IO, Inbound]](ReceiveQueueCapacity)
    Stream.eval(makeQueue).flatMap { queue =>
      val produce: Eff[EmileError.IO, Unit] =
        consumeChannel[Nothing](
          channel,
          (payload: Slice[Read], envelope: Envelope) =>
            queue.unsafeTryOffer(Right(Inbound(Chunk.array(payload.toArray), envelope))): Unit
            Right(())
        ).catchAll(e => queue.offer(Left(e)))
      Stream.repeatEval(Eff.lift[EmileError.IO, Inbound](queue.take)).concurrently(Stream.eval(produce))
    }

  // What the kernel could not send as asked, checked for the whole batch before any is sent: an address
  // `SockAddr.write` would refuse, a source this socket cannot send from, or a GSO segment size the
  // kernel would truncate or this channel cannot segment by.
  private[emile] def refused(channel: UDPChannelState, batch: Seq[Outbound]): Option[EmileError.IO] =
    batch.iterator.map(out => refusal(channel, out)).collectFirst { case Some(detail) => EmileError.IO.InvalidArgument(detail) }

  private def refusal(channel: UDPChannelState, out: Outbound): Option[String] =
    SockAddr
      .check(out.to)
      .left
      .toOption
      .orElse(out.source.flatMap(source => sourceRefusal(channel, source)))
      .orElse(out.gsoSegment.flatMap(segment => segmentRefusal(channel, out.payload.length, segment)))

  private def sourceRefusal(channel: UDPChannelState, source: IpAddress): Option[String] = source match
    case _: Ipv4Address if channel.family == UDPSys.AF_INET || channel.dualStack => None
    case _: Ipv6Address if channel.family == UDPSys.AF_INET6 => None
    case _: Ipv4Address => Some(s"source $source is IPv4, and this IPv6 channel's socket is IPv6-only")
    case _ => Some(s"source $source is IPv6, and this channel's socket is IPv4")

  private def segmentRefusal(channel: UDPChannelState, length: Int, segment: Int): Option[String] =
    if !channel.caps.gso then Some("gsoSegment is set, and this channel's kernel takes no UDP_SEGMENT")
    else if segment < 1 || segment > MaxGsoSegment then Some(s"gsoSegment must be 1 to $MaxGsoSegment bytes, was $segment")
    else
      val segments = (length + segment - 1) / segment
      if segments > channel.caps.maxGsoSegments then
        Some(s"a $length-byte payload in $segment-byte segments is $segments segments; this channel sends at most ${channel.caps.maxGsoSegments}")
      else None

  // UDP_SEGMENT's size is a 16-bit field.
  private inline val MaxGsoSegment = 65535

  private[emile] def sendBatchOf(channel: UDPChannelState, batch: Seq[Outbound]): Eff[EmileError.IO, Int] =
    if batch.isEmpty then Eff.succeed(0)
    else refused(channel, batch).fold(sendBatchChecked(channel, batch))(Eff.fail(_))

  private[emile] def sendBatchChecked(channel: UDPChannelState, batch: Seq[Outbound]): Eff[EmileError.IO, Int] =
    Eff.lift(
      Routing.onOwner(poller(channel)):
        LiveHandle.tryUse[Either[EmileError.IO, Int]](channel.live, closedInt): _ =>
          val (sent, err) = sendmmsgOnce(channel, batch)
          // sent < 0 never happens (sendmmsgOnce clamps); a whole-batch EAGAIN is 0 sent; a
          // first-datagram hard failure surfaces typed, a partial count is re-drivable by the caller.
          if sent > 0 || err == 0 then Right(sent)
          else if err == posixErrno.EAGAIN || err == posixErrno.EWOULDBLOCK then Right(0)
          else Left(IOMapping.fromCode(ErrorCode(-err)))
    )

  private[emile] def sendAllOf(channel: UDPChannelState, batch: Seq[Outbound]): Eff[EmileError.IO, Unit] =
    def go(remaining: Seq[Outbound]): Eff[EmileError.IO, Unit] =
      if remaining.isEmpty then Eff.succeed(())
      else
        Eff
          .lift(
            Routing.onOwner(poller(channel)):
              LiveHandle.tryUse[Either[EmileError.IO, (Int, Int)]](channel.live, closedProgress)(_ => Right(sendmmsgOnce(channel, remaining)))
          )
          .flatMap { (sent, err) =>
            if sent >= remaining.size then Eff.succeed(())
            else if sent > 0 then go(remaining.drop(sent))
            // Zero progress: the head could not be sent - surface its errno typed rather than spin.
            else Eff.fail(IOMapping.fromCode(ErrorCode(-err)))
          }
    refused(channel, batch).fold(go(batch))(Eff.fail(_))
  end sendAllOf

  // One sendmmsg over `batch`, building per-message address and ECN / source / GSO cmsgs; returns the
  // datagram count sent (>= 0) and the errno set when the first datagram failed (else 0).
  private[emile] def sendmmsgOnce(channel: UDPChannelState, batch: Seq[Outbound]): (Int, Int) =
    val n = batch.size
    val mmsg = stdlib.calloc(n.toCSize, sizeof[UDPSys.Mmsghdr])
    val iovs = stdlib.calloc(n.toCSize, sizeof[UDPSys.Iovec])
    val names = stdlib.calloc(n.toCSize, SockAddr.storageSize.toCSize)
    val ctls = stdlib.calloc(n.toCSize, SendCtlMax.toCSize)
    if mmsg == null || iovs == null || names == null || ctls == null then
      throw new OutOfMemoryError("emile: UDPChannelState send buffer allocation failed")
    val mv = mmsg.asInstanceOf[Ptr[UDPSys.Mmsghdr]]
    val iv = iovs.asInstanceOf[Ptr[UDPSys.Iovec]]
    var i = 0
    val it = batch.iterator
    while it.hasNext do
      val out = it.next()
      val io = iv + i
      io._1 = out.payload.unsafePtr
      io._2 = out.payload.length.toCSize
      val namePtr = names + i.toLong * SockAddr.storageSize
      // sendBatchOf and sendAllOf checked every address, so none is refused here.
      SockAddr.write(out.to, namePtr): Unit
      val ctlPtr = ctls + i.toLong * SendCtlMax
      val ctlLen = buildSendControl(channel.family, out, ctlPtr)
      val h = (mv + i).at1
      h._1 = namePtr
      h._2 = sockaddrLen(out.to).toUInt
      h._3 = io
      h._4 = 1.toUSize
      h._5 = ctlPtr
      h._6 = ctlLen.toCSize
      h._7 = 0
      i += 1
    end while
    val rc = UDPSys.sendmmsg(channel.fd, mmsg, n.toUInt, UDPSys.MSG_DONTWAIT | UDPSys.MSG_NOSIGNAL)
    val err = if rc < 0 then libcErrno.errno else 0
    stdlib.free(mmsg)
    stdlib.free(iovs)
    stdlib.free(names)
    stdlib.free(ctls)
    (if rc < 0 then 0 else rc, err)
  end sendmmsgOnce

  // Writes the ECN (always), source PKTINFO (when set), and GSO (when set) cmsgs for one datagram and
  // returns their total byte length. cmsg families follow the socket, not the destination.
  private[emile] def buildSendControl(family: Int, out: Outbound, ctl: Ptr[Byte]): Int =
    var off = 0
    if family == UDPSys.AF_INET then writeCmsgInt(ctl + off, UDPSys.IPPROTO_IP, UDPSys.IP_TOS, out.ecn.ordinal)
    else writeCmsgInt(ctl + off, UDPSys.IPPROTO_IPV6, UDPSys.IPV6_TCLASS, out.ecn.ordinal)
    off += cmsgSpace(4)
    out.source.foreach {
      case v4: Ipv4Address if family == UDPSys.AF_INET =>
        writePktinfoV4(ctl + off, v4.toBytes)
        off += cmsgSpace(12)
      case v6: Ipv6Address if family == UDPSys.AF_INET6 =>
        writePktinfoV6(ctl + off, v6.toBytes)
        off += cmsgSpace(20)
      case v4: Ipv4Address =>
        // An IPv4 source on a dual-stack IPv6 socket, which sends it as its v4-mapped form.
        writePktinfoV6(ctl + off, v4.toMappedV6.toBytes)
        off += cmsgSpace(20)
      case _ => () // an IPv6 source on an IPv4 socket, refused before the send
    }
    out.gsoSegment.foreach { seg =>
      writeCmsgU16(ctl + off, UDPSys.SOL_UDP, UDPSys.UDP_SEGMENT, seg)
      off += cmsgSpace(2)
    }
    off
  end buildSendControl

  private[emile] def writeCmsgInt(p: Ptr[Byte], level: Int, ctype: Int, value: Int): Unit =
    !p.asInstanceOf[Ptr[CSize]] = cmsgLen(4).toCSize
    !(p + 8).asInstanceOf[Ptr[CInt]] = level
    !(p + 12).asInstanceOf[Ptr[CInt]] = ctype
    !(p + 16).asInstanceOf[Ptr[CInt]] = value

  private[emile] def writeCmsgU16(p: Ptr[Byte], level: Int, ctype: Int, value: Int): Unit =
    !p.asInstanceOf[Ptr[CSize]] = cmsgLen(2).toCSize
    !(p + 8).asInstanceOf[Ptr[CInt]] = level
    !(p + 12).asInstanceOf[Ptr[CInt]] = ctype
    !(p + 16).asInstanceOf[Ptr[CUnsignedShort]] = value.toUShort

  // IP_PKTINFO source cmsg: ipi_ifindex @0 = 0 (any), ipi_spec_dst @4 = source, ipi_addr @8 = 0.
  private[emile] def writePktinfoV4(p: Ptr[Byte], source: Array[Byte]): Unit =
    !p.asInstanceOf[Ptr[CSize]] = cmsgLen(12).toCSize
    !(p + 8).asInstanceOf[Ptr[CInt]] = UDPSys.IPPROTO_IP
    !(p + 12).asInstanceOf[Ptr[CInt]] = UDPSys.IP_PKTINFO
    !(p + 16).asInstanceOf[Ptr[CInt]] = 0
    copyToPtr(source, p + 20)

  // IPV6_PKTINFO source cmsg: ipi6_addr @0 = source (16 bytes), ipi6_ifindex @16 = 0.
  private[emile] def writePktinfoV6(p: Ptr[Byte], source: Array[Byte]): Unit =
    !p.asInstanceOf[Ptr[CSize]] = cmsgLen(20).toCSize
    !(p + 8).asInstanceOf[Ptr[CInt]] = UDPSys.IPPROTO_IPV6
    !(p + 12).asInstanceOf[Ptr[CInt]] = UDPSys.IPV6_PKTINFO
    copyToPtr(source, p + 16)

  // CMSG_LEN(n) = 16 + n; CMSG_SPACE(n) = CMSG_ALIGN(n) + 16, both for the x86_64 8-byte alignment.
  private[emile] inline def cmsgLen(dataLen: Int): Int = 16 + dataLen
  private[emile] inline def cmsgSpace(dataLen: Int): Int = ((dataLen + 7) & ~7) + 16

  private[emile] def setPmtudMode(channel: UDPChannelState, mode: PmtudMode): Eff[EmileError.IO, Unit] =
    Eff.lift(
      Routing.onOwner(poller(channel)):
        LiveHandle.tryUse(channel.live, closedIo): _ =>
          val (level, option) =
            if channel.family == UDPSys.AF_INET then (UDPSys.IPPROTO_IP, UDPSys.IP_MTU_DISCOVER)
            else (UDPSys.IPPROTO_IPV6, UDPSys.IPV6_MTU_DISCOVER)
          if setInt(channel.fd, level, option, pmtudValue(mode)) != 0 then Left(IOMapping.fromCode(ErrorCode(-libcErrno.errno))) else Right(())
    )

  private[emile] def pathMtuOf(channel: UDPChannelState): Eff[EmileError.IO, Int] =
    Eff.lift(
      Routing.onOwner(poller(channel)):
        LiveHandle.tryUse(channel.live, closedInt): _ =>
          val (level, option) =
            if channel.family == UDPSys.AF_INET then (UDPSys.IPPROTO_IP, UDPSys.IP_MTU) else (UDPSys.IPPROTO_IPV6, UDPSys.IPV6_MTU)
          getInt(channel.fd, level, option).left.map(code => IOMapping.fromCode(ErrorCode(code)))
    )

  private[emile] def connectPeer(channel: UDPChannelState, peer: SocketAddress[IpAddress]): Eff[EmileError.IO, Unit] =
    Eff.lift(
      Routing.onOwner(poller(channel)):
        LiveHandle.tryUse(channel.live, closedIo): _ =>
          val sockaddr = stackalloc[Byte](SockAddr.storageSize.toCSize)
          SockAddr.write(peer, sockaddr).left.map(EmileError.IO.InvalidArgument(_)).flatMap { _ =>
            if UDPSys.connect(channel.fd, sockaddr, sockaddrLen(peer).toUInt) != 0 then Left(IOMapping.fromCode(ErrorCode(-libcErrno.errno)))
            else Right(())
          }
    )

  private[emile] def disconnectPeer(channel: UDPChannelState): Eff[EmileError.IO, Unit] =
    Eff.lift(
      Routing.onOwner(poller(channel)):
        LiveHandle.tryUse(channel.live, closedIo): _ =>
          // A connect to an AF_UNSPEC address dissolves the connection; only the family field is read.
          val unspec = stackalloc[Byte](SockAddr.storageSize.toCSize)
          !unspec.asInstanceOf[Ptr[CUnsignedShort]] = UDPSys.AF_UNSPEC.toUShort
          if UDPSys.connect(channel.fd, unspec, sockaddrLen(channel.localAddress).toUInt) != 0 then
            Left(IOMapping.fromCode(ErrorCode(-libcErrno.errno)))
          else Right(())
    )

  private[emile] def peerAddressOf(channel: UDPChannelState): Eff[EmileError.IO, SocketAddress[IpAddress]] =
    Eff.lift(Routing.onOwner(poller(channel))(LiveHandle.tryUse(channel.live, closedPeer)(_ => readPeer(channel.fd))))

  private[emile] def readPeer(fd: Int): Either[EmileError.IO, SocketAddress[IpAddress]] =
    val storage = stackalloc[Byte](SockAddr.storageSize.toCSize)
    val len = stackalloc[CUnsignedInt]()
    !len = SockAddr.storageSize.toUInt
    val rc = UDPSys.getpeername(fd, storage, len)
    if rc != 0 then Left(IOMapping.fromCode(ErrorCode(-libcErrno.errno)))
    else SockAddr.read(storage).toRight(EmileError.IO.Unexpected(new IllegalStateException("emile: unsupported UDP address family")))

  private[emile] val PollAwaitEvents = LibUV.UV_READABLE

  // Arm the poll for readability and complete when it fires; the cancellation finaliser stops the poll.
  // The single-receiver guard serialises awaits, so no separate single-waiter flag is needed.
  private[emile] def awaitReadable(channel: UDPChannelState): Eff[EmileError.IO, Unit] =
    Eff.attempt(
      IO.async[Unit] { cb =>
        Routing.onOwner(poller(channel)):
          LiveHandle.tryUse(channel.live, closedAsync(cb)): handle =>
            Poller.store(poller(channel), handle, new PollAwait(poller(channel), cb))
            val rc = LibUV.uv_poll_start(handle, PollAwaitEvents, pollCb)
            if rc < 0 then
              Poller.clear(poller(channel), handle)
              cb(Left(IOMapping.fromCode(ErrorCode(rc))))
              None
            else Some(Routing.onOwner(poller(channel))(LiveHandle.tryUse(channel.live, ())(h => stopPoll(poller(channel), h))))
      },
      EmileError.IO.Unexpected(_)
    )

  final private[emile] class PollAwait(val poller: LibUVPoller, val cb: Either[Throwable, Unit] => Unit) extends Callback:
    def fault(t: Throwable): Unit = cb(Left(EmileError.IO.Unexpected(t)))

  private[emile] val pollCb: LibUV.PollCB = (handle: Ptr[Byte], status: CInt, _: CInt) =>
    Poller.enter(handle)(LibUV.uv_poll_stop(handle): Unit) {
      case holder: PollAwait =>
        stopPoll(holder.poller, handle)
        if status < 0 then holder.cb(Left(IOMapping.fromCode(ErrorCode(status)))) else holder.cb(Right(()))
      case _ => LibUV.uv_poll_stop(handle): Unit
    }

  private[emile] def stopPoll(poller: LibUVPoller, handle: Ptr[Byte]): Unit =
    LibUV.uv_poll_stop(handle): Unit
    Poller.clear(poller, handle)

  private[emile] def withReceiving[E <: Throwable, A](channel: UDPChannelState)(
    body: => Eff[EmileError.IO | E, A]): Eff[EmileError.IO | E, A] =
    val acquired: Eff[EmileError.IO | E, Unit] = acquireReceiving(channel)
    acquired.bracket(_ => body)(_ => releaseReceiving(channel))

  private[emile] def acquireReceiving(channel: UDPChannelState): Eff[EmileError.IO, Unit] =
    Eff.lift(Routing.onOwner(poller(channel))(LiveHandle.tryUse(channel.live, closedIo)(_ => claimReceiving(channel))))

  private[emile] def claimReceiving(channel: UDPChannelState): Either[EmileError.IO, Unit] =
    if channel.receiving then Left(EmileError.IO.ConflictingOperation)
    else
      channel.receiving = true
      Right(())

  private[emile] def releaseReceiving(channel: UDPChannelState): IO[Unit] =
    Routing.onOwner(poller(channel))(channel.receiving = false)

  private[emile] def release(channel: UDPChannelState): IO[Unit] =
    Routing
      .onOwner(poller(channel))(LiveHandle.tryUse(channel.live, ())(handle => LibUV.uv_poll_stop(handle): Unit))
      .flatMap(_ => LiveHandle.closeOnOwner(channel.live))
      .flatMap(_ => IO(freeChannel(channel)))

  private[emile] def freeChannel(channel: UDPChannelState): Unit =
    UDPSys.close(channel.fd): Unit
    stdlib.free(channel.mmsgVec)
    stdlib.free(channel.iovs)
    stdlib.free(channel.names)
    stdlib.free(channel.ctls)
    channel.dataBuffer.free()

  private[emile] def nullPtr[T]: Ptr[T] = fromRawPtr(Intrinsics.castLongToRawPtr(0L))

  private[emile] def poller(channel: UDPChannelState): LibUVPoller = LiveHandle.poller(channel.live)

  // The channel state behind a channel, for the seam that lends its datagrams.

  private[emile] val closedIo: Either[EmileError.IO, Unit] = Left(EmileError.IO.AlreadyClosed)
  private[emile] val closedInt: Either[EmileError.IO, Int] = Left(EmileError.IO.AlreadyClosed)
  private[emile] val closedProgress: Either[EmileError.IO, (Int, Int)] = Left(EmileError.IO.AlreadyClosed)
  private[emile] val closedPeer: Either[EmileError.IO, SocketAddress[IpAddress]] = Left(EmileError.IO.AlreadyClosed)

  private[emile] def closedAsync[A](cb: Either[Throwable, A] => Unit): Option[IO[Unit]] =
    cb(Left(EmileError.IO.AlreadyClosed))
    Option.empty[IO[Unit]]

  // scalafix:on DisableSyntax

end UDPChannelCore
