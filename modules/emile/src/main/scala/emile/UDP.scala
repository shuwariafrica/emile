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

import scala.language.experimental.captureChecking

import boilerplate.effect.Eff
import boilerplate.effect.EffResource
import boilerplate.stream.EffStream
import cats.effect.IO
import fs2.Chunk
import com.comcast.ip4s.IpAddress
import com.comcast.ip4s.SocketAddress

import emile.unsafe.LibUV

/** A received datagram - its `payload` copied out of the receive buffer, so it outlives the
  * callback that produced it, paired with the `peer` it came from. The zero-copy counterpart is the
  * borrowed [[boilerplate.Slice Slice]] handed to [[UDPSocket.consume]].
  */
final case class Datagram(peer: SocketAddress[IpAddress], payload: Chunk[Byte]) derives CanEqual

/** A bound UDP socket - the portable datagram baseline over libuv's `uv_udp_t`, acquired through
  * [[UDP$ UDP]].bind. Receive, send, connect, and multicast operations are on
  * [[UDPSocket$ UDPSocket]]. For the ECN / PKTINFO / GSO / GRO / PMTUD surface a QUIC-class
  * transport needs, use the batched datagram channel where the platform has one.
  */
opaque type UDPSocket = UDPSocketState

/** Bind entry points for the portable [[UDPSocket]] baseline and, where the platform has one, its
  * batched datagram channel - the one companion over both UDP surfaces. Each operation runs on the
  * worker that acquires the resource; the result carries that worker's loop.
  */
object UDP:

  export UDPPlatform.*

  /** Bind a UDP socket on `address` with the default [[UDPOptions]]. */
  def bind(address: SocketAddress[IpAddress]): EffResource[EmileError.Bind, UDPSocket] =
    bind(address, UDPOptions.default)

  /** Bind a UDP socket on `address` with `options`. Binding completes during acquire, so every
    * failure - including the `ENOTSUP` a platform without `SO_REUSEPORT` returns for
    * [[UDPOptions.reusePort]] - surfaces here rather than later on the receive stream.
    */
  def bind(address: SocketAddress[IpAddress], options: UDPOptions): EffResource[EmileError.Bind, UDPSocket] =
    EffResource.make[EmileError.Bind, UDPSocket](UDPSocket.bindAcquire(address, options))(socket => UDPSocket.release(socket))

/** Receive, send, connection, and multicast operations for [[UDPSocket]], plus its equality,
  * factory, and reclamation. The receive modes ([[receive]], [[consume]]) share one per-socket
  * buffer, so a socket has a single receiver: starting one while another is in flight fails fast
  * with [[EmileError.IO.ConflictingOperation]]. Sending and receiving concurrently is fine - they
  * are independent directions. Every native operation reaches the handle through
  * [[emile.unsafe.LiveHandle LiveHandle]], so use after the socket's resource has released is a
  * typed [[EmileError.IO.AlreadyClosed]].
  */
object UDPSocket:

  given canEqual: CanEqual[UDPSocket, UDPSocket] = CanEqual.derived

  export UDPSocketSeams.*

  // The socket state behind a socket, for the seams that lend its datagrams.
  private[emile] def state(socket: UDPSocket): UDPSocketState = socket

  private[emile] def bindAcquire(address: SocketAddress[IpAddress], options: UDPOptions): Eff[EmileError.Bind, UDPSocket] =
    UDPSocketCore.bindAcquire(address, options)

  private[emile] def release(socket: UDPSocket): IO[Unit] = UDPSocketCore.release(socket)

  extension (socket: UDPSocket)

    /** The address this socket is bound to - captured at bind, so an ephemeral (port 0) bind
      * reports its assigned port.
      */
    def localAddress: SocketAddress[IpAddress] = socket.localAddress

    /** A back-pressured stream of received datagrams, each copied out of the receive buffer. If the
      * consumer falls behind, libuv is paused and the kernel drops further datagrams (UDP has no
      * flow control), rather than buffering without bound; it resumes when the consumer pulls.
      */
    def receive: EffStream[EmileError.IO, Datagram] = UDPSocketCore.receiveStream(socket)

    /** Connect the socket to `peer`, so the address-free [[send]] / [[trySend]] reach it and only
      * its datagrams are received. Fails with the typed `EISCONN` if already connected.
      */
    def connect(peer: SocketAddress[IpAddress]): Eff[EmileError.IO, Unit] =
      UDPSocketCore.connectPeer(socket, peer)

    /** Remove the socket's connection, returning it to unconnected send / receive. Fails with the
      * typed `ENOTCONN` if it is not connected.
      */
    def disconnect: Eff[EmileError.IO, Unit] = UDPSocketCore.disconnectPeer(socket)

    /** The connected peer's address. Fails with the typed `ENOTCONN` if the socket is not
      * connected.
      */
    def peerAddress: Eff[EmileError.IO, SocketAddress[IpAddress]] = UDPSocketCore.peerAddressOf(socket)

    /** Join the multicast `group` on `interface`; `None` lets the kernel choose. An IPv4 group's
      * interface is the local interface's address; an IPv6 group's is named by an IPv6 address's
      * zone, by name or index (`::%eth0`, `::%2`), and one with no zone, or a zone that names no
      * interface, is refused as [[EmileError.IO.InvalidArgument]]. Datagrams sent to the group then
      * reach this socket.
      */
    def join(group: IpAddress, interface: Option[IpAddress]): Eff[EmileError.IO, Unit] =
      UDPSocketCore.membership(socket, group, interface, LibUV.UV_JOIN_GROUP)

    /** Leave the multicast `group` on `interface` - the reverse of [[join]]. */
    def leave(group: IpAddress, interface: Option[IpAddress]): Eff[EmileError.IO, Unit] =
      UDPSocketCore.membership(socket, group, interface, LibUV.UV_LEAVE_GROUP)

    /** Join the multicast `group` on `interface`, as [[join]] names it, accepting only datagrams
      * from `source` (source-specific multicast). Fails with the typed `ENOTSUP` on a platform
      * whose libuv compiled source-specific membership out.
      */
    def joinSource(group: IpAddress, source: IpAddress, interface: Option[IpAddress]): Eff[EmileError.IO, Unit] =
      UDPSocketCore.sourceMembership(socket, group, source, interface, LibUV.UV_JOIN_GROUP)

    /** Leave the membership of `group` from `source` on `interface` - the reverse of
      * [[joinSource]], failing as it does.
      */
    def leaveSource(group: IpAddress, source: IpAddress, interface: Option[IpAddress]): Eff[EmileError.IO, Unit] =
      UDPSocketCore.sourceMembership(socket, group, source, interface, LibUV.UV_LEAVE_GROUP)

    /** Whether this socket's own multicast sends loop back to local members. */
    def setMulticastLoop(on: Boolean): Eff[EmileError.IO, Unit] =
      UDPSocketCore.optionCall(socket)(handle => LibUV.uv_udp_set_multicast_loop(handle, if on then 1 else 0))

    /** The TTL (1 to 255) on this socket's outgoing multicast datagrams. */
    def setMulticastTtl(ttl: Int): Eff[EmileError.IO, Unit] =
      UDPSocketCore.ttlCall(socket, ttl)(handle => LibUV.uv_udp_set_multicast_ttl(handle, ttl))

    /** The interface this socket's outgoing multicast datagrams leave by, named as [[join]] names a
      * group's.
      */
    def setMulticastInterface(interface: IpAddress): Eff[EmileError.IO, Unit] =
      UDPSocketCore.multicastInterface(socket, interface)

    /** Whether this socket may send to the broadcast address. */
    def setBroadcast(on: Boolean): Eff[EmileError.IO, Unit] =
      UDPSocketCore.optionCall(socket)(handle => LibUV.uv_udp_set_broadcast(handle, if on then 1 else 0))

    /** The TTL (1 to 255) on this socket's outgoing unicast datagrams. */
    def setTtl(ttl: Int): Eff[EmileError.IO, Unit] =
      UDPSocketCore.ttlCall(socket, ttl)(handle => LibUV.uv_udp_set_ttl(handle, ttl))

  end extension

end UDPSocket
