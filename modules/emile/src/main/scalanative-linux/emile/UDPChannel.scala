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

import boilerplate.Read
import boilerplate.Slice
import boilerplate.effect.Eff
import boilerplate.effect.EffResource
import boilerplate.stream.EffStream
import fs2.Chunk
import com.comcast.ip4s.IpAddress
import com.comcast.ip4s.SocketAddress

/** An Explicit Congestion Notification codepoint (RFC 3168 s5) - the low two bits of the IPv4 TOS /
  * IPv6 Traffic-Class octet. A transport reads it per received datagram and sets it per sent
  * datagram; the ordinal is the on-wire codepoint. Variants are on [[ECN$ ECN]].
  */
enum ECN derives CanEqual:
  /** `00` - the datagram is not using ECN. */
  case NotEct

  /** `01` - an ECN-capable transport codepoint. */
  case Ect1

  /** `10` - an ECN-capable transport codepoint; the one to use where a single codepoint suffices. */
  case Ect0

  /** `11` - Congestion Experienced, set by a router to signal congestion. */
  case Ce

/** The local address a datagram arrived on and the index of the interface that received it, from
  * `IP_PKTINFO` / `IPV6_PKTINFO`. Present on a received datagram's [[Envelope]] only when the
  * channel enabled PKTINFO. Constructed by the receive path.
  */
final case class LocalInfo(address: IpAddress, interfaceIndex: Int) derives CanEqual

/** The runtime-probed capabilities of a [[UDPChannel]]'s socket - detected at construction, since
  * GSO and GRO support and the maximum segment count vary by kernel. Constructed by the channel.
  *
  * @param gso whether the kernel accepts `UDP_SEGMENT` generic segmentation offload on send
  * @param gro whether the kernel accepts `UDP_GRO` receive coalescing
  * @param maxGsoSegments the greatest number of segments one GSO send may carry
  *   (`UDP_MAX_SEGMENTS`) - measured, not assumed, as the kernel constant has moved between 64 and
  *   128
  */
final case class ChannelCaps(gso: Boolean, gro: Boolean, maxGsoSegments: Int) derives CanEqual

/** What a datagram received on a [[UDPChannel]] carries besides its bytes: the `peer` it came from,
  * its `ecn` codepoint, and, when PKTINFO is on, the `local` address and interface it arrived on.
  */
final case class Envelope(peer: SocketAddress[IpAddress], ecn: ECN, local: Option[LocalInfo]) derives CanEqual

/** A datagram received on a [[UDPChannel]] and kept: its bytes, owned, and its [[Envelope]]. A
  * GRO-coalesced buffer arrives as one `Inbound` per segment.
  */
final case class Inbound(payload: Chunk[Byte], envelope: Envelope) derives CanEqual

/** A datagram to send on a [[UDPChannel]]: the `payload`, the destination `to`, the `ecn` codepoint
  * to mark it with, an optional `source` address to send from (via PKTINFO), and an optional
  * `gsoSegment` size to segment an oversized payload into that many-byte datagrams in one send.
  * Constructed directly. Its `payload` is an owned view, read only for the synchronous send.
  *
  * A send refuses the whole batch as [[EmileError.IO.InvalidArgument]], before any datagram leaves,
  * for a `source` of the other family than the channel's socket (an IPv4 source on a dual-stack
  * IPv6 channel is sent as its v4-mapped form), or a `gsoSegment` on a channel whose kernel takes
  * no GSO, outside 1 to 65,535 bytes, or cutting the payload into more segments than
  * [[ChannelCaps.maxGsoSegments]].
  */
final case class Outbound(
  payload: Slice[Read],
  to: SocketAddress[IpAddress],
  ecn: ECN,
  source: Option[IpAddress],
  gsoSegment: Option[Int]
) derives CanEqual

/** The Linux batched raw-fd UDP path - the QUIC-class substrate. It owns a non-blocking
  * `SOCK_DGRAM` file descriptor and integrates with the event loop through `uv_poll` readiness
  * alone (never `uv_udp_open`, whose single-watcher-per-fd rule the two would violate). It surfaces
  * what a QUIC-class transport needs and `uv_udp` cannot: per-datagram ECN both directions, PKTINFO
  * local / source addressing, GSO send segmentation, transparent GRO receive splitting, and DF /
  * PMTUD control. Acquired through [[UDP$ UDP]].channel; operations are on
  * [[UDPChannel$ UDPChannel]]. For the portable profiles use [[UDPSocket]].
  */
opaque type UDPChannel = UDPChannelState

/** Receive, send, PMTU, and capability operations for [[UDPChannel]], plus its equality, factory,
  * and reclamation. The receive modes ([[receive]], [[consume]]) share one buffer, so a channel has
  * a single receiver: starting one while another is in flight fails fast with
  * [[EmileError.IO.ConflictingOperation]]. Every operation reaches the poll handle through
  * [[emile.unsafe.LiveHandle LiveHandle]], so use after release is a typed
  * [[EmileError.IO.AlreadyClosed]].
  */
object UDPChannel:

  given canEqual: CanEqual[UDPChannel, UDPChannel] = CanEqual.derived

  export UDPChannelSeams.*

  // The channel state behind a channel, for the seam that lends its datagrams.
  private[emile] def state(channel: UDPChannel): UDPChannelState = channel

  private[emile] def bind(address: SocketAddress[IpAddress], config: ChannelConfig): EffResource[EmileError.Bind, UDPChannel] =
    UDPChannelCore.bind(address, config)

  extension (channel: UDPChannel)

    /** The address this channel is bound to - captured at bind, so an ephemeral (port 0) bind
      * reports its assigned port.
      */
    def localAddress: SocketAddress[IpAddress] = channel.localAddress

    /** The channel's runtime-probed [[ChannelCaps]] - GSO / GRO support and the measured maximum
      * GSO segment count.
      */
    def capabilities: ChannelCaps = channel.caps

    /** A stream of received datagrams, each copied out so it outlives the callback - the owning
      * counterpart to `consume`. If the consumer falls behind, further datagrams are dropped (UDP
      * has no flow control), never buffered without bound.
      */
    def receive: EffStream[EmileError.IO, Inbound] = UDPChannelCore.receiveStream(channel)

    /** Send `batch` in one `sendmmsg`, returning the number of leading datagrams accepted; re-drive
      * the remainder from that index. The syscall's model is lossy: a datagram after the accepted
      * prefix may have failed, its error surfacing only when re-driven from its index. A
      * first-datagram failure surfaces typed - [[EmileError.IO.MessageTooLarge]] for an oversized
      * send under DF; `0` on a whole-batch `EAGAIN`.
      */
    def sendBatch(batch: Seq[Outbound]): Eff[EmileError.IO, Int] = UDPChannelCore.sendBatchOf(channel, batch)

    /** Send every datagram in `batch`, re-driving from each failing index until all are sent. A
      * datagram that makes no progress surfaces its error typed - [[EmileError.IO.MessageTooLarge]]
      * for an oversized send, or the `EAGAIN` when the send buffer stays full.
      */
    def sendAll(batch: Seq[Outbound]): Eff[EmileError.IO, Unit] = UDPChannelCore.sendAllOf(channel, batch)

    /** Connect the channel's socket to `peer` - the single-path / client profile. Two things
      * change: [[pathMtu]] becomes readable (`IP_MTU` is only valid on a connected socket), and
      * received datagrams are restricted to `peer` (the kernel drops any other source). Sends are
      * unaffected - [[sendBatch]] / [[sendAll]] still address each datagram by its `Outbound.to`,
      * which the kernel honours on a connected UDP socket whether or not it matches `peer`.
      * Re-connecting re-points the connection to a new peer.
      */
    def connect(peer: SocketAddress[IpAddress]): Eff[EmileError.IO, Unit] = UDPChannelCore.connectPeer(channel, peer)

    /** Remove the channel's connection (a `connect` to an `AF_UNSPEC` address), returning it to
      * receiving from any peer - the multi-peer server profile - and making [[pathMtu]] a typed
      * `ENOTCONN` again.
      */
    def disconnect: Eff[EmileError.IO, Unit] = UDPChannelCore.disconnectPeer(channel)

    /** The connected peer's address. Fails with the typed `ENOTCONN` when the channel is not
      * connected.
      */
    def peerAddress: Eff[EmileError.IO, SocketAddress[IpAddress]] = UDPChannelCore.peerAddressOf(channel)

    /** Switch the Don't-Fragment / PMTU policy at runtime - the hook a DPLPMTUD state machine uses
      * to move between probing ([[PmtudMode.Probe]]) and enforcing ([[PmtudMode.Do]]).
      */
    def setPmtud(mode: PmtudMode): Eff[EmileError.IO, Unit] = UDPChannelCore.setPmtudMode(channel, mode)

    /** The current known path MTU in bytes, from `IP_MTU` / `IPV6_MTU`. It is valid only on a
      * [[connect connected]] channel; on an unconnected channel - the multi-peer server profile -
      * it is a typed `ENOTCONN`, and DPLPMTUD instead relies on [[PmtudMode.Probe]] plus
      * [[EmileError.IO.MessageTooLarge]]. Host-and-path specific, never an assumed 1500; the
      * maximum UDP payload is this less the IP and UDP headers.
      */
    def pathMtu: Eff[EmileError.IO, Int] = UDPChannelCore.pathMtuOf(channel)

  end extension

end UDPChannel
