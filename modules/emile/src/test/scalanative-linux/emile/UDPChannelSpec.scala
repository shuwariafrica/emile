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

import scala.concurrent.duration.*
import scala.scalanative.posix.sys.socket as posixSocket
import scala.scalanative.unsafe.*
import scala.scalanative.unsigned.*

import boilerplate.Slice
import boilerplate.effect.*
import cats.effect.IO
import cats.syntax.all.*
import com.comcast.ip4s.IpAddress
import com.comcast.ip4s.Ipv4Address
import com.comcast.ip4s.Ipv6Address
import com.comcast.ip4s.Port
import com.comcast.ip4s.SocketAddress

// Covers the Linux batched UDPChannel (UDP.channel): per-packet ECN both families, PKTINFO local
// interface delivery, GSO send segmentation, transparent GRO receive splitting, MessageTooLarge, the
// Don't-Fragment setting, and pathMtu, over loopback.
final class UDPChannelSpec extends EmileSuite:

  private def v4: SocketAddress[IpAddress] =
    SocketAddress(Ipv4Address.fromString("127.0.0.1").get, Port.fromInt(0).get)

  private def v6: SocketAddress[IpAddress] =
    SocketAddress(Ipv6Address.fromString("::1").get, Port.fromInt(0).get)

  private def bytes(n: Int): Array[Byte] = Array.fill(n)(0x61.toByte)

  private def ecnRoundTrip(address: SocketAddress[IpAddress]): IO[Unit] =
    UDP
      .channel(address, ChannelConfig.default)
      .use(receiver =>
        UDP
          .channel(address, ChannelConfig.default)
          .use(sender =>
            ECN.values.toList.traverse_ { cp =>
              for
                _ <- sender.sendBatch(List(Outbound(Slice.of(bytes(4)), receiver.localAddress, cp, None, None))).absolve
                got <- receiver.receive.take(1).compile.toList.absolve.timeout(5.seconds)
                _ <- IO(assertEquals(got.head.envelope.ecn, cp))
              yield ()
            }
          )
      )
      .absolve

  test("per-packet ECN round-trips all four codepoints over IPv4") {
    ecnRoundTrip(v4).timeout(20.seconds)
  }

  test("per-packet ECN round-trips all four codepoints over IPv6") {
    ecnRoundTrip(v6).timeout(20.seconds)
  }

  test("PKTINFO reports the local address and arrival interface per datagram") {
    UDP
      .channel(v4, ChannelConfig.default.copy(pktinfo = true))
      .use(receiver =>
        UDP
          .channel(v4, ChannelConfig.default)
          .use(sender =>
            for
              _ <- sender.sendBatch(List(Outbound(Slice.of(bytes(8)), receiver.localAddress, ECN.NotEct, None, None))).absolve
              got <- receiver.receive.take(1).compile.toList.absolve.timeout(5.seconds)
              local <- IO.fromOption(got.head.envelope.local)(new AssertionError("expected PKTINFO local info"))
              _ <- IO(assert(local.interfaceIndex > 0))
              _ <- IO(assert(local.address.isLoopback))
            yield ()
          )
      )
      .absolve
      .timeout(10.seconds)
  }

  test("GSO segments one send into N datagrams a non-GRO receiver sees individually") {
    val segment = 1000
    val payload = bytes(4 * segment)
    UDP
      .channel(v4, ChannelConfig.default)
      .use(receiver =>
        UDP
          .channel(v4, ChannelConfig.default)
          .use(sender =>
            for
              _ <- IO(assert(sender.capabilities.gso))
              _ <- sender
                     .sendBatch(List(Outbound(Slice.of(payload), receiver.localAddress, ECN.NotEct, None, Some(segment))))
                     .absolve
              got <- receiver.receive.take(4).compile.toList.absolve.timeout(5.seconds)
              _ <- IO(assertEquals(got.size, 4))
              _ <- IO(assert(got.forall(_.payload.size == segment)))
            yield ()
          )
      )
      .absolve
      .timeout(10.seconds)
  }

  test("GRO coalesces on receive and the channel splits it back into per-segment datagrams") {
    val segment = 1000
    val payload = bytes(4 * segment)
    UDP
      .channel(v4, ChannelConfig.default.copy(gro = true))
      .use(receiver =>
        UDP
          .channel(v4, ChannelConfig.default)
          .use(sender =>
            for
              _ <- IO(assert(receiver.capabilities.gro))
              _ <- sender
                     .sendBatch(List(Outbound(Slice.of(payload), receiver.localAddress, ECN.NotEct, None, Some(segment))))
                     .absolve
              got <- receiver.receive.take(4).compile.toList.absolve.timeout(5.seconds)
              _ <- IO(assertEquals(got.size, 4))
              _ <- IO(assert(got.forall(_.payload.size == segment)))
            yield ()
          )
      )
      .absolve
      .timeout(10.seconds)
  }

  // The batch is checked whole before any datagram leaves: a marker sent after the refused batch is the
  // first datagram the receiver sees.
  test("a send refuses a GSO segment the kernel would truncate or this channel cannot segment by, sending nothing") {
    UDP
      .channel(v4, ChannelConfig.default)
      .use(receiver =>
        UDP
          .channel(v4, ChannelConfig.default)
          .use { sender =>
            val good = Outbound(Slice.of(bytes(4)), receiver.localAddress, ECN.NotEct, None, None)
            val tooMany = sender.capabilities.maxGsoSegments + 1
            val refused = List(
              Outbound(Slice.of(bytes(4)), receiver.localAddress, ECN.NotEct, None, Some(0)),
              Outbound(Slice.of(bytes(4)), receiver.localAddress, ECN.NotEct, None, Some(65536)),
              Outbound(Slice.of(bytes(tooMany)), receiver.localAddress, ECN.NotEct, None, Some(1))
            )
            for
              outcomes <- refused.traverse(bad => sender.sendBatch(List(good, bad)).either.absolve)
              _ <- IO(outcomes.zipWithIndex.foreach {
                     case (Left(EmileError.IO.InvalidArgument(_)), _) => ()
                     case (other, i) => fail(s"case $i: expected IO.InvalidArgument, got: $other")
                   })
              _ <- sender.sendBatch(List(Outbound(Slice.of(bytes(7)), receiver.localAddress, ECN.NotEct, None, None))).absolve
              first <- receiver.receive.take(1).compile.toList.absolve.timeout(5.seconds)
              _ <- IO(assertEquals(first.map(_.payload.size), List(7)))
            yield ()
          }
      )
      .absolve
      .timeout(10.seconds)
  }

  test("a send refuses a source of the other family than the channel's socket") {
    UDP
      .channel(v4, ChannelConfig.default)
      .use(channel =>
        channel
          .sendBatch(List(Outbound(Slice.of(bytes(4)), channel.localAddress, ECN.NotEct, Some(Ipv6Address.fromString("::1").get), None)))
          .either
          .absolve
          .map {
            case Left(EmileError.IO.InvalidArgument(_)) => ()
            case other => fail(s"expected IO.InvalidArgument, got: $other")
          }
      )
      .absolve
      .timeout(10.seconds)
  }

  // A dual-stack IPv6 socket sends an IPv4 datagram from the IPv4 source it is given, in its v4-mapped form;
  // 127.0.0.2 is a loopback address the kernel would not choose itself for 127.0.0.1.
  test("an IPv4 source on a dual-stack IPv6 channel is the source the receiver sees") {
    val wildcard: SocketAddress[IpAddress] = SocketAddress(Ipv6Address.fromString("::").get, Port.fromInt(0).get)
    val source = Ipv4Address.fromString("127.0.0.2").get
    UDP
      .channel(v4, ChannelConfig.default)
      .use(receiver =>
        UDP
          .channel(wildcard, ChannelConfig.default)
          .use(sender =>
            for
              _ <- sender.sendBatch(List(Outbound(Slice.of(bytes(4)), receiver.localAddress, ECN.NotEct, Some(source), None))).absolve
              got <- receiver.receive.take(1).compile.toList.absolve.timeout(5.seconds)
              _ <- IO(assertEquals(got.map(_.envelope.peer.host), List(source: IpAddress)))
            yield ()
          )
      )
      .absolve
      .timeout(10.seconds)
  }

  // Two channels on one loop, one preloaded with a burst and the other with one datagram: a drain bounded
  // per readiness hands the loop back before the burst is drained, so the single datagram is served first.
  test("a channel's drain stops after a bound per readiness, so another channel on its loop is served before a burst") {
    val burst = 100
    val drained = new java.util.concurrent.atomic.AtomicInteger(0)
    val servedAfter = new java.util.concurrent.atomic.AtomicInteger(-1)
    UDP
      .channel(v4, ChannelConfig.default)
      .use(full =>
        UDP
          .channel(v4, ChannelConfig.default)
          .use(single =>
            UDP
              .channel(v4, ChannelConfig.default)
              .use { sender =>
                val one = (to: SocketAddress[IpAddress]) => Outbound(Slice.of(bytes(1)), to, ECN.NotEct, None, None)
                for
                  _ <- IO(
                         assert(
                           unsafe.LiveHandle.poller(UDPChannel.state(full).live) eq unsafe.LiveHandle.poller(UDPChannel.state(single).live),
                           "the two channels are on different loops"
                         )
                       )
                  _ <- sender.sendBatch(List.fill(burst)(one(full.localAddress))).absolve
                  _ <- sender.sendBatch(List(one(single.localAddress))).absolve
                  fullDrain = full
                                .consume[DrainStop] { (_, _) =>
                                  drained.incrementAndGet(): Unit
                                  Right(())
                                }
                                .either
                  singleDrain = single
                                  .consume[DrainStop] { (_, _) =>
                                    servedAfter.set(drained.get())
                                    Left(new DrainStop)
                                  }
                                  .either
                  // The single datagram's drain ends the race; the burst's is cancelled with it.
                  _ <- IO.race(fullDrain.absolve, singleDrain.absolve).timeout(5.seconds)
                  _ <- IO(assert(servedAfter.get() < burst, s"the single datagram was served after ${servedAfter.get()} of the burst"))
                yield ()
                end for
              }
          )
      )
      .absolve
      .timeout(15.seconds)
  }

  test("a datagram larger than UDP carries fails with MessageTooLarge") {
    UDP
      .channel(v4, ChannelConfig.default)
      .use(sender =>
        UDP
          .channel(v4, ChannelConfig.default)
          .use(receiver =>
            for
              result <-
                sender.sendBatch(List(Outbound(Slice.of(bytes(70000)), receiver.localAddress, ECN.NotEct, None, None))).either.absolve
              _ <- IO(assertEquals(result, Left(EmileError.IO.MessageTooLarge)))
            yield ()
          )
      )
      .absolve
      .timeout(10.seconds)
  }

  // Loopback's MTU is above the largest datagram, so the setting is read back rather than tripped.
  test("PmtudMode.Do forbids fragmentation on the channel's socket") {
    UDP
      .channel(v4, ChannelConfig.default.copy(pmtud = PmtudMode.Do))
      .use(channel =>
        Eff.suspend {
          val value = stackalloc[CInt]()
          val length = stackalloc[posixSocket.socklen_t]()
          !length = 4.toUInt
          assertEquals(
            posixSocket.getsockopt(UDPChannel.state(channel).fd, IpProtoIp, IpMtuDiscover, value.asInstanceOf[Ptr[Byte]], length),
            0
          ) // scalafix:ok DisableSyntax.asInstanceOf
          assertEquals(!value, IpPmtudiscDo)
        }
      )
      .absolve
      .timeout(10.seconds)
  }

  test("connect makes pathMtu readable and reports the peer, and disconnect reverts it") {
    UDP
      .channel(v4, ChannelConfig.default.copy(pmtud = PmtudMode.Do))
      .use(receiver =>
        UDP
          .channel(v4, ChannelConfig.default.copy(pmtud = PmtudMode.Do))
          .use(sender =>
            for
              _ <- sender.connect(receiver.localAddress).absolve
              peer <- sender.peerAddress.absolve
              _ <- IO(assertEquals(peer.port, receiver.localAddress.port))
              mtu <- sender.pathMtu.absolve
              _ <- IO(assert(mtu > 0))
              _ <- sender.disconnect.absolve
              afterDisconnect <- sender.pathMtu.either.absolve
              _ <- IO(assert(afterDisconnect.isLeft))
            yield ()
          )
      )
      .absolve
      .timeout(10.seconds)
  }

  test("a connected channel round-trips a datagram to its peer") {
    val msg = bytes(24)
    UDP
      .channel(v4, ChannelConfig.default)
      .use(receiver =>
        UDP
          .channel(v4, ChannelConfig.default)
          .use(sender =>
            for
              _ <- sender.connect(receiver.localAddress).absolve
              _ <- sender
                     .sendBatch(List(Outbound(Slice.of(msg), receiver.localAddress, ECN.NotEct, None, None)))
                     .absolve
              got <- receiver.receive.take(1).compile.toList.absolve.timeout(5.seconds)
              _ <- IO(assertEquals(got.head.payload.size, msg.length))
              _ <- IO(assertEquals(got.head.envelope.peer.port, sender.localAddress.port))
            yield ()
          )
      )
      .absolve
      .timeout(10.seconds)
  }

  // linux/in.h.
  private inline val IpProtoIp = 0
  private inline val IpMtuDiscover = 10
  private inline val IpPmtudiscDo = 2

end UDPChannelSpec

// Ends the single channel's drain in the bounded-drain row.
final private class DrainStop extends Exception("stop", null, false, false) // scalafix:ok DisableSyntax.null
