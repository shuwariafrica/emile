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

import scala.scalanative.unsafe.*

import fs2.Chunk
import com.comcast.ip4s.MacAddress

// Each interface's link-layer address on Linux, from its AF_PACKET entry in getifaddrs: the link type
// and as many octets as the link reports, where libuv copies six whatever the link reports.
private[emile] object NetPlatform:

  // FFI: the getifaddrs list walk over struct ifaddrs and sockaddr_ll by their LP64 offsets.
  // scalafix:off DisableSyntax

  // By interface name; None for a link that reports no address. An interface with no AF_PACKET entry
  // is absent. Throws nothing: a failed getifaddrs gives no links, and each address lists without one.
  def links(): Map[String, Option[LinkAddress]] =
    val head = stackalloc[Ptr[Byte]]()
    if IfAddrsNative.getifaddrs(head) != 0 then Map.empty
    else
      val out = Map.newBuilder[String, Option[LinkAddress]]
      var e = !head
      while e != null do
        val a = addr(e)
        // A link that reports no address (wireguard, tun) has an AF_PACKET entry with no sockaddr.
        if a == null then out += name(e) -> None
        else if (!a.asInstanceOf[Ptr[CUnsignedShort]]).toInt == AfPacket then
          // sockaddr_ll: sll_hatype at 8 (u16), sll_halen at 11 (u8), sll_addr from 12.
          val hatype = (!(a + 8).asInstanceOf[Ptr[CUnsignedShort]]).toInt
          val halen = (!(a + 11)).toInt & 0xff
          // glibc and musl store the entry with room for 24 address octets (sockaddr_ll_max, sockaddr_ll_hack).
          val octets = new Array[Byte](math.min(halen, 24))
          var i = 0
          while i < octets.length do
            octets(i) = a(12 + i)
            i += 1
          out += name(e) -> linkOf(hatype, octets)
        e = next(e)
      end while
      IfAddrsNative.freeifaddrs(!head)
      out.result()
    end if
  end links

  // struct ifaddrs: ifa_next at 0, ifa_name at 8, ifa_addr at 24.
  private def next(e: Ptr[Byte]): Ptr[Byte] = !e.asInstanceOf[Ptr[Ptr[Byte]]]
  private def name(e: Ptr[Byte]): String = fromCString(!(e + 8).asInstanceOf[Ptr[CString]])
  private def addr(e: Ptr[Byte]): Ptr[Byte] = !(e + 24).asInstanceOf[Ptr[Ptr[Byte]]]

  // scalafix:on DisableSyntax

  private inline val AfPacket = 17

  // linux/if_arp.h ARPHRD_* values.
  private inline val Ether = 1
  private inline val IEEE802 = 6
  private inline val InfiniBand = 32
  private inline val CAN = 280
  private inline val PPP = 512
  private val Tunnels = Set(768, 769, 776, 778, 823) // TUNNEL, TUNNEL6, SIT, IPGRE, IP6GRE
  private inline val Loopback = 772
  private inline val IEEE802154 = 804
  private inline val NoAddress = 65534

  private def kindOf(hatype: Int): LinkKind = hatype match
    case Ether | IEEE802 => LinkKind.Ethernet
    case Loopback => LinkKind.Loopback
    case t if Tunnels.contains(t) => LinkKind.Tunnel
    case InfiniBand => LinkKind.InfiniBand
    case PPP => LinkKind.PointToPoint
    case IEEE802154 => LinkKind.IEEE802154
    case CAN => LinkKind.CAN
    case NoAddress => LinkKind.NoAddress
    case other => LinkKind.Unlisted(other)

  // A MAC only for six octets on a link type that addresses by an EUI-48: Ethernet (Wi-Fi reports it
  // too) and IEEE 802. A loopback's six zero octets are its own kind's.
  private[emile] def linkOf(hatype: Int, octets: Array[Byte]): Option[LinkAddress] =
    if octets.isEmpty then None
    else if (hatype == Ether || hatype == IEEE802) && octets.length == 6 then
      MacAddress.fromBytes(octets).map(LinkAddress.MAC(_)).orElse(Some(LinkAddress.Other(kindOf(hatype), Chunk.array(octets))))
    else Some(LinkAddress.Other(kindOf(hatype), Chunk.array(octets)))

end NetPlatform

@extern private object IfAddrsNative:
  def getifaddrs(out: Ptr[Ptr[Byte]]): CInt = extern
  def freeifaddrs(list: Ptr[Byte]): Unit = extern
