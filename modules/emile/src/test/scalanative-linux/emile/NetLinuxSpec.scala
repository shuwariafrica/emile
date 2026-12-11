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

import fs2.Chunk
import com.comcast.ip4s.MacAddress

// How a link's ARPHRD type and the octets getifaddrs reports become a LinkAddress.
final class NetLinuxSpec extends munit.FunSuite:

  private val sixOctets = Array[Byte](2, 0, 0, 0, 0, 1)

  test("six octets on an Ethernet or IEEE 802 link are a MAC") {
    val mac = MacAddress.fromBytes(sixOctets).getOrElse(fail("six octets are a MAC"))
    assertEquals(NetPlatform.linkOf(1, sixOctets), Some(LinkAddress.MAC(mac)))
    assertEquals(NetPlatform.linkOf(6, sixOctets), Some(LinkAddress.MAC(mac)))
  }

  test("a loopback's six zero octets are its own kind's, not a MAC") {
    val zeros = new Array[Byte](6)
    assertEquals(NetPlatform.linkOf(772, zeros), Some(LinkAddress.Other(LinkKind.Loopback, Chunk.array(zeros))))
  }

  test("a tunnel's address keeps every octet it reports") {
    val v4 = Array[Byte](10, 0, 0, 1)
    val v6 = Array.tabulate[Byte](16)(_.toByte)
    assertEquals(NetPlatform.linkOf(776, v4), Some(LinkAddress.Other(LinkKind.Tunnel, Chunk.array(v4))))
    assertEquals(NetPlatform.linkOf(823, v6), Some(LinkAddress.Other(LinkKind.Tunnel, Chunk.array(v6))))
  }

  test("a link that reports no octets has no address, and a type emile does not name keeps its number") {
    assertEquals(NetPlatform.linkOf(1, Array.emptyByteArray), None)
    assertEquals(NetPlatform.linkOf(999, sixOctets), Some(LinkAddress.Other(LinkKind.Unlisted(999), Chunk.array(sixOctets))))
  }

  test("two reads of one address are equal") {
    val octets = Array[Byte](10, 0, 0, 1)
    assertEquals(NetPlatform.linkOf(768, octets.clone()), NetPlatform.linkOf(768, octets.clone()))
  }

end NetLinuxSpec
