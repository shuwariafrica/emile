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
import com.comcast.ip4s.IpAddress
import com.comcast.ip4s.MacAddress

/** One address bound to a network interface, from [[Net$ Net]].interfaces. An interface appears
  * once per bound address, so a dual-stack interface yields several entries sharing a `name`.
  *
  * @param link the interface's link-layer address as its link reports it, absent where the link
  *   reports none
  * @param internal whether the interface is a loopback
  */
final case class InterfaceAddress(
  name: String,
  link: Option[LinkAddress],
  internal: Boolean,
  address: IpAddress,
  netmask: IpAddress
) derives CanEqual

/** An interface's link-layer address as its link reports it: a MAC where the link addresses by a
  * six-octet EUI-48, otherwise the link's kind and the octets it reports, however many. Two
  * addresses with the same octets are equal.
  */
enum LinkAddress derives CanEqual:
  case MAC(address: MacAddress)
  case Other(kind: LinkKind, octets: Chunk[Byte])

/** The technology of an interface's link, as far as its address is concerned. */
enum LinkKind derives CanEqual:
  case Ethernet, Loopback, Tunnel, InfiniBand, PointToPoint, IEEE802154, CAN, NoAddress

  /** A kind the platform reports that emile does not name, with the platform's own number for it
    * (Linux: `ARPHRD_*`).
    */
  case Unlisted(code: Int)
