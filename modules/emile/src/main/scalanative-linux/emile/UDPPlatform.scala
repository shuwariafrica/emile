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

import boilerplate.effect.EffResource
import com.comcast.ip4s.IpAddress
import com.comcast.ip4s.SocketAddress

// The `UDP` entry points this platform serves, exported into `UDP`: the batched raw-fd
// `UDPChannel`, which rests on Linux socket options libuv does not reach.
private[emile] object UDPPlatform:

  /** Bind a batched raw-fd [[UDPChannel]] on `address` with the default [[ChannelConfig]]. */
  def channel(address: SocketAddress[IpAddress]): EffResource[EmileError.Bind, UDPChannel] =
    channel(address, ChannelConfig.default)

  /** Bind a batched raw-fd [[UDPChannel]] on `address` with `config` - the QUIC-class substrate
    * with per-packet ECN, PKTINFO, GSO / GRO, and PMTUD control. The socket, its options, and the
    * capability probe all complete during acquire.
    */
  def channel(address: SocketAddress[IpAddress], config: ChannelConfig): EffResource[EmileError.Bind, UDPChannel] =
    UDPChannel.bind(address, config)
