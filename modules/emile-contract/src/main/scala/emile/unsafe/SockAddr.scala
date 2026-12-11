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
package emile.unsafe

import scala.scalanative.unsafe.Ptr

import com.comcast.ip4s.IpAddress
import com.comcast.ip4s.SocketAddress

// The arm's sockaddr marshalling. `storageSize` is what a buffer accepting any address family the
// platform has must be; `write` fills a zeroed buffer of that size, or answers why it cannot - a zone
// C cannot be handed - for the operation's invalid-address case; the readers answer None for a
// family the shared surface does not model, never a partly-read address.
private[emile] object SockAddr:

  val storageSize: Int = ???

  def write(address: SocketAddress[IpAddress], storage: Ptr[Byte]): Either[String, Unit] = ???

  def check(address: SocketAddress[IpAddress]): Either[String, Unit] = ???

  def read(storage: Ptr[Byte]): Option[SocketAddress[IpAddress]] = ???

  def readIp(storage: Ptr[Byte]): Option[IpAddress] = ???
