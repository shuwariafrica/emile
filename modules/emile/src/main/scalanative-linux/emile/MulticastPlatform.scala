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
import scala.scalanative.unsigned.*

// An IPv6 multicast group's membership and the sending interface, set on a socket's descriptor by
// interface index (emile_mcast.c): 0, or a negated errno.
private[emile] object MulticastPlatform:

  def membership(fd: Int, group: Array[Byte], index: Int, join: Boolean): Int =
    MulticastNative.emile_mcast6_membership(fd, group.at(0), index.toUInt, if join then 1 else 0)

  def sourceMembership(fd: Int, group: Array[Byte], source: Array[Byte], index: Int, join: Boolean): Int =
    MulticastNative.emile_mcast6_source(fd, group.at(0), source.at(0), index.toUInt, if join then 1 else 0)

  def interface(fd: Int, index: Int): Int = MulticastNative.emile_mcast6_interface(fd, index.toUInt)

@extern private object MulticastNative:
  def emile_mcast6_membership(fd: CInt, group: Ptr[Byte], index: CUnsignedInt, join: CInt): CInt = extern
  def emile_mcast6_source(fd: CInt, group: Ptr[Byte], source: Ptr[Byte], index: CUnsignedInt, join: CInt): CInt = extern
  def emile_mcast6_interface(fd: CInt, index: CUnsignedInt): CInt = extern
