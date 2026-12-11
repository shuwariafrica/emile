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

// Socket-option numbers the Scala Native posix layer does not bind, in their Linux values. Each is a kernel
// ABI constant, fixed for the platform.
private[emile] object SocketOptions:

  // `SO_PEERCRED` - `asm-generic/socket.h`.
  inline val SoPeerCred = 17

  // `SO_PEERGROUPS` - `asm-generic/socket.h`; Linux 4.13 and later.
  inline val SoPeerGroups = 59

  // `TCP_KEEPIDLE` - `netinet/tcp.h`.
  inline val TcpKeepIdle = 4

  // `TCP_KEEPINTVL` - `netinet/tcp.h`.
  inline val TcpKeepIntvl = 5

  // `TCP_KEEPCNT` - `netinet/tcp.h`.
  inline val TcpKeepCnt = 6
end SocketOptions
