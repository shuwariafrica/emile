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

import scala.scalanative.libc.errno as libcErrno
import scala.scalanative.posix.sys.socket as posixSocket
import scala.scalanative.runtime.Intrinsics
import scala.scalanative.runtime.fromRawPtr
import scala.scalanative.unsafe.*
import scala.scalanative.unsigned.*

import emile.unsafe.SocketOptions

/** The identity the kernel attests for the process at the peer end of a connected [[IPCSocket]] -
  * what a server authorises a local client against.
  *
  * `SO_PEERCRED` reports the peer's EFFECTIVE identifiers, and the whole record is a snapshot taken
  * when the connection was established: a peer that has since changed identity, or exited and left
  * its identifier to be reused, is not reflected here. Reached through `Socket.peerIdentity`.
  *
  * @param groups the peer's supplementary groups, which group-based admission needs; empty only if
  *   the peer genuinely has none
  */
final case class PeerIdentity(pid: Pid, euid: Uid, egid: Gid, groups: List[Gid]) derives CanEqual:

  /** Whether the peer runs as this process's own effective user - the comparison a local-IPC
    * admission policy starts from.
    */
  def isCurrentUser: Boolean = euid == Uid.current

/** Equality and the kernel read behind [[PeerIdentity]]. The companion is public because a case
  * class's `apply` and `unapply` live here: a consumer destructures a peer identity through it.
  */
object PeerIdentity:

  // peer-identity FFI: struct reinterpretation for getsockopt's void* argument.
  // scalafix:off DisableSyntax

  // struct ucred { pid_t pid; uid_t uid; gid_t gid; } - a signed pid and two unsigned ids, 32 bits each
  // on Linux; an id at or above 2^31 (user-namespace ranges, the overflow id) reads as itself.
  private type Ucred = CStruct3[CInt, CUnsignedInt, CUnsignedInt]

  private inline val ERange = 34

  // The length-query call passes no buffer; explicit nulls keep a bare `null` out of a Ptr position.
  private val nullPtr: CVoidPtr = fromRawPtr(Intrinsics.castLongToRawPtr(0L))

  // Reads `fd`'s peer identity, or the errno-derived libuv code of the failing `getsockopt`.
  private[emile] def read(fd: Int): Either[ErrorCode, PeerIdentity] =
    val cred = stackalloc[Ucred]()
    val len = stackalloc[posixSocket.socklen_t]()
    !len = sizeof[Ucred].toUInt
    if posixSocket.getsockopt(fd, posixSocket.SOL_SOCKET, SocketOptions.SoPeerCred, cred.asInstanceOf[CVoidPtr], len) < 0 then
      Left(ErrorCode(-libcErrno.errno))
    else readGroups(fd).map(groups => PeerIdentity(Pid.trusted(cred._1), Uid.trusted(cred._2.toLong), Gid.trusted(cred._3.toLong), groups))

  // SO_PEERGROUPS with a too-small buffer fails ERANGE and writes the REQUIRED length back into
  // optlen (net/core/sock.c, case SO_PEERGROUPS), so a zero-length call is the length query and the
  // second call reads exactly that many - a peer with more supplementary groups than any fixed
  // buffer would hold is still served.
  private def readGroups(fd: Int): Either[ErrorCode, List[Gid]] =
    val len = stackalloc[posixSocket.socklen_t]()
    !len = 0.toUInt
    val queried = posixSocket.getsockopt(fd, posixSocket.SOL_SOCKET, SocketOptions.SoPeerGroups, nullPtr, len)
    val queryErrno = libcErrno.errno
    if queried < 0 && queryErrno != ERange then Left(ErrorCode(-queryErrno))
    else
      val count = (!len).toInt / sizeof[CUnsignedInt].toInt
      val buffer = stackalloc[CUnsignedInt](math.max(count, 1))
      if posixSocket.getsockopt(fd, posixSocket.SOL_SOCKET, SocketOptions.SoPeerGroups, buffer.asInstanceOf[CVoidPtr], len) < 0 then
        Left(ErrorCode(-libcErrno.errno))
      else Right(List.tabulate(count)(i => Gid.trusted(buffer(i).toLong)))

  // scalafix:on DisableSyntax

end PeerIdentity
