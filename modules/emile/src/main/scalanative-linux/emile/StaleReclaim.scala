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
import scala.scalanative.libc.string
import scala.scalanative.posix.sys.socket as posixSocket
import scala.scalanative.posix.sys.stat
import scala.scalanative.posix.sys.un
import scala.scalanative.posix.unistd
import scala.scalanative.unsafe.*
import scala.scalanative.unsigned.*

// The liveness probe behind `StalePolicy.Reclaim`: whether a Unix-domain socket path a bind found in use is
// a leftover that no process is accepting on.
private[emile] object StaleReclaim:

  // Decides what a bind that failed with `EmileError.Bind.AddressInUse` should do next: `Right` carries
  // whether the bind may be retried, the stale socket file having been unlinked.
  //
  // The probe is deliberately narrow. A path that is not a socket is never touched, and only `ECONNREFUSED` -
  // nothing accepting - licenses the unlink; a successful connect, a full backlog (`EAGAIN`), a connect in
  // progress, or a reset all mean a live server.
  def reclaim(address: IPCAddress, options: IPCOptions): Either[EmileError.Bind, Boolean] =
    address match
      case IPCAddress.Path(value) if options.stale == StalePolicy.Reclaim && value.nonEmpty => probeAndUnlink(value)
      case _ => Right(false)

  // Linux SOCK_NONBLOCK: the connect must not block, and a live listener with a full backlog would
  // block a plain connect indefinitely.
  private inline val SockNonblock = 0x800

  private inline val EAgain = 11
  private inline val EConnReset = 104
  private inline val EConnRefused = 111
  private inline val EInProgress = 115

  // FFI: sockaddr_un construction and the reinterpretation connect's address argument needs.
  // scalafix:off DisableSyntax

  private def probeAndUnlink(path: String): Either[EmileError.Bind, Boolean] =
    CTexts.of("socket path", path)(EmileError.Bind.InvalidAddress(_)).flatMap { text =>
      val cPath = text.unsafePtr
      val info = stackalloc[stat.stat]()
      if stat.lstat(cPath, info) != 0 then Right(false)
      else if stat.S_ISSOCK(info._13) == 0 then Right(false)
      else
        connectOutcome(path) match
          case Left(code) => Left(BindMapping.fromCode(code))
          case Right(false) => Right(false)
          case Right(true) =>
            if unistd.unlink(cPath) != 0 then Left(BindMapping.fromCode(ErrorCode(-libcErrno.errno))) else Right(true)
    }

  // Right(true) = nothing is accepting there; Right(false) = a live listener; Left = a code the
  // caller surfaces as it stands.
  private def connectOutcome(path: String): Either[ErrorCode, Boolean] =
    val fd = posixSocket.socket(posixSocket.AF_UNIX, posixSocket.SOCK_STREAM | SockNonblock, 0)
    if fd < 0 then Left(ErrorCode(-libcErrno.errno))
    else
      val addr = stackalloc[un.sockaddr_un]()
      addr._1 = posixSocket.AF_UNIX.toUShort
      val sunPath = addr.at2.asInstanceOf[Ptr[Byte]]
      string.memset(sunPath, 0, IPCAddress.SunPathMax.toCSize): Unit
      val bytes = path.getBytes("UTF-8")
      var i = 0
      while i < bytes.length do
        sunPath(i) = bytes(i)
        i += 1
      val rc = posixSocket.connect(fd, addr.asInstanceOf[Ptr[posixSocket.sockaddr]], sizeof[un.sockaddr_un].toUInt)
      val outcome =
        if rc == 0 then Right(false)
        else
          libcErrno.errno match
            case EConnRefused => Right(true)
            case EAgain | EInProgress | EConnReset => Right(false)
            // Any other errno is the caller's to see as itself: BindMapping already names EACCES and
            // EPERM as PermissionDenied, and the rest as System(code).
            case other => Left(ErrorCode(-other))
      unistd.close(fd): Unit
      outcome
    end if
  end connectOutcome

  // scalafix:on DisableSyntax

end StaleReclaim
