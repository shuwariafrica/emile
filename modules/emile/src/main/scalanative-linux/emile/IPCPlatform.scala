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
import scala.scalanative.posix.sys.stat
import scala.scalanative.unsafe.CInt
import scala.scalanative.unsafe.Ptr
import scala.scalanative.unsigned.*

import boilerplate.CText
import boilerplate.effect.Eff
import boilerplate.effect.EffResource
import cats.effect.IO
import cats.effect.std.unsafe.UnboundedQueue

import emile.unsafe.LibUV
import emile.unsafe.Routing

// The `IPC` entry points this platform serves, exported into `IPC`: adoption of a listening
// descriptor the process was handed.
private[emile] object IPCPlatform:

  // The bind engine's pre-listen step for this transport: the socket file's permissions, applied
  // between the bind and the listen so it is never reachable at the umask's mode. validateBind has
  // already guaranteed permissions are set only for a filesystem-path address; the rc is a negative
  // errno, which BindMapping reads as PermissionDenied for EPERM and EACCES.
  private[emile] def preListen(@annotation.unused handle: Ptr[Byte], address: Matchable, options: IPCOptions): CInt =
    (options.permissions, address) match
      case (Some(permissions), IPCAddress.Path(value)) =>
        // validateBind refused a path C would read as another.
        CText
          .of(value)
          .fold(
            _ => ErrorCode.EINVAL.value,
            text => if stat.chmod(text.unsafePtr, Permissions.unwrap(permissions).toUInt) == 0 then 0 else -libcErrno.errno
          )
      case _ => 0

  /** Wrap an already-listening Unix-domain descriptor - one inherited from a service manager, or a
    * socket the process listened on itself - into an [[IPCServer]] on the acquiring worker's loop.
    * The descriptor's ownership passes to the handle and it is closed with the server; the caller
    * must not close it itself. Any other descriptor than a listening Unix stream socket is refused
    * with [[EmileError.Bind.InvalidDescriptor]], naming what it is, and left as it was.
    */
  def adopt(fd: Int, options: IPCOptions): EffResource[EmileError.Bind, IPCServer] =
    EffResource.make[EmileError.Bind, IPCServer](adoptAcquire(fd, options))(server => StreamServer.release(server))

  private def adoptAcquire(fd: Int, options: IPCOptions): Eff[EmileError.Bind, IPCServer] =
    adoptRefusal(fd).fold(adoptChecked(fd, options))(Eff.fail(_))

  // What IPC.adopt takes, read before the descriptor is touched: a listening Unix stream socket.
  private def adoptRefusal(fd: Int): Option[EmileError.Bind] =
    DescriptorKind.readNow(fd) match
      case Left(code) => Some(EmileError.Bind.System(ErrorCode(code)))
      case Right(DescriptorKind.Socket(SocketFamily.Unix, SocketType.Stream, true)) => None
      case Right(found) => Some(EmileError.Bind.InvalidDescriptor(found))

  private def adoptChecked(fd: Int, options: IPCOptions): Eff[EmileError.Bind, IPCServer] =
    Eff.attempt(
      for
        poller <- LibUVPollingSystem.currentPoller
        queue <- UnboundedQueue[IO, Either[EmileError.IO, Unit]]
        result <- Routing.onOwner(poller)(
                    StreamTransport
                      .adoptListening(IPC.transport, LibUV.uv_pipe_open, poller, fd, options, IPCBindFacts(reclaimed = false), queue)
                  )
        server <- IO.fromEither(result)
      yield server,
      EmileError.Bind.Unexpected(_)
    )

end IPCPlatform
