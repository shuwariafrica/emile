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

import scala.scalanative.libc.stdlib
import scala.scalanative.posix.sys.socket as posixSocket
import scala.scalanative.posix.unistd
import scala.scalanative.unsafe.*
import scala.scalanative.unsigned.*

import boilerplate.effect.Eff
import boilerplate.effect.EffResource
import cats.effect.IO

import emile.unsafe.LibUV
import emile.unsafe.LibUVPoller
import emile.unsafe.Routing

// `socketpair(2)` adopted into a pair of `uv_pipe_t` handles - the Unix realisation of `Socket.pair`.
private[emile] object SocketPairPlatform:

  val pair: EffResource[EmileError.IO, (Socket[PairKind], Socket[PairKind])] =
    EffResource.make[EmileError.IO, (Socket[PairKind], Socket[PairKind])](acquire)(release)

  private def acquire: Eff[EmileError.IO, (Socket[PairKind], Socket[PairKind])] =
    Eff.attempt(
      for
        poller <- LibUVPollingSystem.currentPoller
        result <- Routing.onOwner(poller)(makePair(poller))
        pair <- IO.fromEither(result)
      yield pair,
      EmileError.IO.Unexpected(_)
    )

  private def release(pair: (Socket[PairKind], Socket[PairKind])): IO[Unit] =
    Socket.release(pair._1).flatMap(_ => Socket.release(pair._2))

  // FFI: handle calloc with throw-on-OOM, and uv_close cleanup of a half-built pair.
  // scalafix:off DisableSyntax

  // socketpair, then adopt each fd into a uv_pipe_t; the pair's endpoints are unnamed. On a partial
  // failure the already-adopted handle is uv_close'd and any un-adopted fd is closed directly.
  private def makePair(poller: LibUVPoller): Either[EmileError.IO, (Socket[PairKind], Socket[PairKind])] =
    val fds = stackalloc[CInt](2)
    val rc = LibUV.uv_socketpair(posixSocket.SOCK_STREAM, 0, fds, 0, 0)
    if rc != 0 then Left(IOMapping.fromCode(ErrorCode(rc)))
    else
      adopt(poller, fds(0)) match
        case Left(code0) =>
          unistd.close(fds(1)): Unit
          Left(IOMapping.fromCode(ErrorCode(code0)))
        case Right(handle0) =>
          adopt(poller, fds(1)) match
            case Left(code1) =>
              LibUV.uv_close(handle0, freeHandleCb)
              Left(IOMapping.fromCode(ErrorCode(code1)))
            case Right(handle1) =>
              Right(
                (
                  Socket.construct[PairKind](handle0, poller, IPCAddress.Unnamed, IPCAddress.Unnamed),
                  Socket.construct[PairKind](handle1, poller, IPCAddress.Unnamed, IPCAddress.Unnamed)
                )
              )
    end if
  end makePair

  // Adopts `fd` into a fresh uv_pipe_t. On failure the fd is closed (a successful adopt hands fd
  // ownership to the handle, closed by uv_close); Left carries the libuv rc.
  private def adopt(poller: LibUVPoller, fd: Int): Either[Int, Ptr[Byte]] =
    val handle = stdlib.calloc(1.toCSize, LibUV.uv_handle_size(LibUV.UV_NAMED_PIPE))
    if handle == null then throw new OutOfMemoryError("emile: uv_pipe_t allocation failed")
    val initRc = LibUV.uv_pipe_init(poller.loop, handle, 0)
    if initRc != 0 then
      stdlib.free(handle)
      unistd.close(fd): Unit
      Left(initRc)
    else
      val openRc = LibUV.uv_pipe_open(handle, fd)
      if openRc != 0 then
        unistd.close(fd): Unit
        LibUV.uv_close(handle, freeHandleCb)
        Left(openRc)
      else Right(handle)

  private val freeHandleCb: LibUV.CloseCB = (handle: Ptr[Byte]) => stdlib.free(handle)

  // scalafix:on DisableSyntax

end SocketPairPlatform
