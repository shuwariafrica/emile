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

import boilerplate.effect.Eff
import boilerplate.effect.EffResource
import cats.effect.IO
import cats.effect.std.unsafe.UnboundedQueue

import emile.unsafe.LibUV
import emile.unsafe.LibUVPoller
import emile.unsafe.Routing

/** Entry points for local inter-process stream sockets - Unix-domain sockets on Unix, named pipes
  * on Windows ([[SocketKind.IPC]]). Bind a listener or connect a client over an [[IPCAddress]];
  * each operation runs on the worker that acquires the resource, and the resulting [[IPCServer]] /
  * [[IPCSocket]] carries that worker's loop. The byte-stream surface is the shared one on
  * [[Socket$ Socket]].
  */
object IPC:

  export IPCPlatform.*

  /** Bind a listening server on `address` with the default [[IPCOptions]]. */
  def bind(address: IPCAddress): EffResource[EmileError.Bind, IPCServer] =
    bind(address, IPCOptions.default)

  /** Bind a listening server on `address` with `options`. Binding, any socket-file permissions, and
    * listening all complete during acquire, so every failure surfaces here rather than later on the
    * accept stream, and requested permissions are applied before the server ever accepts. A
    * filesystem-path server removes its socket file on release (libuv unlinks it on close). A
    * socket file left behind by a process that died is reclaimed only where the options ask for it,
    * and only where nothing is accepting on it.
    */
  def bind(address: IPCAddress, options: IPCOptions): EffResource[EmileError.Bind, IPCServer] =
    EffResource.make[EmileError.Bind, IPCServer](bindAcquire(address, options))(server => StreamServer.release(server))

  /** Connect to the server at `address`. The connect is cancelable: a `timeout` or cancellation
    * aborts the in-flight `uv_pipe_connect2` and frees the handle. An address form that only a bind
    * accepts is rejected here.
    */
  def connect(address: IPCAddress): EffResource[EmileError.Connect, IPCSocket] =
    EffResource.makeFull[EmileError.Connect, IPCSocket](poll => poll(connectRaw(address).absolve))(socket => Socket.release(socket))

  // The bind and connect engine's IPC steps. `private[emile]` so a platform-resident entry point -
  // activated-descriptor adoption - reaches the same engine the public overloads use.
  private[emile] val transport: StreamTransport[SocketKind.IPC, IPCOptions] =
    new StreamTransport[SocketKind.IPC, IPCOptions](
      handleType = LibUV.UV_NAMED_PIPE,
      init = (loop, handle) => LibUV.uv_pipe_init(loop, handle, 0),
      acceptor = _ => ipcAcceptor,
      preBind = (_, _) => Right(()),
      bindHandle = bindName,
      captureBound = handle =>
        IPCAddress.capturePipeName(LibUV.uv_pipe_getsockname, handle).left.map(rc => BindMapping.fromCode(ErrorCode(rc))),
      preListen = IPCPlatform.preListen,
      backlog = _.listenBacklog,
      startConnect = connectName,
      captureConnected = captureConnectAddresses
    )

  private[emile] def bindAcquire(address: IPCAddress, options: IPCOptions): Eff[EmileError.Bind, IPCServer] =
    IPCAddress.validateBind(address, options) match
      case Some(detail) => Eff.fail(EmileError.Bind.InvalidAddress(detail))
      case None =>
        Eff.attempt(
          for
            poller <- LibUVPollingSystem.currentPoller
            queue <- UnboundedQueue[IO, Either[EmileError.IO, Unit]]
            result <- Routing.onOwner(poller)(bindOrReclaim(poller, address, options, queue))
            server <- IO.fromEither(result)
          yield server,
          EmileError.Bind.Unexpected(_)
        )

  private def connectRaw(address: IPCAddress): Eff[EmileError.Connect, IPCSocket] =
    IPCAddress.validateConnect(address) match
      case Some(detail) => Eff.fail(EmileError.Connect.InvalidAddress(detail))
      case None =>
        Eff.attempt(
          for
            poller <- LibUVPollingSystem.currentPoller
            socket <- StreamTransport.connect(transport, poller, address)
          yield socket,
          EmileError.Connect.Unexpected(_)
        )

  // A bind that finds the address in use consults the platform's stale-socket policy, which either
  // declines (the shipped behaviour) or unlinks a socket file no process is accepting on and
  // licenses exactly one retry. A second AddressInUse means a third process won the window.
  private def bindOrReclaim(
    poller: LibUVPoller,
    address: IPCAddress,
    options: IPCOptions,
    queue: UnboundedQueue[IO, Either[EmileError.IO, Unit]]
  ): Either[EmileError.Bind, IPCServer] =
    StreamTransport.bindInstall(transport, poller, address, options, IPCBindFacts(reclaimed = false), queue) match
      case Left(EmileError.Bind.AddressInUse) =>
        StaleReclaim.reclaim(address, options) match
          case Left(error) => Left(error)
          case Right(false) => Left(EmileError.Bind.AddressInUse)
          case Right(true) => StreamTransport.bindInstall(transport, poller, address, options, IPCBindFacts(reclaimed = true), queue)
      case other => other

  // Shared (not built per bind): an IPC server carries no per-socket options, so finish is a no-op.
  private val ipcAcceptor: StreamServer.Acceptor =
    new StreamServer.Acceptor(
      handleType = LibUV.UV_NAMED_PIPE,
      initClient = (loop, client) => LibUV.uv_pipe_init(loop, client, 0),
      captureAddresses = captureIpcAddresses,
      finish = _ => Eff.succeed(())
    )

  private def captureIpcAddresses(handle: Ptr[Byte]): Either[EmileError.IO, (Matchable, Matchable)] =
    for
      local <- IPCAddress.capturePipeName(LibUV.uv_pipe_getsockname, handle).left.map(code => IOMapping.fromCode(ErrorCode(code)))
      peer <- IPCAddress.capturePipeName(LibUV.uv_pipe_getpeername, handle).left.map(code => IOMapping.fromCode(ErrorCode(code)))
    yield (local, peer)

  private def captureConnectAddresses(handle: Ptr[Byte]): Either[EmileError.Connect, (Matchable, Matchable)] =
    for
      local <- IPCAddress.capturePipeName(LibUV.uv_pipe_getsockname, handle).left.map(code => ConnectMapping.fromCode(ErrorCode(code)))
      peer <- IPCAddress.capturePipeName(LibUV.uv_pipe_getpeername, handle).left.map(code => ConnectMapping.fromCode(ErrorCode(code)))
    yield (local, peer)

  // FFI: the reinterpretation of the engine's Matchable address as this transport's own type.
  // scalafix:off DisableSyntax

  private def bindName(handle: Ptr[Byte], address: Matchable, @annotation.unused options: IPCOptions): CInt =
    val buf = stackalloc[Byte](IPCAddress.NameMax)
    val namelen = IPCAddress.writeName(address.asInstanceOf[IPCAddress], buf)
    LibUV.uv_pipe_bind2(handle, buf, namelen, LibUV.UV_PIPE_NO_TRUNCATE.toUInt)

  private def connectName(req: Ptr[Byte], handle: Ptr[Byte], address: Matchable): CInt =
    val buf = stackalloc[Byte](IPCAddress.NameMax)
    val namelen = IPCAddress.writeName(address.asInstanceOf[IPCAddress], buf)
    LibUV.uv_pipe_connect2(req, handle, buf, namelen, LibUV.UV_PIPE_NO_TRUNCATE.toUInt, StreamTransport.connectCb)

  // scalafix:on DisableSyntax

end IPC
