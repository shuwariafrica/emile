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
import scala.scalanative.unsafe.*
import scala.scalanative.unsigned.*

import cats.effect.IO
import cats.effect.std.unsafe.UnboundedQueue

import emile.unsafe.LibUV
import emile.unsafe.LibUVPoller
import emile.unsafe.OpOutcome
import emile.unsafe.Poller
import emile.unsafe.Routing
import emile.unsafe.StatusCompletion

// The per-kind steps the stream bind and connect engines vary in, on the `StreamServer.Acceptor` precedent.
// One instance per transport, built once by `TCP` and `IPC`; the engine below does everything else.
//
// The address parameters are `Matchable` rather than `AddressOf[K]` because the match type does not reduce
// for an abstract `K`; each descriptor supplies and consumes exactly its own kind's address type, which is
// the invariant `Socket.construct` documents.
final private[emile] class StreamTransport[K <: SocketKind, O](
  val handleType: Int,
  val init: (Ptr[Byte], Ptr[Byte]) => CInt,
  val acceptor: O => StreamServer.Acceptor,
  val preBind: (Ptr[Byte], O) => Either[EmileError.Bind, Unit],
  val bindHandle: (Ptr[Byte], Matchable, O) => CInt,
  val captureBound: Ptr[Byte] => Either[EmileError.Bind, Matchable],
  val preListen: (Ptr[Byte], Matchable, O) => CInt,
  val backlog: O => Int,
  val startConnect: (Ptr[Byte], Ptr[Byte], Matchable) => CInt,
  val captureConnected: Ptr[Byte] => Either[EmileError.Connect, (Matchable, Matchable)]
)

// The one bind-and-listen and connect engine behind `TCP` and `IPC`: handle allocation and initialisation,
// the pre-bind and pre-listen hooks, the bound-address capture, the connect request with its cancellation
// finaliser, and the cleanup on every failure path. Each transport supplies a `StreamTransport` descriptor
// and nothing else.
private[emile] object StreamTransport:

  // FFI: handle / request calloc null-checks and the uv_close cleanup paths for half-built resources.
  // scalafix:off DisableSyntax

  // Allocates, initialises, binds, and listens on the owner thread, yielding the live server or the typed
  // failure. Every failure path closes what it allocated.
  def bindInstall[K <: SocketKind, O](
    transport: StreamTransport[K, O],
    poller: LibUVPoller,
    address: Matchable,
    options: O,
    facts: Matchable,
    queue: UnboundedQueue[IO, Either[EmileError.IO, Unit]]
  ): Either[EmileError.Bind, StreamServer[K]] =
    val handle = allocHandle(transport)
    val initRc = transport.init(poller.loop, handle)
    if initRc != 0 then
      stdlib.free(handle)
      Left(BindMapping.fromCode(ErrorCode(initRc)))
    else
      transport.preBind(handle, options) match
        case Left(error) =>
          LibUV.uv_close(handle, freeHandleCb)
          Left(error)
        case Right(()) => bindAndListen(transport, poller, handle, address, options, facts, queue)
  end bindInstall

  // Wraps an already-listening descriptor into a server on `poller`'s loop, the descriptor's ownership
  // passing to the handle. `open` is the transport's `uv_*_open`.
  def adoptListening[K <: SocketKind, O](
    transport: StreamTransport[K, O],
    open: (Ptr[Byte], Int) => CInt,
    poller: LibUVPoller,
    fd: Int,
    options: O,
    facts: Matchable,
    queue: UnboundedQueue[IO, Either[EmileError.IO, Unit]]
  ): Either[EmileError.Bind, StreamServer[K]] =
    val handle = allocHandle(transport)
    val initRc = transport.init(poller.loop, handle)
    if initRc != 0 then
      stdlib.free(handle)
      Left(BindMapping.fromCode(ErrorCode(initRc)))
    else
      val openRc = open(handle, fd)
      if openRc != 0 then
        LibUV.uv_close(handle, freeHandleCb)
        Left(BindMapping.fromCode(ErrorCode(openRc)))
      else
        transport.captureBound(handle) match
          case Left(error) =>
            LibUV.uv_close(handle, freeHandleCb)
            Left(error)
          case Right(local) => listenOn(transport, poller, handle, local, options, facts, queue)
  end adoptListening

  // The cancelable connect: the request's finaliser closes the in-flight handle, which makes the connect
  // callback fire with `ECANCELED` and reclaim only the request.
  def connect[K <: SocketKind, O](
    transport: StreamTransport[K, O],
    poller: LibUVPoller,
    address: Matchable
  ): IO[Socket[K]] =
    IO.async[Socket[K]] { cb =>
      Routing.onOwner(poller):
        val handle = allocHandle(transport)
        val initRc = transport.init(poller.loop, handle)
        if initRc != 0 then
          stdlib.free(handle)
          cb(Left(ConnectMapping.fromCode(ErrorCode(initRc))))
          None
        else beginConnect(transport, poller, handle, address, cb)
    }

  val freeHandleCb: LibUV.CloseCB = Routing.freeHandleCb

  private def allocHandle[K <: SocketKind, O](transport: StreamTransport[K, O]): Ptr[Byte] =
    val handle = stdlib.calloc(1.toCSize, LibUV.uv_handle_size(transport.handleType))
    if handle == null then throw new OutOfMemoryError("emile: libuv handle allocation failed")
    else handle

  private def bindAndListen[K <: SocketKind, O](
    transport: StreamTransport[K, O],
    poller: LibUVPoller,
    handle: Ptr[Byte],
    address: Matchable,
    options: O,
    facts: Matchable,
    queue: UnboundedQueue[IO, Either[EmileError.IO, Unit]]
  ): Either[EmileError.Bind, StreamServer[K]] =
    val bindRc = transport.bindHandle(handle, address, options)
    if bindRc != 0 then
      LibUV.uv_close(handle, freeHandleCb)
      Left(BindMapping.fromCode(ErrorCode(bindRc)))
    else
      transport.captureBound(handle) match
        case Left(error) =>
          LibUV.uv_close(handle, freeHandleCb)
          Left(error)
        case Right(local) => listenOn(transport, poller, handle, local, options, facts, queue)
  end bindAndListen

  // The pre-listen hook runs before uv_listen so a hardened socket is never briefly reachable at a
  // wider mode; construct stores the server in the handle's `data` slot before uv_listen activates,
  // so a connection_cb never fires on an unstored handle.
  private def listenOn[K <: SocketKind, O](
    transport: StreamTransport[K, O],
    poller: LibUVPoller,
    handle: Ptr[Byte],
    local: Matchable,
    options: O,
    facts: Matchable,
    queue: UnboundedQueue[IO, Either[EmileError.IO, Unit]]
  ): Either[EmileError.Bind, StreamServer[K]] =
    val hardenRc = transport.preListen(handle, local, options)
    if hardenRc != 0 then closeHalfBuilt(poller, handle, hardenRc)
    else
      val server = StreamServer.construct[K](handle, poller, local, facts, queue, transport.acceptor(options))
      val listenRc = LibUV.uv_listen(handle, transport.backlog(options), StreamServer.connectionCb)
      if listenRc != 0 then closeHalfBuilt(poller, handle, listenRc)
      else Right(server)
  end listenOn

  // construct anchored the server in the data slot; clear it before uv_close or it leaks.
  private def closeHalfBuilt[K <: SocketKind](poller: LibUVPoller, handle: Ptr[Byte], rc: Int): Either[EmileError.Bind, StreamServer[K]] =
    Poller.clear(poller, handle)
    LibUV.uv_close(handle, freeHandleCb)
    Left(BindMapping.fromCode(ErrorCode(rc)))

  private def beginConnect[K <: SocketKind, O](
    transport: StreamTransport[K, O],
    poller: LibUVPoller,
    handle: Ptr[Byte],
    address: Matchable,
    cb: Either[Throwable, Socket[K]] => Unit
  ): Option[IO[Unit]] =
    val req = stdlib.calloc(1.toCSize, LibUV.uv_req_size(LibUV.UV_CONNECT))
    if req == null then
      LibUV.uv_close(handle, freeHandleCb)
      throw new OutOfMemoryError("emile: uv_connect_t allocation failed")
    Poller.storeReq(poller, req, connectCompletion(transport, cb, poller, handle), cancellable = false)
    val connectRc = transport.startConnect(req, handle, address)
    if connectRc != 0 then
      Poller.unstoreReq(poller, req)
      stdlib.free(req)
      LibUV.uv_close(handle, freeHandleCb)
      cb(Left(ConnectMapping.fromCode(ErrorCode(connectRc))))
      None
    else
      poller.metrics.connectStarted()
      // Cancellation finaliser: uv_close the in-flight handle, which makes connectCb fire with
      // UV_ECANCELED (its completion, seeing uv_is_closing, leaves the handle to the close callback).
      Some(Routing.onOwner(poller)(abortConnect(handle)))
  end beginConnect

  private def abortConnect(handle: Ptr[Byte]): Unit =
    if LibUV.uv_is_closing(handle) == 0 then LibUV.uv_close(handle, freeHandleCb)

  private def connectCompletion[K <: SocketKind, O](
    transport: StreamTransport[K, O],
    cb: Either[Throwable, Socket[K]] => Unit,
    poller: LibUVPoller,
    handle: Ptr[Byte]
  ): StatusCompletion =
    StatusCompletion(
      status => connected(transport, cb, poller, handle, status),
      t =>
        if LibUV.uv_is_closing(handle) == 0 then LibUV.uv_close(handle, freeHandleCb)
        cb(Left(EmileError.Connect.Unexpected(t)))
    )

  private def connected[K <: SocketKind, O](
    transport: StreamTransport[K, O],
    cb: Either[Throwable, Socket[K]] => Unit,
    poller: LibUVPoller,
    handle: Ptr[Byte],
    status: Int
  ): Unit =
    if LibUV.uv_is_closing(handle) != 0 then poller.metrics.connectSettled(OpOutcome.Canceled) // cancelled: the finaliser uv_close'd the handle; cb is dead
    else if status < 0 then
      LibUV.uv_close(handle, freeHandleCb)
      poller.metrics.connectSettled(OpOutcome.Errored)
      cb(Left(ConnectMapping.fromCode(ErrorCode(status))))
    else
      transport.captureConnected(handle) match
        case Left(error) =>
          LibUV.uv_close(handle, freeHandleCb)
          poller.metrics.connectSettled(OpOutcome.Errored)
          cb(Left(error))
        case Right((local, peer)) =>
          poller.metrics.connectSettled(OpOutcome.Succeeded)
          cb(Right(Socket.construct[K](handle, poller, local, peer)))
  end connected

  private[emile] val connectCb: LibUV.ConnectCB = (req: Ptr[Byte], status: CInt) =>
    Poller.enterFinalReq(req)(stdlib.free(req)) {
      case completion: StatusCompletion => completion.complete(status)
      case _ => ()
    }

  // scalafix:on DisableSyntax

end StreamTransport
