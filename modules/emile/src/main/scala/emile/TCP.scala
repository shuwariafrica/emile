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

import boilerplate.effect.Eff
import boilerplate.effect.EffResource
import cats.data.NonEmptyList
import cats.effect.IO
import cats.effect.std.unsafe.UnboundedQueue
import com.comcast.ip4s.Host
import com.comcast.ip4s.IpAddress
import com.comcast.ip4s.Port
import com.comcast.ip4s.SocketAddress

import emile.unsafe.LibUV
import emile.unsafe.Routing
import emile.unsafe.SockAddr

/** Entry points for TCP bind and connect. Each operation runs on the worker that acquires the
  * resource; the resulting [[TCPServer]] / [[TCPSocket]] carries that worker's loop.
  */
object TCP:

  export TCPPlatform.*

  /** Bind a listening server on `address` with the default [[TCPOptions]]. */
  def bind(address: SocketAddress[IpAddress]): EffResource[EmileError.Bind, TCPServer] =
    bind(address, TCPOptions.default)

  /** Bind a listening server on `address` with `options`. Binding and listening complete during
    * acquire, so every failure surfaces here rather than later on the connection stream.
    */
  def bind(address: SocketAddress[IpAddress], options: TCPOptions): EffResource[EmileError.Bind, TCPServer] =
    EffResource.make[EmileError.Bind, TCPServer](bindAcquire(address, options))(server => StreamServer.release(server))

  /** Connect to `address` with the default [[TCPOptions]]. */
  def connect(address: SocketAddress[IpAddress]): EffResource[EmileError.Connect | EmileError.IO, TCPSocket] =
    connect(address, TCPOptions.default)

  /** Connect to `address` with `options`. The connect is cancelable: a `timeout` or cancellation
    * aborts the in-flight `uv_tcp_connect` and frees the handle. A connect failure is
    * [[EmileError.Connect]]; a failure to apply `options` to the established socket is the
    * [[EmileError.IO]] it is (a socket-option error, not a connect one), not buried under
    * `Connect`.
    */
  def connect(address: SocketAddress[IpAddress], options: TCPOptions): EffResource[EmileError.Connect | EmileError.IO, TCPSocket] =
    EffResource
      .makeFull[EmileError.Connect | EmileError.IO, TCPSocket](poll => poll(connectRaw(address).absolve))(socket => Socket.release(socket))
      .evalTap(socket => Socket.applyOptions(socket, options))

  /** Connect by hostname with the default [[TCPOptions]]. */
  def connect(host: Host, port: Port): EffResource[EmileError.HostConnect | EmileError.IO, TCPSocket] =
    connect(host, port, TCPOptions.default)

  /** Connect by hostname with `options`. Resolves the host through [[DNS]] then attempts the
    * addresses serially in resolver order; the first success wins. Resolver failure surfaces as
    * [[EmileError.DNS]] and connect failure as [[EmileError.Connect]] - both through their common
    * parent [[EmileError.HostConnect]] - while a failure to apply `options` is the
    * [[EmileError.IO]] it is.
    */
  def connect(host: Host, port: Port, options: TCPOptions): EffResource[EmileError.HostConnect | EmileError.IO, TCPSocket] =
    EffResource
      .makeFull[EmileError.HostConnect | EmileError.IO, TCPSocket](poll => poll(hostConnectAcquire(host, port).absolve))(socket =>
        Socket.release(socket)
      )
      .evalTap(socket => Socket.applyOptions(socket, options))

  // The bind and connect engine's TCP steps. `private[emile]` so a platform-resident entry point - per-worker
  // binding, activated-descriptor adoption - reaches the same engine the public overloads use.
  private[emile] val transport: StreamTransport[SocketKind.TCP, TCPOptions] =
    new StreamTransport[SocketKind.TCP, TCPOptions](
      handleType = LibUV.UV_TCP,
      init = (loop, handle) => LibUV.uv_tcp_init(loop, handle),
      acceptor = tcpAcceptor,
      preBind = configurePreBind,
      bindHandle = (handle, address, options) => bindSockaddr(handle, address, options),
      captureBound = handle => Socket.localAddressOf(handle).left.map(toBindError),
      preListen = (_, _, _) => 0,
      backlog = _.listenBacklog,
      startConnect = connectSockaddr,
      captureConnected = captureConnectAddresses
    )

  private[emile] def bindAcquire(address: SocketAddress[IpAddress], options: TCPOptions): Eff[EmileError.Bind, TCPServer] =
    SockAddr.check(address).fold(detail => Eff.fail(EmileError.Bind.InvalidAddress(detail)), _ => bindChecked(address, options))

  private def bindChecked(address: SocketAddress[IpAddress], options: TCPOptions): Eff[EmileError.Bind, TCPServer] =
    Eff.attempt(
      for
        poller <- LibUVPollingSystem.currentPoller
        queue <- UnboundedQueue[IO, Either[EmileError.IO, Unit]]
        result <- Routing.onOwner(poller)(StreamTransport.bindInstall(transport, poller, address, options, (), queue))
        server <- IO.fromEither(result)
      yield server,
      EmileError.Bind.Unexpected(_)
    )

  private def connectRaw(address: SocketAddress[IpAddress]): Eff[EmileError.Connect, TCPSocket] =
    SockAddr.check(address).fold(detail => Eff.fail(EmileError.Connect.InvalidAddress(detail)), _ => connectChecked(address))

  private def connectChecked(address: SocketAddress[IpAddress]): Eff[EmileError.Connect, TCPSocket] =
    Eff.attempt(
      for
        poller <- LibUVPollingSystem.currentPoller
        socket <- StreamTransport.connect(transport, poller, address)
      yield socket,
      EmileError.Connect.Unexpected(_)
    )

  // The finish step applies the per-socket tuning, so accepted sockets get the same options as
  // connected ones.
  private def tcpAcceptor(options: TCPOptions): StreamServer.Acceptor =
    new StreamServer.Acceptor(
      handleType = LibUV.UV_TCP,
      initClient = (loop, client) => LibUV.uv_tcp_init(loop, client),
      captureAddresses = captureTcpAddresses,
      finish = socket => Socket.applyOptions(socket, options)
    )

  private def captureTcpAddresses(handle: Ptr[Byte]): Either[EmileError.IO, (Matchable, Matchable)] =
    for
      local <- Socket.localAddressOf(handle).left.map(toIoError)
      peer <- Socket.peerAddressOf(handle).left.map(toIoError)
    yield (local, peer)

  private def captureConnectAddresses(handle: Ptr[Byte]): Either[EmileError.Connect, (Matchable, Matchable)] =
    for
      local <- Socket.localAddressOf(handle).left.map(toConnectError)
      peer <- Socket.peerAddressOf(handle).left.map(toConnectError)
    yield (local, peer)

  // localAddressOf / peerAddressOf answer 0 for an address family emile cannot represent, which is
  // not a libuv code and must not be mapped as one.
  private def toBindError(rc: Int): EmileError.Bind =
    if rc == 0 then EmileError.Bind.InvalidAddress("unsupported address family") else BindMapping.fromCode(ErrorCode(rc))

  private def toConnectError(rc: Int): EmileError.Connect =
    if rc == 0 then EmileError.Connect.Unexpected(new IllegalStateException("emile: unsupported TCP address family"))
    else ConnectMapping.fromCode(ErrorCode(rc))

  private def toIoError(rc: Int): EmileError.IO =
    if rc == 0 then EmileError.IO.Unexpected(new IllegalStateException("emile: unsupported TCP address family"))
    else IOMapping.fromCode(ErrorCode(rc))

  private def hostConnectAcquire(host: Host, port: Port): Eff[EmileError.HostConnect, TCPSocket] =
    DNS.resolve(host, port).flatMap(addresses => tryAddresses(addresses.toList, Nil))

  private def tryAddresses(
    addresses: List[SocketAddress[IpAddress]],
    failures: List[EmileError.Connect]
  ): Eff[EmileError.HostConnect, TCPSocket] =
    addresses match
      case Nil =>
        // failures accumulate newest-first; restore resolver order. A single failure surfaces
        // directly; multiple are aggregated so no per-address diagnostic is discarded.
        val error: EmileError.Connect = NonEmptyList.fromList(failures.reverse) match
          case Some(NonEmptyList(only, Nil)) => only
          case Some(nel) => EmileError.Connect.AllAddressesFailed(nel)
          case None => EmileError.Connect.Unexpected(new IllegalStateException("emile: empty DNS result"))
        Eff.fail(error)
      case head :: rest => connectRaw(head).catchAll(err => tryAddresses(rest, err :: failures))

  // FFI: sockaddr calloc null-checks and the reinterpretation of the engine's Matchable address.
  // scalafix:off DisableSyntax

  private def configurePreBind(handle: Ptr[Byte], options: TCPOptions): Either[EmileError.Bind, Unit] =
    if options.simultaneousAccepts then Right(())
    else
      val rc = LibUV.uv_tcp_simultaneous_accepts(handle, 0)
      if rc != 0 then Left(BindMapping.fromCode(ErrorCode(rc))) else Right(())

  private def bindSockaddr(handle: Ptr[Byte], address: Matchable, options: TCPOptions): CInt =
    withSockaddr(address)(sockaddr => LibUV.uv_tcp_bind(handle, sockaddr, bindFlags(options)))

  private def connectSockaddr(req: Ptr[Byte], handle: Ptr[Byte], address: Matchable): CInt =
    withSockaddr(address)(sockaddr => LibUV.uv_tcp_connect(req, handle, sockaddr, StreamTransport.connectCb))

  // The sockaddr is heap-allocated because libuv copies it out of the call; a stack cell would not
  // outlive a connect that libuv defers.
  private def withSockaddr(address: Matchable)(use: Ptr[Byte] => CInt): CInt =
    val sockaddr = stdlib.calloc(1.toCSize, SockAddr.storageSize.toCSize)
    if sockaddr == null then throw new OutOfMemoryError("emile: sockaddr allocation failed")
    // bindAcquire and connectRaw refused an address `write` would before reaching here.
    val rc = SockAddr.write(address.asInstanceOf[SocketAddress[IpAddress]], sockaddr).fold(_ => ErrorCode.EINVAL.value, _ => use(sockaddr))
    stdlib.free(sockaddr)
    rc

  private def bindFlags(options: TCPOptions): CUnsignedInt =
    val reuse = if options.reusePort then LibUV.UV_TCP_REUSEPORT else 0
    val ipv6 = if options.ipv6Only then LibUV.UV_TCP_IPV6ONLY else 0
    (reuse | ipv6).toUInt

  // scalafix:on DisableSyntax

end TCP
