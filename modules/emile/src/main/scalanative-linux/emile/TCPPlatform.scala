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

import boilerplate.effect.Eff
import boilerplate.effect.EffResource
import cats.effect.IO
import cats.effect.std.unsafe.UnboundedQueue
import com.comcast.ip4s.IpAddress
import com.comcast.ip4s.SocketAddress

import emile.unsafe.LibUV
import emile.unsafe.LibUVPoller
import emile.unsafe.Routing

// The TCP entry points this platform serves, exported into `TCP`: per-worker binding over
// `SO_REUSEPORT`, and adoption of a listening descriptor the process was handed.
private[emile] object TCPPlatform:

  /** Bind one listening server per worker loop, all sharing `address`'s port so the kernel
    * distributes accepts across them, with the default [[TCPOptions]].
    */
  def bindPerWorker(address: SocketAddress[IpAddress]): EffResource[EmileError.Bind, TCPServerPool] =
    bindPerWorker(address, TCPOptions.default)

  /** Bind one listening server per worker loop, all sharing `address`'s port through `SO_REUSEPORT`
    * so the kernel distributes incoming connections across the worker loops - the multi-core
    * accept-distribution profile, yielding a [[ServerPool$ ServerPool]]. `SO_REUSEPORT` is
    * structural to this surface and applied to every bind, so [[TCPOptions.reusePort]] is not
    * consulted here (it keeps its single-bind, cross-process meaning on [[TCP.bind]]). Acquire is
    * all-or-nothing: every listener binds and listens during acquire, and any failure releases
    * those already bound and surfaces the typed [[EmileError.Bind]] here rather than later on an
    * accept stream.
    */
  def bindPerWorker(address: SocketAddress[IpAddress], options: TCPOptions): EffResource[EmileError.Bind, TCPServerPool] =
    EffResource.make[EmileError.Bind, TCPServerPool](bindPerWorkerAcquire(address, options))(pool => ServerPool.release(pool))

  /** Wrap an already-listening TCP descriptor - one inherited from a service manager, or a socket
    * the process listened on itself - into a [[TCPServer]] on the acquiring worker's loop. The
    * descriptor's ownership passes to the handle and it is closed with the server; the caller must
    * not close it itself. `uv_listen` is re-armed on the adopted handle, which the kernel accepts
    * for an already-listening socket.
    */
  def adopt(fd: Int, options: TCPOptions): EffResource[EmileError.Bind, TCPServer] =
    EffResource.make[EmileError.Bind, TCPServer](adoptAcquire(fd, options))(server => StreamServer.release(server))

  private def adoptAcquire(fd: Int, options: TCPOptions): Eff[EmileError.Bind, TCPServer] =
    Eff.attempt(
      for
        poller <- LibUVPollingSystem.currentPoller
        queue <- UnboundedQueue[IO, Either[EmileError.IO, Unit]]
        result <- Routing.onOwner(poller)(
                    StreamTransport.adoptListening(TCP.transport, LibUV.uv_tcp_open, poller, fd, options, (), queue)
                  )
        server <- IO.fromEither(result)
      yield server,
      EmileError.Bind.Unexpected(_)
    )

  private def bindPerWorkerAcquire(address: SocketAddress[IpAddress], options: TCPOptions): Eff[EmileError.Bind, TCPServerPool] =
    // SO_REUSEPORT is structural to this surface: forced on regardless of options.reusePort, which
    // is not consulted here (the flag is then set on every one of the N binds).
    val reuseOptions = options.copy(reusePort = true)
    Eff.attempt(
      for
        pollers <- LibUVPollingSystem.allPollers
        listeners <- bindListeners(pollers, address, reuseOptions)
        pool <- IO.fromEither(listeners)
      yield ServerPool.construct(pool),
      EmileError.Bind.Unexpected(_)
    )

  // Bind the first listener to `address` to resolve the concrete (possibly ephemeral) port, then
  // bind one further listener per remaining worker loop to that resolved address, so all N share
  // the one port.
  private def bindListeners(
    pollers: List[LibUVPoller],
    address: SocketAddress[IpAddress],
    options: TCPOptions
  ): IO[Either[EmileError.Bind, List[TCPServer]]] =
    pollers match
      case Nil =>
        IO.pure(Left(EmileError.Bind.Unexpected(new IllegalStateException("emile: no worker loops registered for bindPerWorker"))))
      case first :: rest =>
        bindOne(first, address, options).flatMap:
          case Left(error) => IO.pure(Left(error))
          case Right(head) => bindRemaining(rest, head.address, options, head :: Nil)

  // All-or-nothing: on any failure the listeners already bound (newest-first in `acquired`) are
  // released before the typed error surfaces, so a failed acquire leaks no listener.
  private def bindRemaining(
    pollers: List[LibUVPoller],
    address: SocketAddress[IpAddress],
    options: TCPOptions,
    acquired: List[TCPServer]
  ): IO[Either[EmileError.Bind, List[TCPServer]]] =
    pollers match
      case Nil => IO.pure(Right(acquired.reverse))
      case poller :: rest =>
        bindOne(poller, address, options).flatMap:
          case Right(server) => bindRemaining(rest, address, options, server :: acquired)
          case Left(error) => releaseAll(acquired).as(Left(error))

  // One listener on `poller`'s loop through the shared bind engine, each with its own connection
  // queue.
  private def bindOne(poller: LibUVPoller, address: SocketAddress[IpAddress], options: TCPOptions): IO[Either[EmileError.Bind, TCPServer]] =
    UnboundedQueue[IO, Either[EmileError.IO, Unit]].flatMap(queue =>
      Routing.onOwner(poller)(StreamTransport.bindInstall(TCP.transport, poller, address, options, (), queue))
    )

  private def releaseAll(servers: List[TCPServer]): IO[Unit] =
    servers.foldLeft(IO.unit)((close, server) => close *> StreamServer.release(server))

end TCPPlatform
