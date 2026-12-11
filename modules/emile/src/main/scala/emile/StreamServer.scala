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

import scala.annotation.targetName
import scala.scalanative.libc.stdlib
import scala.scalanative.unsafe.*
import scala.scalanative.unsigned.*

import boilerplate.ErrorTest
import boilerplate.effect.Eff
import boilerplate.effect.EffResource
import boilerplate.stream.EffStream
import cats.effect.IO
import cats.effect.std.Semaphore
import cats.effect.std.Supervisor
import cats.effect.std.unsafe.UnboundedQueue
import fs2.Stream

import emile.unsafe.Callback
import emile.unsafe.LibUV
import emile.unsafe.LibUVPoller
import emile.unsafe.LiveHandle
import emile.unsafe.Poller
import emile.unsafe.Routing

final private[emile] class StreamServerState(
  val live: LiveHandle,
  val address: Matchable,
  val bindFacts: Matchable,
  val connections: UnboundedQueue[IO, Either[EmileError.IO, Unit]],
  val acceptor: StreamServer.Acceptor
) extends Callback:
  // A connection callback whose body threw: the accept that takes this signal fails with the defect.
  def fault(t: Throwable): Unit = connections.unsafeOffer(Left(EmileError.IO.Unexpected(t)))

/** A listening stream server, parameterised by its [[SocketKind]] - the shared accept surface of
  * TCP and [[IPC$ IPC]] (Unix-domain / named-pipe) listeners. Covariant in `K`, so a [[TCPServer]]
  * is usable as an [[AnyServer]]. Accept operations are on [[StreamServer$ StreamServer]].
  */
opaque type StreamServer[+K <: SocketKind] = StreamServerState

/** A listening TCP server, acquired through [[TCP$ TCP]]. */
type TCPServer = StreamServer[SocketKind.TCP]

/** A listening [[IPC$ IPC]] (Unix-domain / named-pipe) server, acquired through [[IPC$ IPC]]. */
type IPCServer = StreamServer[SocketKind.IPC]

/** A stream server of any kind - the neutral spelling over which the shared operations resolve. */
type AnyServer = StreamServer[SocketKind]

/** Accept operations, the per-kind accept strategy, factories, and equality for [[StreamServer]].
  * The accept machinery is defined once over `StreamServer[K]` and shared by every kind; the
  * kind-specific steps (client-handle init, address capture, post-accept finish) are carried by the
  * [[Acceptor]] each transport builds at bind. Accepting on a `StreamServer[K]` yields a
  * `Socket[K]`, so the right kind-specific socket operations resolve.
  *
  * As with [[Socket$ Socket]], every operation reaches the raw handle through
  * [[emile.unsafe.LiveHandle LiveHandle]], so an accept after the server's resource has released is
  * a typed [[EmileError.IO.AlreadyClosed]], not a use-after-free.
  */
object StreamServer:

  export StreamServerPlatform.*

  given canEqual: [K <: SocketKind] => CanEqual[StreamServer[K], StreamServer[K]] = CanEqual.derived

  // The per-kind accept strategy a `StreamServer` is built with - how to allocate, initialise, and address
  // a client handle, and the post-accept `finish` step (the TCP tuning; nothing for IPC). Built once at bind
  // by the transport entry (`TCP` / `IPC`) and carried in the server state, so the shared
  // accept machinery stays kind-agnostic.
  final private[emile] class Acceptor(
    val handleType: Int,
    val initClient: (Ptr[Byte], Ptr[Byte]) => CInt,
    val captureAddresses: Ptr[Byte] => Either[EmileError.IO, (Matchable, Matchable)],
    val finish: AnySocket => Eff[EmileError.IO, Unit]
  )

  extension [K <: SocketKind](server: StreamServer[K])

    /** The local address the server is bound to, at the precise type for its kind - captured at
      * bind.
      */
    def address: AddressOf[K] =
      // phantom-guided: construct[K] stores exactly the AddressOf[K] for this kind.
      server.address.asInstanceOf[AddressOf[K]] // scalafix:ok DisableSyntax.asInstanceOf

    // What the bind itself observed, in the transport's own type - the seam a platform-resident
    // accessor reads. TCP has nothing to report and stores unit.
    private[emile] def facts: Matchable = server.bindFacts

    /** Stream of accept tokens, each a resource that accepts one connection when used, yielding a
      * `Socket[K]`. The socket's lifetime is the handler's `use` scope, so this is safe under every
      * combinator - concurrent `server.accepted.parEvalMapUnordered(n)(_.use(handle))` and serial
      * `server.accepted.evalMap(_.use(handle))` alike. Pull-style accept - libuv stops the listener
      * watcher between `uv_connection_cb` and the next `uv_accept`, so kernel backlog absorbs all
      * slack between arrivals and pulls.
      */
    def accepted: EffStream[EmileError.IO, EffResource[EmileError.IO, Socket[K]]] =
      Stream.emit(server.acceptOne).covary[Eff.Of[EmileError.IO]].repeat

    /** A single accepted connection as a scoped resource - the socket closes when the resource's
      * scope ends. The kind's post-accept finish step (TCP tuning; nothing for IPC) runs before the
      * socket is yielded.
      */
    def acceptOne: EffResource[EmileError.IO, Socket[K]] =
      // makeFull keeps the accept wait cancelable: Resource.make's acquire is uncancelable, which would
      // mask acceptNext's poll(take) and hang a cancelled idle accept (e.g. a graceful shutdown).
      EffResource
        .makeFull[EmileError.IO, Socket[K]](poll => poll(acceptNext(server).absolve))(socket => Socket.release(socket))
        .evalTap(socket => server.acceptor.finish(socket))

    /** Accepts connections and runs `handler` on each, up to `maxConcurrent` at a time, until
      * `shutdown` completes; the socket is released when its handler returns. The server is
      * resilient - one connection never brings down the rest: a failing handler, a failed accept,
      * or a handler defect goes to `onError` (a defect as `EmileError.IO.Unexpected`) and the loop
      * carries on. `shutdown` drains rather than cancels, letting in-flight handlers finish before
      * the effect returns, so a handler that never returns holds shutdown open. Compose
      * [[accepted]] directly for a server that stops on the first failure.
      */
    @targetName("ext_serve")
    def serve[E <: Throwable](maxConcurrent: Int, shutdown: IO[Unit])(handler: Socket[K] => Eff[E, Unit])(
      onError: (EmileError.IO | E) => IO[Unit]
    )(using ErrorTest[E]): Eff[Nothing, Unit] =
      serveLoop(server, maxConcurrent, shutdown, onError, handler)

    /** As the general [[serve]], for a handler that publishes no typed error of its own: everything
      * reaching `onError` is then emile's, a defect arriving as [[EmileError.IO.Unexpected]].
      */
    @targetName("ext_serveInfallible")
    def serve(maxConcurrent: Int, shutdown: IO[Unit])(handler: Socket[K] => Eff[Nothing, Unit])(
      onError: EmileError.IO => IO[Unit]
    ): Eff[Nothing, Unit] =
      // Pinning E = Nothing on a more specific handler keeps the solver from widening it to Throwable,
      // whose type test is the identity - every defect would then reach onError raw, unwrapped.
      serveLoop[K, Nothing](server, maxConcurrent, shutdown, onError, handler)

  end extension

  // Build the server state of kind `K` and register it for the listen handle so `connectionCb` finds it.
  // Storing here, inside the companion, avoids an opaque-type cast at the call site.
  private[emile] def construct[K <: SocketKind](
    handle: Ptr[Byte],
    poller: LibUVPoller,
    address: Matchable,
    facts: Matchable,
    connections: UnboundedQueue[IO, Either[EmileError.IO, Unit]],
    acceptor: Acceptor
  ): StreamServer[K] =
    val state = new StreamServerState(LiveHandle(poller, handle), address, facts, connections, acceptor)
    Poller.store(poller, handle, state)
    state

  // Release the listener through `LiveHandle`: mark it closed - so a racing accept
  // yields a typed `EmileError.IO.AlreadyClosed` rather than touching a freed handle - then `uv_close` it.
  // The close releases the state's token and stores its own completion in one owner-thread step, which
  // stops any further `connection_cb`.
  private[emile] def release(server: AnyServer): IO[Unit] =
    LiveHandle.closeOnOwner(server.live)(_ => server.connections.unsafeOffer(closedSignal))

  // `uv_connection_cb`, on the server's loop thread: offers a connection signal to the accept queue. libuv on
  // Linux load-sheds accept failures itself and only ever calls this with status 0; the negative-status
  // branch carries the accept errors other platforms deliver here.
  private[emile] val connectionCb: LibUV.ConnectionCB = (handle: Ptr[Byte], status: CInt) =>
    Poller.enter(handle)(()) {
      case state: StreamServerState =>
        val signal: Either[EmileError.IO, Unit] = if status < 0 then Left(IOMapping.fromCode(ErrorCode(status))) else Right(())
        state.connections.unsafeOffer(signal)
      case _ => ()
    }

  // The wait is cancelable, but the take -> uv_accept transition is not: a cancel that has consumed a
  // connection signal must still run uv_accept, or the accepted fd is stranded and the listener stalls.
  // The liveness check comes first because nothing will ever signal a released server's queue: without
  // it an accept on one waits for a connection that cannot arrive, rather than answering AlreadyClosed.
  private def acceptNext[K <: SocketKind](server: StreamServer[K]): Eff[EmileError.IO, Socket[K]] =
    Eff.lift(
      IO.uncancelable { poll =>
        Routing.onOwner(poller(server))(LiveHandle.tryUse(server.live, false)(_ => true)).flatMap {
          case false => IO.pure(closedAccept[K])
          case true =>
            poll(server.connections.take).flatMap:
              case Left(error) => IO.pure(Left(error))
              case Right(()) => Routing.onOwner(poller(server))(performAccept(server))
        }
      }
    )

  // The owning loop's poller - stored in the LiveHandle beside the handle, valid until release.
  private def poller(server: StreamServerState): LibUVPoller = LiveHandle.poller(server.live)

  // Closed-branch result for a LiveHandle guard whose live branch returns an Either.
  private def closedAccept[K <: SocketKind]: Either[EmileError.IO, Socket[K]] = Left(EmileError.IO.AlreadyClosed)

  // The terminal signal release offers the accept queue, so an accept parked on it is completed
  // rather than left waiting for a connection that can no longer arrive.
  private val closedSignal: Either[EmileError.IO, Unit] = Left(EmileError.IO.AlreadyClosed)

  private def serveLoop[K <: SocketKind, E <: Throwable](
    server: StreamServer[K],
    maxConcurrent: Int,
    shutdown: IO[Unit],
    onError: (EmileError.IO | E) => IO[Unit],
    handler: Socket[K] => Eff[E, Unit]
  )(using ErrorTest[E]): Eff[Nothing, Unit] =
    serveScaffold(maxConcurrent)((permits, supervisor) => acceptLoop(server, shutdown, permits, supervisor, onError, handler))

  // Run the accept-and-handle loop over every server in `servers` under ONE `Supervisor` and ONE `Semaphore`,
  // so `maxConcurrent` bounds the handlers running across all of them together - the global-limit path a pool
  // of per-worker listeners serves on. Each server's loop runs on its own poller, so an accepted socket stays
  // pinned to the listener that accepted it.
  private[emile] def serveAll[K <: SocketKind, E <: Throwable](
    servers: List[StreamServer[K]],
    maxConcurrent: Int,
    shutdown: IO[Unit],
    onError: (EmileError.IO | E) => IO[Unit],
    handler: Socket[K] => Eff[E, Unit]
  )(using ErrorTest[E]): Eff[Nothing, Unit] =
    serveScaffold(maxConcurrent)((permits, supervisor) =>
      Stream
        .emits(servers)
        .covary[IO]
        .parEvalMapUnordered(servers.length.max(1))(server => acceptLoop(server, shutdown, permits, supervisor, onError, handler))
        .compile
        .drain
    )

  // An awaiting supervisor gives serve its shutdown semantics: a normal exit (shutdown fired) joins the
  // in-flight handlers - the drain-not-cancel contract - while a cancellation cancels them. maxConcurrent
  // < 1 is a programmer error, hence a defect rather than a typed failure. `run` receives the shared
  // permits and supervisor so a single listener and a replicated pool share one global limit.
  private def serveScaffold(maxConcurrent: Int)(run: (Semaphore[IO], Supervisor[IO]) => IO[Unit]): Eff[Nothing, Unit] =

    IO.raiseWhen(maxConcurrent < 1)(new IllegalArgumentException("serve maxConcurrent must be at least 1")) *>
      Supervisor[IO](await = true).use(supervisor => Semaphore[IO](maxConcurrent.toLong).flatMap(permits => run(permits, supervisor)))

  private def acceptLoop[K <: SocketKind, E <: Throwable](
    server: StreamServer[K],
    shutdown: IO[Unit],
    permits: Semaphore[IO],
    supervisor: Supervisor[IO],
    onError: (EmileError.IO | E) => IO[Unit],
    handler: Socket[K] => Eff[E, Unit]
  )(using ErrorTest[E]): IO[Unit] =
    acceptAndFork(server, shutdown, permits, supervisor, onError, handler).flatMap(continue =>
      if continue then acceptLoop(server, shutdown, permits, supervisor, onError, handler) else IO.unit
    )

  // Wait for a connection first, THEN acquire a permit: the permit bounds concurrent handlers, not the
  // wait, so a pool of N listeners sharing one Semaphore never starves - every listener can take its own
  // connection even when maxConcurrent < N (permit-before-wait would let only maxConcurrent listeners ever
  // accept). The kernel accept queue still absorbs backpressure while a permit is awaited: the connection
  // is not uv_accept'd until the permit is held. The accept and the handler-fork are one uncancelable step,
  // so an accepted socket is always owned by a supervised fiber that releases it - a cancel can never
  // strand one. Both waits are cancelable and neither holds a socket or a permit.
  private def acceptAndFork[K <: SocketKind, E <: Throwable](
    server: StreamServer[K],
    shutdown: IO[Unit],
    permits: Semaphore[IO],
    supervisor: Supervisor[IO],
    onError: (EmileError.IO | E) => IO[Unit],
    handler: Socket[K] => Eff[E, Unit]
  )(using ErrorTest[E]): IO[Boolean] =
    IO.uncancelable { poll =>
      poll(IO.race(shutdown, server.connections.take)).flatMap:
        case Left(()) => IO.pure(false)
        case Right(Left(error)) => onError(error).as(true)
        case Right(Right(())) =>
          poll(IO.race(shutdown, permits.acquire)).flatMap:
            case Left(()) => IO.pure(false)
            case Right(()) =>
              Routing
                .onOwner(poller(server))(performAccept(server))
                .flatMap:
                  case Left(error) => permits.release *> onError(error).as(true)
                  case Right(socket) =>
                    supervisor
                      .supervise(serveConnection(server, socket, onError, handler).guarantee(Socket.release(socket) *> permits.release))
                      .as(true)
    }

  // Routes a finish/handler typed failure (E) or a handler defect (EmileError.IO) to onError, so one
  // connection never brings the server down. The socket is released by acceptAndFork's guarantee, not here.
  private def serveConnection[K <: SocketKind, E <: Throwable](
    server: StreamServer[K],
    socket: Socket[K],
    onError: (EmileError.IO | E) => IO[Unit],
    handler: Socket[K] => Eff[E, Unit]
  )(using ErrorTest[E]): IO[Unit] =
    val served: Eff[Nothing, Unit] =
      server.acceptor
        .finish(socket)
        .either
        .flatMap:
          case Left(error) => onError(error)
          case Right(()) =>
            handler(socket).either.absolve.attempt.flatMap:
              case Right(Right(())) => IO.unit
              case Right(Left(error)) => onError(error)
              case Left(defect) => onError(EmileError.IO.Unexpected(defect))
    served.absolve
  end serveConnection

  // FFI: client handle calloc with throw-on-OOM, uv_close cleanup of a half-built client.
  // scalafix:off DisableSyntax

  private def performAccept[K <: SocketKind](server: StreamServer[K]): Either[EmileError.IO, Socket[K]] =
    val result = performAcceptRaw(server)
    poller(server).metrics.acceptSettled(result.isRight)
    result

  // On the owner thread, so the LiveHandle guard makes an accept after the server released a typed
  // AlreadyClosed rather than a use-after-free.
  private def performAcceptRaw[K <: SocketKind](server: StreamServer[K]): Either[EmileError.IO, Socket[K]] =
    LiveHandle.tryUse(server.live, closedAccept[K]): serverHandle =>
      val acceptor = server.acceptor
      val client = stdlib.calloc(1.toCSize, LibUV.uv_handle_size(acceptor.handleType))
      if client == null then throw new OutOfMemoryError("emile: client handle allocation failed")
      val initRc = acceptor.initClient(poller(server).loop, client)
      if initRc != 0 then
        stdlib.free(client)
        Left(IOMapping.fromCode(ErrorCode(initRc)))
      else
        val acceptRc = LibUV.uv_accept(serverHandle, client)
        if acceptRc != 0 then
          LibUV.uv_close(client, freeHandleCb)
          Left(IOMapping.fromCode(ErrorCode(acceptRc)))
        else
          acceptor.captureAddresses(client) match
            case Left(error) =>
              LibUV.uv_close(client, freeHandleCb)
              Left(error)
            case Right((local, peer)) =>
              Right(Socket.construct[K](client, poller(server), local, peer))
      end if
  end performAcceptRaw

  private val freeHandleCb: LibUV.CloseCB = Routing.freeHandleCb

  // scalafix:on DisableSyntax

end StreamServer
