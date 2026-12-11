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

import scala.scalanative.unsafe.*
import scala.util.control.NonFatal

import boilerplate.Callbacks
import cats.effect.IO

// One operation's state, which a libuv callback finds through the token in its handle's or
// request's data slot. `fault` fails that operation with its domain's typed Unexpected when the
// callback's body throws, so nothing raised in a callback unwinds through libuv.
abstract private[emile] class Callback:
  def fault(t: Throwable): Unit

// A request whose callback carries libuv's status: a connect, shutdown, datagram send or threadpool
// work. `keepAlive` holds what the request borrows reachable while it is in flight.
final private[emile] class StatusCompletion(
  val complete: Int => Unit,
  fail: Throwable => Unit,
  @scala.annotation.unused keepAlive: Any
) extends Callback:
  def this(complete: Int => Unit, fail: Throwable => Unit) = this(complete, fail, RequestCompletion.nothing)
  def fault(t: Throwable): Unit = fail(t)

// A request whose result libuv leaves in the request itself: a filesystem operation, read by
// `complete` before the request is cleaned up and freed. `keepAlive` holds what the request borrows
// - the bytes a write reads, the buffer a read fills - reachable while it is in flight.
final private[emile] class RequestCompletion(
  val complete: Ptr[Byte] => Unit,
  fail: Throwable => Unit,
  @scala.annotation.unused keepAlive: Any
) extends Callback:
  def this(complete: Ptr[Byte] => Unit, fail: Throwable => Unit) = this(complete, fail, RequestCompletion.nothing)
  def fault(t: Throwable): Unit = fail(t)

private[emile] object RequestCompletion:
  // What a request that borrows nothing keeps alive.
  val nothing: Any = ()

// The only readers of a data slot. A callback finds its poller from its loop's data slot, then its
// holder from its own; a token that names nothing - cleared, released, stale, another loop's, or a
// holder of another kind - gives the callback's `stale` value, which is returned to C. No Scala
// object's address is ever stored in C.
private[emile] object Poller:

  // Registers `holder` with `poller` and puts its token in `handle`'s data slot.
  def store(poller: LibUVPoller, handle: Ptr[Byte], holder: Callback): Unit =
    LibUV.uv_handle_set_data(handle, poller.callbacks.store(holder).toPtr)

  // Releases the holder in `handle`'s data slot and empties the slot; a callback that runs later
  // finds nothing.
  def clear(poller: LibUVPoller, handle: Ptr[Byte]): Unit =
    poller.callbacks.release(Callbacks.Token.of(LibUV.uv_handle_get_data(handle))): Unit
    LibUV.uv_handle_set_data(handle, null) // scalafix:ok DisableSyntax.null

  // Registers `holder` with `poller` for a write, connect, shutdown or datagram send, which its
  // handle's close completes.
  def storeReq(poller: LibUVPoller, req: Ptr[Byte], holder: Callback): Unit =
    LibUV.uv_req_set_data(req, poller.callbacks.store(holder).toPtr)

  // Registers `holder` with `poller` for threadpool work - filesystem, name resolution, random - and
  // records the request for the poller's close to cancel. The token is what `cancelWork` checks.
  def storeWork(poller: LibUVPoller, req: Ptr[Byte], holder: Callback): Callbacks.Token =
    val token = poller.callbacks.store(holder)
    LibUV.uv_req_set_data(req, token.toPtr)
    poller.outstandingReqs.put(req.toLong, req): Unit
    token

  // A threadpool request's cancel, on the owner: `uv_cancel` only while `token` still names `holder`.
  // The final callback releases the token before the request is freed, and a token carries its slot's
  // generation, so a cancel that reaches the loop after the completion touches neither the freed
  // request nor the next one the allocator placed at its address.
  def cancelWork(poller: LibUVPoller, req: Ptr[Byte], token: Callbacks.Token, holder: Callback): Unit =
    if poller.callbacks.fold(token)(false)(_ eq holder) then LibUV.uv_cancel(req): Unit

  // The finaliser of a threadpool request whose effect ends at once on cancel.
  def cancelling(poller: LibUVPoller, req: Ptr[Byte], token: Callbacks.Token, holder: Callback): Option[IO[Unit]] =
    Some(Routing.onOwner(poller)(cancelWork(poller, req, token, holder)))

  // The finaliser of a threadpool request over memory the caller lent: it cancels as `cancelling`
  // does, then ends once `finish` has run, since a request a worker has begun runs to its end.
  def cancellingAfter(
    poller: LibUVPoller,
    req: Ptr[Byte],
    token: Callbacks.Token,
    holder: Callback,
    finish: Finish
  ): Option[IO[Unit]] =
    Some(IO.async[Unit] { k =>
      Routing.onOwner(poller):
        cancelWork(poller, req, token, holder)
        finish.after(() => k(Right(())))
        None
    })

  // Undoes `storeReq` for a request libuv refused to start, whose callback will never run.
  def unstoreReq(poller: LibUVPoller, req: Ptr[Byte]): Unit =
    poller.callbacks.release(Callbacks.Token.of(LibUV.uv_req_get_data(req))): Unit
    poller.outstandingReqs.remove(req.toLong): Unit

  // The poller driving `loop`, through the token in the loop's data slot.
  inline def of[R](loop: Ptr[Byte])(inline absent: R)(inline present: LibUVPoller => R): R =
    LibUVPoller.registry.fold(Callbacks.Token.of(LibUV.uv_loop_get_data(loop)))(absent)(present)

  // Runs `body` on `holder`: a non-fatal throw fails the holder's own operation, and a fatal one is
  // held on the poller for `dispatch` to rethrow once uv_run has returned.
  inline def guarded[R](poller: LibUVPoller, holder: Callback)(inline stale: R)(inline body: Callback => R): R =
    try body(holder)
    catch
      case NonFatal(t) =>
        try holder.fault(t)
        catch case u: Throwable => poller.raised(u)
        stale
      case t: Throwable =>
        poller.raised(t)
        stale

  // The shape of every handle callback that runs emile's own code.
  inline def enter[R](handle: Ptr[Byte])(inline stale: R)(inline body: Callback => R): R =
    of(LibUV.uv_handle_get_loop(handle))(stale) { p =>
      p.callbacks.fold(Callbacks.Token.of(LibUV.uv_handle_get_data(handle)))(stale)(h => guarded(p, h)(stale)(body))
    }

  // As `enter`, for a handle callback whose body runs the program's code (a consume's function, an
  // inbox's drain): a SIGPIPE span the pass holds is suspended around it, so the program's own
  // writes keep the process's SIGPIPE semantics.
  inline def enterUser[R](handle: Ptr[Byte])(inline stale: R)(inline body: Callback => R): R =
    of(LibUV.uv_handle_get_loop(handle))(stale) { p =>
      p.callbacks.fold(Callbacks.Token.of(LibUV.uv_handle_get_data(handle)))(stale) { h =>
        p.suspendSpan()
        try guarded(p, h)(stale)(body)
        finally p.resumeSpan()
      }
    }

  // The shape of a handle's close callback: the body runs as in `enter`, the holder is released, and
  // `free` runs after it exactly once on every path - the body returned, threw, or the token named
  // nothing - so a body never frees C memory and nothing is freed twice.
  inline def enterFinal(handle: Ptr[Byte])(inline free: Unit)(inline body: Callback => Unit): Unit =
    val token = Callbacks.Token.of(LibUV.uv_handle_get_data(handle))
    of(LibUV.uv_handle_get_loop(handle))(()) { p =>
      p.callbacks.fold(token)(())(h => guarded(p, h)(())(body))
      p.callbacks.release(token): Unit
    }
    free

  // The shape of a request's completion: as `enterFinal`, for a request, whose loop is read from its
  // own public members.
  inline def enterFinalReq(req: Ptr[Byte])(inline free: Unit)(inline body: Callback => Unit): Unit =
    val token = Callbacks.Token.of(LibUV.uv_req_get_data(req))
    val loop = RequestNative.emile_req_loop(req)
    if loop != null then // scalafix:ok DisableSyntax.null
      of(loop)(()) { p =>
        p.outstandingReqs.remove(req.toLong): Unit
        p.callbacks.fold(token)(())(h => guarded(p, h)(())(body))
        p.callbacks.release(token): Unit
      }
    free

end Poller

// emile_request.c. Reached from `enterFinalReq`'s expansions, so visible wherever they land.
@extern private[emile] object RequestNative:
  def emile_req_loop(req: Ptr[Byte]): Ptr[Byte] = extern
