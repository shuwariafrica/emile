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

import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference
import scala.scalanative.libc.stdlib
import scala.scalanative.unsafe.Ptr
import scala.scalanative.unsigned.*

import cats.effect.IO

import emile.EmileSuite
import emile.LoopConfig

// The callback boundary: a libuv callback finds its operation only through a live token, a close
// callback frees exactly once, a throw stays inside the callback that raised it, and blocking
// inside a pass keeps the worker on its loop.
final class CallbackSpec extends EmileSuite:

  test("a callback finds its holder through its token, and a cleared, released or stale token finds nothing") {
    withPoller { poller =>
      val handle = async(poller)
      val live = new CallbackSpec.Mark(None)
      Poller.store(poller, handle, live)
      fire(poller, handle)
      assertEquals(live.fired.get(), 1, "a live token did not find its holder")

      Poller.clear(poller, handle)
      fire(poller, handle)
      assertEquals(live.fired.get(), 1, "a cleared slot still reached its holder")

      val released = new CallbackSpec.Mark(None)
      val token = poller.callbacks.store(released)
      LibUV.uv_handle_set_data(handle, token.toPtr)
      poller.callbacks.release(token): Unit
      fire(poller, handle)
      assertEquals(released.fired.get(), 0, "a released token reached its holder")

      // The slot still names the released token, whose registry entry now holds a new holder.
      val successor = new CallbackSpec.Mark(None)
      poller.callbacks.store(successor): Unit
      fire(poller, handle)
      assertEquals(successor.fired.get(), 0, "a stale token reached its slot's new holder")
    }
  }

  test("a close callback frees once and releases its holder whether its body returns, throws or finds nothing") {
    withPoller { poller =>
      val handle = async(poller)
      def close(holder: CallbackSpec.Mark, dead: Boolean): (Int, Boolean) =
        val token = poller.callbacks.store(holder)
        LibUV.uv_handle_set_data(handle, token.toPtr)
        if dead then poller.callbacks.release(token): Unit
        val frees = new AtomicInteger(0)
        Poller.enterFinal(handle)(frees.incrementAndGet(): Unit)(CallbackSpec.run)
        (frees.get(), poller.callbacks.release(token))
      assertEquals(close(new CallbackSpec.Mark(None), dead = false), (1, false), "a body that returned")
      val throwing = new CallbackSpec.Mark(Some(new IllegalStateException("close body")))
      assertEquals(close(throwing, dead = false), (1, false), "a body that threw")
      assert(throwing.failure.get().isDefined, "the throw did not fail the holder's operation")
      assertEquals(close(new CallbackSpec.Mark(None), dead = true), (1, false), "a token that names nothing")
      Poller.clear(poller, handle)
    }
  }

  test("a callback's throw fails its own operation and the pass runs the next callback") {
    withPoller { poller =>
      val throwing = new CallbackSpec.Mark(Some(new IllegalStateException("callback body")))
      val next = new CallbackSpec.Mark(None)
      val first = async(poller)
      val second = async(poller)
      Poller.store(poller, first, throwing)
      Poller.store(poller, second, next)
      LibUV.uv_async_send(first): Unit
      LibUV.uv_async_send(second): Unit
      assert(poller.dispatch(), "the pass did not complete")
      assert(throwing.failure.get().isDefined, "the throw did not fail the holder's operation")
      assertEquals(next.fired.get(), 1, "the pass stopped at the throw")
    }
  }

  test("a callback's fatal throw leaves dispatch once the pass has run every ready callback") {
    withPoller { poller =>
      val fatal = new LinkageError("callback body")
      val first = async(poller)
      val second = async(poller)
      val next = new CallbackSpec.Mark(None)
      Poller.store(poller, first, new CallbackSpec.Mark(Some(fatal)))
      Poller.store(poller, second, next)
      LibUV.uv_async_send(first): Unit
      LibUV.uv_async_send(second): Unit
      // munit's intercept passes a fatal throwable on, so the test catches it itself.
      val left =
        try
          poller.dispatch(): Unit
          None
        catch case t: LinkageError => Some(t)
      assert(left.exists(_ eq fatal), s"dispatch raised $left")
      assertEquals(next.fired.get(), 1, "the pass stopped at the fatal throw")
    }
  }

  // A worker that blocks hands its own loop to a clone and renames itself a blocker; inside a pass
  // that would move a loop mid-pass, so the blocking body runs in place on the same thread.
  test("blocking inside a callback on a compute worker runs in place") {
    IO {
      withPoller { poller =>
        val handle = async(poller)
        val names = new AtomicReference[(String, String)](("", ""))
        val holder = new CallbackSpec.Mark(
          None,
          () =>
            val before = Thread.currentThread.getName
            scala.concurrent.blocking(Thread.sleep(5))
            names.set((before, Thread.currentThread.getName))
        )
        Poller.store(poller, handle, holder)
        fire(poller, handle)
        names.get()
      }
    }.map { case (before, after) =>
      assert(before.nonEmpty, "the callback did not run")
      assertEquals(after, before, "the worker handed its loop on mid-pass")
    }
  }

  private def withPoller[A](body: LibUVPoller => A): A =
    val poller = new LibUVPoller(LoopConfig.default, _ => true)
    try body(poller)
    finally poller.close()

  // An async handle on `poller`'s loop whose callback runs its holder; the poller's close frees it.
  private def async(poller: LibUVPoller): Ptr[Byte] =
    val handle = stdlib.calloc(1.toCSize, LibUV.uv_handle_size(LibUV.UV_ASYNC))
    assertEquals(LibUV.uv_async_init(poller.loop, handle, CallbackSpec.runCb), 0)
    handle

  private def fire(poller: LibUVPoller, handle: Ptr[Byte]): Unit =
    LibUV.uv_async_send(handle): Unit
    assert(poller.dispatch(), "the pass did not complete")

end CallbackSpec

object CallbackSpec:

  // An operation's holder: counts its runs, then runs `body` and raises `raise` if given.
  final class Mark(raise: Option[Throwable], body: () => Unit) extends Callback:
    def this(raise: Option[Throwable]) = this(raise, () => ())
    val fired: AtomicInteger = new AtomicInteger(0)
    val failure: AtomicReference[Option[Throwable]] = new AtomicReference(None)
    def fault(t: Throwable): Unit = failure.set(Some(t))
    def run(): Unit =
      fired.incrementAndGet(): Unit
      body()
      raise.foreach(t => throw t) // scalafix:ok DisableSyntax.throw

  val run: Callback => Unit =
    case mark: Mark => mark.run()
    case _ => ()

  val runCb: LibUV.AsyncCB = (handle: Ptr[Byte]) => Poller.enter(handle)(())(run)

end CallbackSpec
