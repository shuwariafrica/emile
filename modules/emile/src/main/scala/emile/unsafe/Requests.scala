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

import java.util.concurrent.atomic.AtomicLong

import boilerplate.nullable.*

// Whether a threadpool request's final callback has run, and what waits for it. libuv cannot stop a
// request a worker has begun, so a request over memory the caller lent ends its cancelled effect from
// here: the caller takes its bytes back only once no worker reads or writes them. Owner-confined.
final private[emile] class Finish:
  private var done: Boolean = false // scalafix:ok DisableSyntax.var
  private var waiting: (() => Unit) | Null = null // scalafix:ok DisableSyntax.var, DisableSyntax.null

  // Called from the final callback, on every path.
  def run(): Unit =
    done = true
    val waiter = waiting
    waiting = null // scalafix:ok DisableSyntax.null
    waiter.fold(())(w => w())

  // Runs `k` once the final callback has run: now if it has.
  def after(k: () => Unit): Unit = if done then k() else waiting = k

// The requests in flight on something emile owns, and whether it is released, as one word: an open
// file's `sendFile` counts from the socket's loop while every other request counts from the file's,
// so the word is shared between loop threads. A request counts only while the word is not released,
// and whichever step brings a released word to no request in flight answers true, once: its caller
// closes what the requests used.
final private[emile] class InFlight:
  private val word = new AtomicLong(0L)

  // Counts a request about to start; false once released, when no request may start.
  @scala.annotation.tailrec
  def enter(): Boolean =
    val w = word.get()
    if (w & InFlight.Released) != 0L then false
    else if word.compareAndSet(w, w + 1L) then true
    else enter()

  // Ends a request's count, from its final callback.
  def exit(): Boolean = word.decrementAndGet() == InFlight.Released

  // Marks the word released; true where no request is in flight, so the close runs now.
  def release(): Boolean = word.getAndUpdate(w => w | InFlight.Released) == 0L
end InFlight

private[emile] object InFlight:
  // Above any count of requests a process can hold in flight.
  private inline val Released = 1L << 62

// A request's result that holds something - a descriptor, a created file or directory, a directory
// handle - handed to its fibre once, or released by whichever of the completion and the cancel finds
// the fibre gone. cats-effect runs an `async`'s finaliser only when the fibre will never read the
// callback's value, so a result delivered before the finaliser's step is one no fibre holds. Read and
// written only on the owner.
final private[emile] class HandOver[A](deliver: Either[Throwable, A] => Unit, discard: A => Unit):
  // Set by the finaliser's step: from then on a result is no fibre's.
  private var abandoned: Boolean = false // scalafix:ok DisableSyntax.var
  // The result the completion handed to the fibre, which a later finaliser's step releases.
  private var delivered: Option[A] = None // scalafix:ok DisableSyntax.var

  // The completion's step.
  def completed(result: Either[Throwable, A]): Unit =
    if abandoned then result.foreach(discard)
    else
      result.foreach(a => delivered = Some(a))
      deliver(result)

  // The finaliser's step; `cancel` stops the request where it is still in flight.
  def cancelled(cancel: => Unit): Unit =
    if !abandoned then
      abandoned = true
      delivered.fold(cancel)(discard)
end HandOver
