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

import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicInteger
import scala.annotation.internal.unshared
import scala.annotation.tailrec
import scala.collection.concurrent.TrieMap
import scala.concurrent.BlockContext
import scala.scalanative.libc.stdatomic
import scala.scalanative.libc.stdlib
import scala.scalanative.unsafe.*
import scala.scalanative.unsigned.*

import boilerplate.Callbacks
import boilerplate.nullable.*
import cats.effect.unsafe.PollResult

import emile.EmileError
import emile.ErrorCode
import emile.LoopConfig

// The per-worker libuv event loop: a `uv_loop_t` and the cross-thread wake and task-submission
// `uv_async_t`s. One instance backs each cats-effect worker; the libuv C callbacks live in
// `LibUVPoller`.
// libuv-loop FFI: poller-state vars, C-loop drain/pump while-loops, null handle/thread sentinels,
// init-failure throws, callback-recovery asInstanceOf - no allocation-free idiomatic alternative.
// scalafix:off DisableSyntax
final private[emile] class LibUVPoller(val config: LoopConfig, drives: LibUVPoller => Boolean):

  // The `uv_loop_t` - `calloc`'d at `uv_loop_size()`, `uv_loop_init`'d, then tuned by `config`. Every step is
  // checked and throws on failure, so a half-initialised poller is never handed back.
  val loop: Ptr[Byte] =
    val l = stdlib.calloc(1.toCSize, LibUV.uv_loop_size())
    if l == null then throw new OutOfMemoryError("emile: libuv loop allocation failed")
    checked(LibUV.uv_loop_init(l))
    checked(LoopConfig.configure(config, l))
    l

  private val wakeAsync: Ptr[Byte] = checkedAlloc(LibUV.UV_ASYNC)
  private val taskAsync: Ptr[Byte] = checkedAlloc(LibUV.UV_ASYNC)
  private[unsafe] val taskQueue: ConcurrentLinkedQueue[Runnable] = new ConcurrentLinkedQueue()

  // The holders this loop's callbacks find through the tokens in their data slots. Stored to, folded
  // and released only by the thread driving this loop, so nothing in it is synchronised.
  @unshared private[emile] val callbacks: Callbacks.Confined[Callback] = Callbacks.Confined[Callback]()

  // The requests in flight that libuv can cancel, keyed by address, so close() can cancel them rather
  // than wait on them. Read by close() from the thread that shuts the runtime down.
  private[emile] val outstandingReqs: TrieMap[Long, Ptr[Byte]] = new TrieMap[Long, Ptr[Byte]]()

  // A fatal throwable a callback raised, held until uv_run has returned, so it never unwinds through
  // libuv's frames. Loop-thread only.
  private var fatal: Throwable | Null = null

  // Stream writes libuv holds, from submission to their callback: a pass begun with one in flight
  // may write, and is a SIGPIPE span. Loop-thread only.
  private var writesInFlight: Int = 0

  // The running pass's SIGPIPE span (what SigPipe.release needs), or -1 outside a spanned pass.
  private var passHeld: Int = -1

  // This loop's I/O operation counters, surfaced to cats-effect as its `PollerMetrics`. The emile operation
  // sites update it on this loop thread; the metrics sampler reads it.
  private[emile] val metrics: LibUVPollerMetrics = new LibUVPollerMetrics

  @volatile private[unsafe] var closed: Boolean = false

  // Threads inside a cross-thread send. A sender raises the count before it reads `closed`, and
  // close() sets `closed` before it reads the count, so a send close() did not wait for never
  // starts: no wake reaches a handle close() has freed, and no runnable is queued behind its drain.
  private val sending: AtomicInteger = new AtomicInteger(0)

  // What close() runs before it closes the loop's handles: the stop of a sender that lives outside
  // the runtime - a host thread posting to a CInbox - which would otherwise wake a handle close() has
  // freed, or the free of C memory kept for a handle's life. Keyed by that handle's address; added and
  // removed on the loop thread.
  private val quiescers: TrieMap[Long, Runnable] = new TrieMap[Long, Runnable]()

  def quiesceAtClose(handle: Ptr[Byte], stop: Runnable): Unit = quiescers.put(handle.toLong, stop): Unit

  def quiesced(handle: Ptr[Byte]): Unit = quiescers.remove(handle.toLong): Unit

  // This poller's token, in the loop's data slot, through which every callback finds the poller.
  private val self: Callbacks.Token = LibUVPoller.registry.store(this)
  LibUV.uv_loop_set_data(loop, self.toPtr)

  checked(LibUV.uv_async_init(loop, wakeAsync, LibUVPoller.wakeCb))
  checked(LibUV.uv_async_init(loop, taskAsync, LibUVPoller.taskDrainCb))

  // Holds a fatal throwable a callback raised for `dispatch` to rethrow; the first one wins.
  private[emile] def raised(t: Throwable): Unit = if fatal.option.isEmpty then fatal = t

  // A stream write libuv took, and one whose callback ran.
  private[emile] def writeTaken(): Unit = writesInFlight += 1
  private[emile] def writeDone(): Unit = writesInFlight -= 1

  // Around the program's code inside a pass: the pass's span ends, taking back what libuv raised in
  // it, so the code runs with the thread's own mask, and begins again after.
  private[emile] def suspendSpan(): Unit =
    if passHeld >= 0 then SigPipe.release(passHeld)

  private[emile] def resumeSpan(): Unit =
    if passHeld >= 0 then passHeld = SigPipe.hold()

  private def checked(rc: Int): Unit =
    if rc != 0 then throw EmileError.Runtime.System(ErrorCode(rc))

  private def checkedAlloc(handleType: Int): Ptr[Byte] =
    val p = stdlib.calloc(1.toCSize, LibUV.uv_handle_size(handleType))
    if p == null then throw new OutOfMemoryError("emile: libuv handle allocation failed")
    else p

  // Whether the calling thread drives this loop now. The runtime hands a poller from a worker that
  // enters a blocking region to its replacement, and only the runtime sees that hand-off, so the
  // answer is its own - except once the loop is closed, which the thread that shut the pool down
  // still owns by that account. False is always safe: the caller submits to the loop instead.
  def isOwnerThread: Boolean = !closed && drives(this)

  // Enqueue a runnable for the loop thread and wake the loop; `false` if the poller has closed.
  def submit(r: Runnable): Boolean =
    sending.incrementAndGet(): Unit
    try
      val open = !closed
      if open then
        taskQueue.offer(r): Unit
        // uv_async_send opens with an unordered read of the handle's pending flag (libuv
        // async.c). Behind a lock-free enqueue that is a store followed by a load nothing orders,
        // so a weakly ordered CPU may read the flag as still set after the loop has cleared it and
        // before the loop can see the runnable: no wake is sent, and the runnable waits for the
        // next one. The fence orders the two. Retire it when libuv orders that read.
        stdatomic.atomic_thread_fence(stdatomic.memory_order.memory_order_seq_cst)
        LibUV.uv_async_send(taskAsync): Unit
      open
    finally sending.decrementAndGet(): Unit

  // Remove a still-queued runnable - the cross-thread cancellation path.
  def remove(r: Runnable): Boolean = taskQueue.remove(r)

  // Whether the loop has callbacks for `dispatch` to run, waiting at most `nanos` for it to (`0`
  // not at all, `-1` without limit). No callback runs here: the pool counts the worker as parked
  // for the whole call, and it never looks for a parked worker's fibres on that worker's own queue.
  def poll(nanos: Long): PollResult =
    if !closed && (nanos == 0L || await(nanos)) then PollResult.Complete
    else PollResult.Interrupted

  // One pass of the loop, never waiting: every callback libuv has ready runs here, on a worker the
  // pool counts as awake. libuv does not say whether a pass ran a callback, so every pass is
  // reported as one that may have scheduled a fibre. Blocking inside a callback runs in place: the
  // worker is otherwise its own BlockContext, and would hand this loop to a clone mid-pass. A pass
  // begun with a stream write in flight may write to a peer that has gone, so it is a SIGPIPE span.
  // A callback's fatal throwable is rethrown here, outside libuv's frames.
  def dispatch(): Boolean =
    if closed then false
    else
      passHeld = if writesInFlight > 0 then SigPipe.hold() else -1
      try BlockContext.withBlockContext(BlockContext.defaultBlockContext)(LibUV.uv_run(loop, LibUV.UV_RUN_NOWAIT): Unit)
      finally
        if passHeld >= 0 then SigPipe.release(passHeld)
        passHeld = -1
      val f = fatal
      fatal = null
      f.fold(true)(t => throw t)

  // Waits for the loop to have work, at most `nanos` (`-1` without limit), and answers whether it
  // has. libuv says when waiting is sound: uv_backend_timeout answers 0 while the loop holds work
  // its descriptor would not show - a pending or closing callback, a due timer, a registration
  // its backend has not been told of - and otherwise the milliseconds to its next timer, measured
  // from a clock that is stale by however long the worker ran fibres unless it is updated first.
  // A wait that ends with nothing to run is asked again until the limit has passed: a signal can
  // cut one short, and libuv's millisecond clock can trail the clock the wait ran on, so the
  // timer that bounded a wait is not always due by libuv's account when the wait returns.
  private def await(nanos: Long): Boolean =
    if nanos < 0L then awaitFrom(0L, -1L, -1L) else awaitFrom(System.nanoTime(), nanos, nanos)

  // `limit` nanoseconds from `started` (negative: no limit), of which `left` remain.
  @tailrec private def awaitFrom(started: Long, limit: Long, left: Long): Boolean =
    LibUV.uv_update_time(loop)
    val next = LibUV.uv_backend_timeout(loop)
    if next == 0 || LoopWait.ready(loop, config, earlier(left, next)) then true
    else if limit < 0L then awaitFrom(started, limit, left)
    else
      val rest = limit - (System.nanoTime() - started)
      if rest > 0L then awaitFrom(started, limit, rest) else false

  private def earlier(nanos: Long, nextMillis: Int): Long =
    if nextMillis < 0 then nanos
    else
      val timer = nextMillis.toLong * 1_000_000L
      if nanos < 0L then timer else math.min(nanos, timer)

  // Whether the loop still has active handles or requests and should be polled again.
  def needsPoll: Boolean = !closed && LibUV.uv_loop_alive(loop) != 0

  // Ends a wait in `poll` from another thread. The wake is an event like any other, which the
  // pass that follows consumes; one sent before the wait began ends it at once.
  def interrupt(): Unit =
    sending.incrementAndGet(): Unit
    try if !closed then LibUV.uv_async_send(wakeAsync): Unit
    finally sending.decrementAndGet(): Unit

  // Close the poller at runtime shutdown: drop queued tasks, `uv_close` every handle still on the loop, pump
  // the loop until the close callbacks fire, then close and free the loop.
  def close(): Unit =
    closed = true
    // A sender holds the count across one enqueue and one send, so this wait is short.
    while sending.get() != 0 do Thread.onSpinWait()
    quiescers.values.foreach(stop => stop.run())
    // Drop queued tasks unrun: close() runs only at shutdown, which cancels no fibre but leaves
    // none a runtime to resume on, so a remaining task's awaiting fibre is abandoned either way.
    while taskQueue.poll() != null do ()
    // Cancel outstanding threadpool requests directly: close() drives the loop itself and cannot route
    // through onOwner, and a cancelled request's callback fires promptly so the blocking drain below
    // terminates. uv_cancel on a non-cancelable (stream) request is a harmless no-op; those are aborted
    // by the uv_walk handle close instead.
    outstandingReqs.values.foreach(req => LibUV.uv_cancel(req): Unit)
    LibUV.uv_walk(loop, LibUVPoller.closeWalkCb, loop)
    // Each iteration waits for work before its pass, so the drain does not spin. Shutdown latency
    // is bounded by the slowest in-flight request that cannot be cancelled.
    while LibUV.uv_loop_alive(loop) != 0 do
      await(-1L): Unit
      LibUV.uv_run(loop, LibUV.UV_RUN_NOWAIT): Unit
    LibUV.uv_loop_close(loop): Unit
    stdlib.free(loop)
    LibUVPoller.registry.release(self): Unit
  end close

end LibUVPoller

// The libuv C callbacks for `LibUVPoller`. Each is an object-scope `val` capturing no instance, as a
// `CFuncPtr` must; the owning poller is found through its loop's token.
private[emile] object LibUVPoller:

  // Every live poller, by the token in its loop's data slot. Look-ups are lock-free from any thread.
  private[emile] val registry: Callbacks.Shared[LibUVPoller] = Callbacks.Shared[LibUVPoller]()

  // Drains the cross-thread task queue. A thunk can carry the program's code, so each runs with the
  // pass's SIGPIPE span suspended; one that submits a write holds its own. The submitted runnables
  // capture every throwable and complete their own IO.async callback; a fatal one that still
  // escapes is held for `dispatch`, so nothing crosses the C ABI.
  private val taskDrainCb: LibUV.AsyncCB = (handle: Ptr[Byte]) =>
    Poller.of(LibUV.uv_handle_get_loop(handle))(()) { poller =>
      var r = poller.taskQueue.poll()
      while r != null do
        poller.suspendSpan()
        try r.run()
        catch case t: Throwable => poller.raised(t)
        finally poller.resumeSpan()
        r = poller.taskQueue.poll()
    }

  // Empty by design: the send makes the loop's descriptor readable, which is all a wake is for.
  private val wakeCb: LibUV.AsyncCB = (_: Ptr[Byte]) => ()

  // uv_walk callback for close: closes every handle that is not already closing.
  private val closeWalkCb: LibUV.WalkCB = (handle: Ptr[Byte], _: Ptr[Byte]) =>
    if LibUV.uv_is_closing(handle) == 0 then LibUV.uv_close(handle, LibUVPoller.freeHandleCb)

  // uv_close callback: frees a handle's C memory once libuv has finished with it.
  private val freeHandleCb: LibUV.CloseCB = Routing.freeHandleCb

end LibUVPoller
// scalafix:on DisableSyntax
