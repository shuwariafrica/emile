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

import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import scala.collection.concurrent.TrieMap
import scala.concurrent.ExecutionContext

import boilerplate.nullable.*
import cats.effect.IO
import cats.effect.unsafe.PollResult
import cats.effect.unsafe.PollingContext
import cats.effect.unsafe.PollingSystem
import cats.effect.unsafe.metrics.PollerMetrics

import emile.unsafe.LibUVFloor
import emile.unsafe.LibUVPoller
import emile.unsafe.SigPipe
import emile.unsafe.SignalSupervisor

/** The `cats.effect` [[cats.effect.unsafe.PollingSystem PollingSystem]] that plugs a libuv loop
  * into each work-stealing worker. Build it through [[LibUVPollingSystem$ LibUVPollingSystem]] and
  * install it with [[EmileIOApp]] or [[Emile.runtime]].
  */
final class LibUVPollingSystem private (config: LoopConfig, offloadParallelism: Int) extends PollingSystem:

  type Api = LibUVPollingSystem.Access
  type Poller = LibUVPoller

  // One signal supervisor per runtime, reached by workers through the Access handle
  // (LibUVPollingSystem.currentSupervisor), so a second runtime is never blocked by a first's dead one.
  private val signals: SignalSupervisor = new SignalSupervisor

  // The offload lane: a bounded fixed pool onto which the `offload` combinator shifts CPU-heavy work,
  // off the loop workers so they keep servicing I/O. Daemon threads, so the pool never holds the process
  // open. One lane per runtime, reached through the Access handle (LibUVPollingSystem.currentOffload).
  private val offloadThreads: ExecutorService =
    val counter = new AtomicInteger(0)
    Executors.newFixedThreadPool(
      offloadParallelism,
      (r: Runnable) =>
        val thread = new Thread(r, s"emile-offload-${counter.getAndIncrement()}")
        thread.setDaemon(true)
        thread
    )

  private val offloadLane: ExecutionContext = ExecutionContext.fromExecutor(offloadThreads)

  // The live per-worker pollers this system created, appended in makePoller and removed in closePoller.
  // Both run on the runtime's construction / shutdown paths - the WSTP builds its poller array before any
  // fibre runs - so the set is stable by the time a fibre reads it through Access.allPollers to place one
  // listener on every worker loop. Only the presence of each poller matters, so the Unit values are inert.
  private val pollers: TrieMap[LibUVPoller, Unit] = new TrieMap[LibUVPoller, Unit]()

  // The pool's own account of which thread drives which poller. The pool builds its pollers before
  // it hands itself over here, and no fibre runs before that, so until then no thread is told it
  // drives a loop.
  @volatile private var context: PollingContext[LibUVPoller] | Null = null // scalafix:ok DisableSyntax

  private val drives: LibUVPoller => Boolean = p => context.fold(false)(_.ownPoller(p))

  def makeApi(ctx: PollingContext[LibUVPoller]): LibUVPollingSystem.Access =
    context = ctx
    new LibUVPollingSystem.Access(ctx, signals, offloadLane, pollers)

  // Whether this system has made a poller yet; the first does the process-wide preparation.
  private val started: AtomicBoolean = new AtomicBoolean(false)

  def makePoller(): LibUVPoller =
    // libuv's worker threads write files and run nothing else, so they hold SIGPIPE off for life.
    // Where libuv cannot be asked to start them the pool starts lazily as before, and a filesystem
    // write to a broken pipe raises SIGPIPE on it: the outcome without this step.
    if started.compareAndSet(false, true) then
      LibUVFloor.require()
      SigPipe.prepareThreadpool(): Unit
    val p = new LibUVPoller(config, drives)
    signals.electSupervisor(p)
    pollers.put(p, ()): Unit
    p

  def closePoller(p: LibUVPoller): Unit =
    pollers.remove(p): Unit
    p.close()

  // The wait and the pass are the two halves of the pool's contract: `poll` runs no callback, and
  // the pool calls `processReadyEvents` after every poll that reports events, once it has counted
  // the worker as awake.
  def poll(p: LibUVPoller, nanos: Long): PollResult = p.poll(nanos)

  def processReadyEvents(p: LibUVPoller): Boolean = p.dispatch()

  def needsPoll(p: LibUVPoller): Boolean = p.needsPoll

  def interrupt(t: Thread, p: LibUVPoller): Unit = p.interrupt()

  // The work-stealing pool invokes this at runtime shutdown; an orderly shutdown lets any in-flight
  // offloaded compute finish while refusing new work.
  def close(): Unit = offloadThreads.shutdown()

  def metrics(p: LibUVPoller): PollerMetrics = p.metrics

end LibUVPollingSystem

/** Factory for [[LibUVPollingSystem]], and the worker-facing [[LibUVPollingSystem.Access Access]]
  * handle onto a [[emile.unsafe.LibUVPoller LibUVPoller]].
  */
object LibUVPollingSystem:

  /** A libuv polling system with the default [[LoopConfig]] and offload-lane parallelism. */
  def apply(): LibUVPollingSystem = apply(LoopConfig.default)

  /** A libuv polling system tuned by `config`, with the default offload-lane parallelism. */
  def apply(config: LoopConfig): LibUVPollingSystem = apply(config, defaultOffloadParallelism)

  /** A libuv polling system tuned by `config`, with an offload lane of `offloadParallelism`
    * threads.
    */
  def apply(config: LoopConfig, offloadParallelism: Int): LibUVPollingSystem =
    new LibUVPollingSystem(config, offloadParallelism)

  /** The default offload-lane parallelism - one thread per available processor. */
  def defaultOffloadParallelism: Int = java.lang.Runtime.getRuntime.availableProcessors()

  /** The worker-facing handle onto a [[emile.unsafe.LibUVPoller LibUVPoller]] - obtains the calling
    * worker's poller, its runtime's signal supervisor and offload lane, and tests poller ownership.
    */
  final class Access private[emile] (
    ctx: PollingContext[LibUVPoller],
    private[emile] val signals: SignalSupervisor,
    private[emile] val offload: ExecutionContext,
    private val pollers: TrieMap[LibUVPoller, Unit]
  ):

    private[emile] def withCurrentPoller[A](f: LibUVPoller => IO[A]): IO[A] =
      IO.async_[LibUVPoller](cb => ctx.accessPoller(p => cb(Right(p)))).flatMap(f)

    private[emile] def allPollers: List[LibUVPoller] = pollers.keysIterator.toList

  // The four readings below are how the rest of emile reaches the runtime it is running on. Each raises
  // MissingLibUVPollingSystem as a defect where the runtime carries no libuv polling system: that is a
  // wiring mistake at the application's entry point, not an operational failure a call site can recover
  // from, which is why it is not on any typed channel.

  // The calling work-stealing worker's own poller - the loop a libuv-backed operation belongs to.
  private[emile] def currentPoller: IO[LibUVPoller] =
    IO.pollers.flatMap: pollers =>
      pollers.collectFirst { case access: Access => access } match
        case Some(access) => access.withCurrentPoller(IO.pure)
        case None => IO.raiseError(EmileError.Runtime.MissingLibUVPollingSystem)

  // Every live per-worker poller, which `TCP.bindPerWorker` walks to place one listener on each loop.
  private[emile] def allPollers: IO[List[LibUVPoller]] =
    IO.pollers.flatMap: pollers =>
      pollers.collectFirst { case access: Access => access } match
        case Some(access) => IO.pure(access.allPollers)
        case None => IO.raiseError(EmileError.Runtime.MissingLibUVPollingSystem)

  // The runtime's own signal supervisor, which `Signal.watch` subscribes through.
  private[emile] def currentSupervisor: IO[SignalSupervisor] =
    IO.pollers.flatMap: pollers =>
      pollers.collectFirst { case access: Access => access } match
        case Some(access) => IO.pure(access.signals)
        case None => IO.raiseError(EmileError.Runtime.MissingLibUVPollingSystem)

  // The runtime's offload lane - the bounded compute pool `offload` shifts CPU-heavy work onto.
  private[emile] def currentOffload: IO[ExecutionContext] =
    IO.pollers.flatMap: pollers =>
      pollers.collectFirst { case access: Access => access } match
        case Some(access) => IO.pure(access.offload)
        case None => IO.raiseError(EmileError.Runtime.MissingLibUVPollingSystem)

end LibUVPollingSystem
