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

import boilerplate.ErrorTest
import boilerplate.effect.Eff
import boilerplate.effect.UEff
import cats.effect.ExitCode
import cats.effect.IO
import cats.effect.IOApp
import cats.effect.Resource
import cats.effect.unsafe.IORuntime
import cats.effect.unsafe.IORuntimeBuilder
import cats.effect.unsafe.PollingSystem

/** A `cats.effect` application whose runtime is driven by the libuv polling system. Extend this and
  * implement [[runEff]]; override [[loopConfig]] to tune the per-worker loops. For an application
  * that ignores its process arguments, extend [[EmileIOApp.Simple]] instead.
  *
  * The body's channel is `Throwable`, so an effect of any narrower channel flows in by covariance,
  * and an override may name its own - `def runEff(args: List[String]): Eff[EmileError, ExitCode]`
  * is a valid override. A typed error that reaches this boundary is reported by the cats-effect
  * runtime and the process exits 1; an application that maps failures to exit codes of its own
  * handles them inside the body instead:
  *
  * ```scala
  * def runEff(args: List[String]): Eff[EmileError, ExitCode] =
  *   serve(args).either.map(_.fold(_ => ExitCode(2), _ => ExitCode.Success))
  * ```
  */
trait EmileIOApp extends IOApp:

  /** The libuv loop tuning applied to every worker. Override to change it. */
  def loopConfig: LoopConfig = LoopConfig.default

  /** The size of the offload lane - the bounded compute pool the `offload` combinator shifts
    * CPU-heavy work onto. Defaults to one thread per available processor; override to change it.
    */
  def offloadParallelism: Int = LibUVPollingSystem.defaultOffloadParallelism

  /** The application body, in the typed-error effect. */
  def runEff(args: List[String]): Eff[Throwable, ExitCode]

  final override def run(args: List[String]): IO[ExitCode] = runEff(args).absolve

  final override protected def pollingSystem: PollingSystem = LibUVPollingSystem(loopConfig, offloadParallelism)
end EmileIOApp

/** Companion of [[EmileIOApp]]; holds the argument-free [[EmileIOApp.Simple Simple]] variant. */
object EmileIOApp:

  /** An [[EmileIOApp]] for an application that ignores its process arguments and always completes
    * with [[cats.effect.ExitCode.Success ExitCode.Success]].
    */
  trait Simple extends IOApp.Simple:

    /** The libuv loop tuning applied to every worker. Override to change it. */
    def loopConfig: LoopConfig = LoopConfig.default

    /** The size of the offload lane - the bounded compute pool the `offload` combinator shifts
      * CPU-heavy work onto. Defaults to one thread per available processor; override to change it.
      */
    def offloadParallelism: Int = LibUVPollingSystem.defaultOffloadParallelism

    /** The application body, in the typed-error effect. */
    def runEff: Eff[Throwable, Unit]

    final override def run: IO[Unit] = runEff.absolve

    final override protected def pollingSystem: PollingSystem = LibUVPollingSystem(loopConfig, offloadParallelism)
  end Simple

end EmileIOApp

/** Builds and runs a `cats.effect` [[cats.effect.unsafe.IORuntime IORuntime]] on the libuv polling
  * system, for code that does not extend [[EmileIOApp]].
  */
object Emile:

  /** A `Resource` yielding an `IORuntime` on the libuv polling system with the default
    * [[LoopConfig]]; the runtime is shut down when the resource is released. Intended for code
    * driving emile from a foreign entry point that owns the process lifecycle.
    */
  def runtime: Resource[IO, IORuntime] = runtime(LoopConfig.default)

  /** A `Resource` yielding an `IORuntime` on the libuv polling system tuned by `config`; the
    * runtime is shut down when the resource is released.
    */
  def runtime(config: LoopConfig): Resource[IO, IORuntime] =
    Resource.make(IO.delay(unsafeRuntime(config)))(rt => IO.delay(rt.shutdown()))

  /** A `Resource` yielding an `IORuntime` on the libuv polling system tuned by `config`, with an
    * offload lane of `offloadParallelism` threads; the runtime is shut down when the resource is
    * released.
    */
  def runtime(config: LoopConfig, offloadParallelism: Int): Resource[IO, IORuntime] =
    Resource.make(IO.delay(unsafeRuntime(config, offloadParallelism)))(rt => IO.delay(rt.shutdown()))

  /** Build a libuv `IORuntime` with the default [[LoopConfig]] whose shutdown the caller owns - the
    * foreign-entry seam the [[runtime]] resources wrap, for an embedder with no ambient runtime to
    * run a `Resource` in.
    *
    * Create it on the thread that initialised the Scala Native runtime, and shut it down with
    * `IORuntime.shutdown()` from any thread the runtime created or registered; breaking either is a
    * native fault rather than an exception. Scala Native 0.5.13 lets a thread it did not create run
    * Scala through an exported method or a function-pointer callback, but emile's runtime and
    * cats-effect are not shown to work from such a thread, so a host thread crosses into emile
    * through [[CInbox]]'s C post, which runs no Scala.
    */
  def unsafeRuntime(): IORuntime = unsafeRuntime(LoopConfig.default)

  /** As the no-argument [[unsafeRuntime]], with the loop tuned by `config`. The same rules bound
    * its use.
    */
  def unsafeRuntime(config: LoopConfig): IORuntime =
    unsafeRuntime(config, LibUVPollingSystem.defaultOffloadParallelism)

  /** As the no-argument [[unsafeRuntime]], with the loop tuned by `config` and an offload lane of
    * `offloadParallelism` threads. The same rules bound its use.
    */
  def unsafeRuntime(config: LoopConfig, offloadParallelism: Int): IORuntime =
    IORuntimeBuilder().setPollingSystem(LibUVPollingSystem(config, offloadParallelism)).build()

  /** Run a typed-error effect to completion on a fresh libuv `IORuntime` with the default
    * [[LoopConfig]] and return its typed result, shutting the runtime down afterwards - for driving
    * emile from a foreign entry point that owns its own control flow. The error stays a value to
    * match on rather than being raised, whatever channel it is - a union of emile's errors and the
    * caller's own reifies arm by arm; a defect still raises, as it is a bug, not a value. To run a
    * whole application whose error should fail the process, extend [[EmileIOApp]].
    */
  def runEff[E <: Throwable, A](eff: Eff[E, A])(using ErrorTest[E]): Either[E, A] =
    runEff(LoopConfig.default)(eff)

  /** Run a typed-error effect to completion on a fresh libuv `IORuntime` tuned by `config` and
    * return its typed result, shutting the runtime down afterwards.
    */
  def runEff[E <: Throwable, A](config: LoopConfig)(eff: Eff[E, A])(using ErrorTest[E]): Either[E, A] =
    val rt = unsafeRuntime(config)
    try eff.either.absolve.unsafeRunSync()(using rt)
    finally rt.shutdown()

  /** Run an infallible effect to completion on a fresh libuv `IORuntime` with the default
    * [[LoopConfig]] and return its value, shutting the runtime down afterwards. There is no typed
    * error to report, so there is no `Either` to unwrap; a defect still raises.
    *
    * This is also what stops an infallible effect from being reified by the general overload:
    * resolving that one's `ErrorTest` against an infallible channel widens `E` to `Throwable`,
    * whose test is the identity, and every defect would come back as a `Left` rather than raising.
    */
  def runEff[A](eff: UEff[A]): A = runEff(LoopConfig.default)(eff)

  /** As the no-config [[runEff]] for an infallible effect, with the loop tuned by `config`. */
  def runEff[A](config: LoopConfig)(eff: UEff[A]): A =
    val rt = unsafeRuntime(config)
    try eff.absolve.unsafeRunSync()(using rt)
    finally rt.shutdown()

end Emile
