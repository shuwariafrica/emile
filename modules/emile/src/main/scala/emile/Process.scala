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

import java.nio.file.Path
import scala.concurrent.duration.*
import scala.language.experimental.captureChecking

import boilerplate.effect.Eff
import boilerplate.effect.EffResource
import boilerplate.nullable.*
import boilerplate.stream.EffPipe
import boilerplate.stream.EffStream
import cats.effect.IO

import emile.unsafe.LibUV
import emile.unsafe.LibUVPoller
import emile.unsafe.LiveHandle
import emile.unsafe.Routing

/** The type-level state of one of a child's standard streams, tracked in [[Process]]'s and
  * [[ProcessConfig]]'s phantom parameters so that a direction-typed stdio accessor resolves only
  * when the stream is actually piped. Erased at runtime; the variants are in
  * [[StdioState$ StdioState]].
  */
sealed trait StdioState

/** The [[StdioState]] phantoms: a piped stream (a parent pipe end), an inherited one (the parent's
  * own descriptor), or an ignored one (redirected to `/dev/null`).
  */
object StdioState:

  /** A piped stream: emile holds the parent end, exposed as a write or read surface on [[Process]]. */
  sealed trait Piped extends StdioState

  /** An inherited stream: the child shares the parent's corresponding descriptor. */
  sealed trait Inherited extends StdioState

  /** An ignored stream: the child's descriptor is redirected to `/dev/null`. */
  sealed trait Ignored extends StdioState

// The runtime mirror of a StdioState phantom, carried as a value in ProcessConfig so the spawn can
// wire a stream the type system erases.
private[emile] enum Stdio derives CanEqual:
  case Piped, Inherited, Ignored

/** The direction of an extra piped descriptor, from the child's perspective:
  * [[PipeDirection.Read Read]] means the child reads and the parent writes,
  * [[PipeDirection.Write Write]] means the child writes and the parent reads,
  * [[PipeDirection.Duplex Duplex]] both. Used in [[ExtraFd.Piped]].
  */
enum PipeDirection derives CanEqual:
  case Read, Write, Duplex

/** An extra child descriptor beyond the three standard streams, given in [[ProcessConfig.extraFds]]
  * in ascending order so the nth entry (0-based) becomes the child's descriptor `3 + n`.
  */
enum ExtraFd derives CanEqual:

  /** A pipe emile creates and holds the parent end of, reachable through [[Process.extraInput]] /
    * [[Process.extraOutput]]. `direction` is the child's perspective.
    */
  case Piped(direction: PipeDirection)

  /** An already-open caller descriptor duplicated into the child's slot. The caller owns it: it
    * MUST be created close-on-exec so only this slot reaches the child, and the caller closes its
    * own ends.
    */
  case InheritFd(fd: Int)

/** The child's environment. Inheriting leaves out the variables a service manager sets to describe
  * this process's own sockets (`LISTEN_PID`, `LISTEN_FDS`, `LISTEN_FDNAMES`), which would make the
  * child believe them its own.
  */
enum Env derives CanEqual:

  /** The child inherits the parent's environment as it stands at the spawn - the default. */
  case Inherit

  /** The child's environment is exactly `vars`; nothing is inherited. */
  case Replace(vars: Map[String, String])

  /** The parent's environment with `overrides` applied on top, an override winning over an
    * inherited variable of the same name.
    */
  case Extend(overrides: Map[String, String])

// What a detached child is known by: its pid, and the arm's handle on it, through which it is
// signalled for as long as it is unreaped.
final private[emile] class DetachedChild(val pid: Int, val handle: Long)

/** A detached child - spawned into its own session, so it outlives this process. It exposes only
  * its [[Detached.pid]] and its signalling; there is no stdio and no supervision scope. Operations
  * are on [[Detached$ Detached]].
  */
opaque type Detached = DetachedChild

/** The identifier and signalling of a [[Detached]] child. */
object Detached:

  export ProcessPlatform.*

  given canEqual: CanEqual[Detached, Detached] = CanEqual.derived

  private[emile] inline def wrap(child: DetachedChild): Detached = child

  extension (detached: Detached)
    /** The child's process id. */
    def pid: Pid = Pid.trusted(detached.pid)

    /** Terminate the child unconditionally and immediately - `SIGKILL` here, and the platform's own
      * forced termination elsewhere. Once the child has exited and been reaped this fails with
      * [[EmileError.IO.AlreadyClosed]], and it never reaches another process that took the pid.
      */
    def kill: Eff[EmileError.IO, Unit] = ProcessPlatform.forceKillDetached(detached)

  private[emile] def child(detached: Detached): DetachedChild = detached
end Detached

/** A description of a child process to spawn: the executable, its arguments, environment, working
  * directory, credentials, stdio wiring, and the release policy. Immutable; the phantom parameters
  * `I`, `O`, `E` track the stdin, stdout, and stderr [[StdioState]]. Build one through
  * [[ProcessConfig$ ProcessConfig]], whose entry point pipes all three streams and whose preset
  * transitions inherit or ignore them.
  */
final class ProcessConfig[I <: StdioState, O <: StdioState, E <: StdioState] private[emile] (
  val file: String,
  val args: List[String],
  private[emile] val stdinState: Stdio,
  private[emile] val stdoutState: Stdio,
  private[emile] val stderrState: Stdio,
  private[emile] val envSetting: Env,
  private[emile] val cwdPath: Option[Path],
  private[emile] val creds: Option[(Long, Long)],
  private[emile] val exitPolicy: OnExit,
  private[emile] val extraFdList: List[ExtraFd],
  private[emile] val settings: ProcessSettings
)

/** Construction and the builder transitions for [[ProcessConfig]]. The entry point pipes all three
  * standard streams (the `argv(0)` passed to the child is always `file`); presets change a stream's
  * [[StdioState]] at the type level, and the remaining setters fill in environment, working
  * directory, credentials, extra descriptors, and the [[OnExit]] policy.
  */
object ProcessConfig:

  export ProcessPlatform.*

  /** A config for `file` with `args` (the arguments after `argv(0)`), all three streams piped. */
  def apply(file: String, args: List[String]): ProcessConfig[StdioState.Piped, StdioState.Piped, StdioState.Piped] =
    new ProcessConfig(
      file,
      args,
      Stdio.Piped,
      Stdio.Piped,
      Stdio.Piped,
      Env.Inherit,
      None,
      None,
      ProcessPlatform.defaultExitPolicy,
      Nil,
      ProcessPlatform.initialSettings
    )

  /** A config for `file` with the arguments given as varargs rather than a list; otherwise as the
    * list-taking constructor.
    */
  def apply(file: String, args: String*): ProcessConfig[StdioState.Piped, StdioState.Piped, StdioState.Piped] =
    apply(file, args.toList)

  // scalafix:off DisableSyntax.defaultArgs
  // Every transition below differs from `c` in exactly one field, and spelling all eleven positionally
  // at each of them is where a mis-ordered argument hides. Default arguments are barred from the
  // public surface, not from an implementation-private helper like this one.
  private[emile] def replace[I <: StdioState, O <: StdioState, E <: StdioState, I2 <: StdioState, O2 <: StdioState, E2 <: StdioState](
    c: ProcessConfig[I, O, E]
  )(
    stdin: Stdio = c.stdinState,
    stdout: Stdio = c.stdoutState,
    stderr: Stdio = c.stderrState,
    env: Env = c.envSetting,
    cwd: Option[Path] = c.cwdPath,
    creds: Option[(Long, Long)] = c.creds,
    exitPolicy: OnExit = c.exitPolicy,
    extraFds: List[ExtraFd] = c.extraFdList,
    settings: ProcessSettings = c.settings
  ): ProcessConfig[I2, O2, E2] =
    new ProcessConfig(c.file, c.args, stdin, stdout, stderr, env, cwd, creds, exitPolicy, extraFds, settings)
  // scalafix:on DisableSyntax.defaultArgs

  extension [I <: StdioState, O <: StdioState, E <: StdioState](c: ProcessConfig[I, O, E])

    /** Inherit the parent's standard input rather than piping it. */
    def inheritStdin: ProcessConfig[StdioState.Inherited, O, E] = replace(c)(stdin = Stdio.Inherited)

    /** Redirect the child's standard input to `/dev/null`. */
    def ignoreStdin: ProcessConfig[StdioState.Ignored, O, E] = replace(c)(stdin = Stdio.Ignored)

    /** Inherit the parent's standard output rather than piping it. */
    def inheritStdout: ProcessConfig[I, StdioState.Inherited, E] = replace(c)(stdout = Stdio.Inherited)

    /** Redirect the child's standard output to `/dev/null`. */
    def ignoreStdout: ProcessConfig[I, StdioState.Ignored, E] = replace(c)(stdout = Stdio.Ignored)

    /** Inherit the parent's standard error rather than piping it. */
    def inheritStderr: ProcessConfig[I, O, StdioState.Inherited] = replace(c)(stderr = Stdio.Inherited)

    /** Redirect the child's standard error to `/dev/null`. */
    def ignoreStderr: ProcessConfig[I, O, StdioState.Ignored] = replace(c)(stderr = Stdio.Ignored)

    /** Set the child's [[Env environment]]. */
    def env(env: Env): ProcessConfig[I, O, E] = replace(c)(env = env)

    /** Run the child with `path` as its working directory rather than inheriting the parent's. */
    def cwd(path: Path): ProcessConfig[I, O, E] = replace(c)(cwd = Some(path))

    /** Set the resource-release [[OnExit]] policy. */
    def onExit(policy: OnExit): ProcessConfig[I, O, E] = replace(c)(exitPolicy = policy)

    /** Set the [[ExtraFd extra descriptors]] beyond stdio, in ascending child-descriptor order. */
    def extraFds(fds: List[ExtraFd]): ProcessConfig[I, O, E] = replace(c)(extraFds = fds)

  end extension

end ProcessConfig

/** The parent's write end of a child input pipe - the child's standard input, or an extra
  * descriptor the child reads. Operations are on [[ProcessInput$ ProcessInput]]; it shares the
  * byte-stream write path of a [[Socket$ Socket]].
  */
opaque type ProcessInput = StreamState

/** The write operations of a [[ProcessInput]]. */
object ProcessInput:

  given canEqual: CanEqual[ProcessInput, ProcessInput] = CanEqual.derived

  export ProcessInputSeams.*

  private[emile] inline def wrap(state: StreamState): ProcessInput = state

  private[emile] def state(input: ProcessInput): StreamState = input

  extension (input: ProcessInput)

    /** A pipe writing every byte the source emits to the child, chunk-by-chunk. */
    def writes: EffPipe[EmileError.IO, Byte, Nothing] = StreamCore.writes(input)

    /** Close this input, so the child reads end-of-file. Sequence it after your writes have
      * completed; a subsequent write fails with [[EmileError.IO.AlreadyClosed]]. Idempotent.
      */
    def close: Eff[EmileError.IO, Unit] = Process.closeInput(input)
end ProcessInput

/** The parent's read end of a child output pipe - the child's standard output or error, or an extra
  * descriptor the child writes. Operations are on [[ProcessOutput$ ProcessOutput]]; it shares the
  * byte-stream read path of a [[Socket$ Socket]]. Each output has a single reader: a second
  * concurrent read fails with [[EmileError.IO.ConflictingOperation]].
  */
opaque type ProcessOutput = StreamState

/** The read operations of a [[ProcessOutput]]. */
object ProcessOutput:

  given canEqual: CanEqual[ProcessOutput, ProcessOutput] = CanEqual.derived

  export ProcessOutputSeams.*

  private[emile] inline def wrap(state: StreamState): ProcessOutput = state

  private[emile] def state(output: ProcessOutput): StreamState = output

  extension (output: ProcessOutput)

    /** A back-pressured byte stream over a persistent read, ending when the child closes the
      * stream.
      */
    def reads: EffStream[EmileError.IO, Byte] = StreamCore.reads(output)
end ProcessOutput

// A parent pipe end for an extra descriptor, tagged with its child-perspective direction so the
// extraInput / extraOutput accessors expose only the valid surface.
final private[emile] class ExtraState(val stream: StreamState, val direction: PipeDirection)

/** A running child process. Acquired through [[Process$ Process]].spawn; the phantom parameters
  * `I`, `O`, `E` carry the stdin, stdout, and stderr [[StdioState]] so that [[Process.stdin]],
  * [[Process.stdout]], and [[Process.stderr]] resolve only on a piped stream - reading a stream
  * that was not piped is a compile error. [[Process.status]] awaits the exit, [[Process.kill]] ends
  * the child, and the resource release applies the config's [[OnExit]] policy and sees the child
  * reaped.
  */
opaque type Process[I <: StdioState, O <: StdioState, E <: StdioState] = ProcessState

// The per-process state: the arm's watch on the child (its handle, live until release), the pid,
// the release policy, the exit bridge, the parent pipe ends of the piped streams (null when not
// piped), the extra pipes by child descriptor, every parent pipe state to release, and the arm's own
// record of the child.
final private[emile] class ProcessState(
  val live: LiveHandle,
  val poller: LibUVPoller,
  val pid: Int,
  val exitPolicy: OnExit,
  val exit: ProcessExit,
  val stdinPipe: StreamState | Null,
  val stdoutPipe: StreamState | Null,
  val stderrPipe: StreamState | Null,
  val extras: Map[Int, ExtraState],
  val pipeStates: List[StreamState],
  val child: ProcessChild
)

/** The subprocess surface: [[spawn]] and [[spawnDetached]], the [[disableStdioInheritance]]
  * control, and the accessors, signalling, and exit-status operations on a [[Process]]. A spawned
  * process, its pipes, and its exit are driven by the loop of the worker that spawned it. Spawn
  * failure is typed [[EmileError.Spawn]].
  */
object Process:

  export ProcessPlatform.*

  given canEqual: [I <: StdioState, O <: StdioState, E <: StdioState] => CanEqual[Process[I, O, E], Process[I, O, E]] = CanEqual.derived

  /** Spawn `config`'s child on the current worker's loop. The process is a resource: on release the
    * config's [[OnExit]] policy is applied, every parent pipe end is closed, and the child is
    * reaped once it exits. Fails with [[EmileError.Spawn]] - `NotFound` for an unresolvable
    * executable, `PermissionDenied` for a non-executable one, `Setup` naming the step of the
    * child's creation that failed before its program (a working directory, credentials),
    * `InvalidArgument` for a file, argument, environment entry or working directory C would read as
    * other text than it holds, and for an environment name that is empty or holds `=`, which the
    * child would read as another name.
    */
  def spawn[I <: StdioState, O <: StdioState, E <: StdioState](
    config: ProcessConfig[I, O, E]): EffResource[EmileError.Spawn, Process[I, O, E]] =
    EffResource.make[EmileError.Spawn, Process[I, O, E]](acquireManaged(config))(p => release(p))

  /** Spawn `config`'s child detached: it leads its own session and outlives this process, and only
    * its [[Detached]] handle (pid and signalling) is returned. The standard streams must be
    * inherited or ignored - a detached child cannot pipe a stream nothing would own - and any
    * [[ExtraFd]] must be [[ExtraFd.InheritFd]], else this fails with
    * [[EmileError.Spawn.InvalidArgument]], as it does for a setting that only a supervised child
    * honours.
    */
  def spawnDetached[I <: StdioState, O <: StdioState, E <: StdioState](config: ProcessConfig[I, O, E]): Eff[EmileError.Spawn, Detached] =
    validate(config, detached = true).fold(ProcessPlatform.createDetached(config))(Eff.fail(_))

  /** Set close-on-exec on every descriptor this process has already inherited, so descriptors
    * opened before this call do not leak into later children. Best-effort and process-global (an
    * unlocked `fcntl` sweep): call it once at startup, before any emile descriptor exists, and
    * prefer creating handed-off descriptors close-on-exec ([[ExtraFd.InheritFd]]) as the
    * load-bearing discipline.
    */
  def disableStdioInheritance: Eff[Nothing, Unit] = Eff.suspend(LibUV.uv_disable_stdio_inheritance())

  extension [I <: StdioState, O <: StdioState, E <: StdioState](p: Process[I, O, E])

    /** The child's process id. */
    def pid: Pid = Pid.trusted((p: ProcessState).pid)

    /** Terminate the child unconditionally and immediately - `SIGKILL` here, and the platform's own
      * forced termination elsewhere. A child that leads a group of its own is terminated with every
      * process in that group, after its own exit too, and this fails as `signalGroup` does; any
      * other child, once it has exited, fails it with [[EmileError.IO.AlreadyClosed]].
      */
    def kill: Eff[EmileError.IO, Unit] = ProcessPlatform.forceKill(p)

    /** The child's [[ExitStatus]], awaiting the exit if it has not yet happened. Independent of the
      * stdio streams - stream end and exit have no guaranteed order, so await each on its own.
      */
    def status: Eff[Nothing, ExitStatus] = ProcessExit.await(p.poller, p.exit)

    /** The child's [[ExitStatus]] if it has already exited, else `None` - the non-blocking poll of
      * [[status]], with no signalling syscall.
      */
    def tryStatus: Eff[Nothing, Option[ExitStatus]] = tryStatusEff(p)

    /** The parent write end of the extra descriptor `childFd`, if that descriptor is a piped one
      * the child reads ([[PipeDirection.Read]] or [[PipeDirection.Duplex]]); `None` otherwise. The
      * nth extra descriptor (0-based) is `childFd == 3 + n`.
      */
    def extraInput(childFd: Int): Option[ProcessInput] = extraInputOf(p, childFd)

    /** The parent read end of the extra descriptor `childFd`, if that descriptor is a piped one the
      * child writes ([[PipeDirection.Write]] or [[PipeDirection.Duplex]]); `None` otherwise.
      */
    def extraOutput(childFd: Int): Option[ProcessOutput] = extraOutputOf(p, childFd)

  end extension

  extension [O <: StdioState, E <: StdioState](p: Process[StdioState.Piped, O, E])
    /** The child's standard input, as a [[ProcessInput]] write surface. */
    def stdin: ProcessInput =
      val pipe: StreamState | Null = (p: ProcessState).stdinPipe
      ProcessInput.wrap(pipe.unsafe("stdin is not piped"))

  extension [I <: StdioState, E <: StdioState](p: Process[I, StdioState.Piped, E])
    /** The child's standard output, as a [[ProcessOutput]] read surface. */
    def stdout: ProcessOutput =
      val pipe: StreamState | Null = (p: ProcessState).stdoutPipe
      ProcessOutput.wrap(pipe.unsafe("stdout is not piped"))

  extension [I <: StdioState, O <: StdioState](p: Process[I, O, StdioState.Piped])
    /** The child's standard error, as a [[ProcessOutput]] read surface. */
    def stderr: ProcessOutput =
      val pipe: StreamState | Null = (p: ProcessState).stderrPipe
      ProcessOutput.wrap(pipe.unsafe("stderr is not piped"))

  // The state behind a process, for the arm.
  private[emile] def state[I <: StdioState, O <: StdioState, E <: StdioState](p: Process[I, O, E]): ProcessState = p

  // Close a child input by reclaiming its parent pipe end - the descriptor closing sends the child
  // end-of-file. Idempotent through LiveHandle; the resource release then finds it already closed.
  private[emile] def closeInput(state: StreamState): Eff[EmileError.IO, Unit] =
    Eff.attempt(LiveHandle.closeOnOwner(state.live), EmileError.IO.Unexpected(_))

  private def extraInputOf(state: ProcessState, childFd: Int): Option[ProcessInput] =
    state.extras
      .get(childFd)
      .filter(e => e.direction == PipeDirection.Read || e.direction == PipeDirection.Duplex)
      .map(e => ProcessInput.wrap(e.stream))

  private def extraOutputOf(state: ProcessState, childFd: Int): Option[ProcessOutput] =
    state.extras
      .get(childFd)
      .filter(e => e.direction == PipeDirection.Write || e.direction == PipeDirection.Duplex)
      .map(e => ProcessOutput.wrap(e.stream))

  private def tryStatusEff(state: ProcessState): Eff[Nothing, Option[ExitStatus]] =
    Routing.onOwner(state.poller) {
      val current: ExitStatus | Null = state.exit.status
      current.option
    }

  // Resource release, the arm's: its OnExit ladder, then every parent pipe end closed, then the child
  // reaped now if it has exited, else when it does.
  private def release(state: ProcessState): IO[Unit] =
    ProcessPlatform.release(state, state.pipeStates.foldLeft(IO.unit)((io, s) => io.flatMap(_ => StreamCore.release(s))))

  // Await the child's exit.
  private[emile] def reap(state: ProcessState): IO[Unit] = ProcessExit.await(state.poller, state.exit).void

  // Await the child's exit, giving up quietly after `grace`.
  private[emile] def reapWithin(state: ProcessState, grace: FiniteDuration): IO[Unit] =
    ProcessExit.await(state.poller, state.exit).void.timeoutTo(grace, IO.unit)

  // As `reapWithin`, reporting whether the child exited within `grace`.
  private[emile] def reapedWithin(state: ProcessState, grace: FiniteDuration): IO[Boolean] =
    ProcessExit.await(state.poller, state.exit).as(true).timeoutTo(grace, IO.pure(false))

  private def acquireManaged(config: ProcessConfig[?, ?, ?]): Eff[EmileError.Spawn, ProcessState] =
    validate(config, detached = false).fold(ProcessPlatform.createManaged(config))(Eff.fail(_))

  // Reject before the platform: an empty executable path, or a detached spawn with any piped stdio or
  // extra descriptor whose parent pipe end nothing in the returned Detached handle could own, or with a
  // setting only a supervised child honours.
  private def validate(config: ProcessConfig[?, ?, ?], detached: Boolean): Option[EmileError.Spawn] =
    if config.file.isEmpty then Some(EmileError.Spawn.InvalidArgument("executable path is empty"))
    else if detached && hasPiped(config) then
      Some(
        EmileError.Spawn.InvalidArgument("a detached process cannot pipe its standard streams or extra descriptors; inherit or ignore them")
      )
    else if detached then ProcessPlatform.detachedRefusal(config.settings)
    else None

  private def hasPiped(config: ProcessConfig[?, ?, ?]): Boolean =
    config.stdinState == Stdio.Piped || config.stdoutState == Stdio.Piped || config.stderrState == Stdio.Piped ||
      config.extraFdList.exists {
        case _: ExtraFd.Piped => true
        case _: ExtraFd.InheritFd => false
      }

end Process
