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

import scala.concurrent.duration.*
import scala.scalanative.libc.stdlib
import scala.scalanative.posix.errno as posixErrno
import scala.scalanative.posix.signal as posixSignal
import scala.scalanative.posix.sys.socket as posixSocket
import scala.scalanative.posix.unistd
import scala.scalanative.unsafe.*
import scala.scalanative.unsigned.*

import boilerplate.CText
import boilerplate.effect.Eff
import boilerplate.effect.EffResource
import boilerplate.nullable.*
import cats.effect.IO
import cats.effect.Resource
import fs2.Stream

import emile.unsafe.Buffers
import emile.unsafe.Callback
import emile.unsafe.LibUV
import emile.unsafe.LibUVPoller
import emile.unsafe.LiveHandle
import emile.unsafe.Poller
import emile.unsafe.Routing

// The subprocess operations this platform serves, exported into `Process`, `Detached`, and
// `ProcessConfig`, and the child creation behind them: emile_child.c creates each child on one keeper
// thread that lives as long as the process, in the group and with the parent-death signal the config
// asks for, names it by a pidfd from the moment it exists, and reaps every child it is handed.
private[emile] object ProcessPlatform:

  // The default terminate-then-force grace. A middle ground: long enough for an orderly child to
  // clean up on SIGTERM, short enough that a stuck child does not stall a resource release for long.
  private val DefaultGrace: FiniteDuration = 5.seconds

  // What a spawn does with a child still running at release when the caller names nothing. The
  // ladder below is what makes this policy meaningful, and both are the platform's.
  private[emile] val defaultExitPolicy: OnExit = OnExit.TermThenKill(DefaultGrace)

  private[emile] val initialSettings: ProcessSettings = ProcessSettings(None, None)

  private val defaultGroup: ProcessGroup = ProcessGroup.Parent
  private val defaultParentDeath: ParentDeath = ParentDeath.Signal(SignalNumber.SIGKILL)

  // A detached child leads its own session and outlives this process, whatever a setting says.
  private[emile] def detachedRefusal(settings: ProcessSettings): Option[EmileError.Spawn] =
    if settings.group.isDefined then Some(EmileError.Spawn.InvalidArgument("a detached child leads its own session; group does not apply"))
    else if settings.parentDeath.isDefined then
      Some(EmileError.Spawn.InvalidArgument("a detached child outlives this process; parentDeath does not apply"))
    else None

  // Whether the kernel signals a group through its leader's pidfd (Linux 6.9). Asked once: it decides
  // whether an Own spawn makes an anchor, and how the ladder and signalGroup reach the group.
  private lazy val groupByPidfd: Boolean = ChildNative.emile_child_group_by_pidfd() == 1

  // The release: no use of the child's descriptors begins after it, and it awaits those in flight; then
  // the OnExit ladder, the parent pipe ends, the exit watch, the status read a last time, and the child
  // handed to the keeper if it still runs; last the anchor.
  private[emile] def release(state: ProcessState, pipes: IO[Unit]): IO[Unit] =
    drain(state)
      .flatMap(_ => applyExitPolicy(state, state.exitPolicy))
      .flatMap(_ => pipes)
      .flatMap(_ => LiveHandle.closeOnOwner(state.live))
      .flatMap(_ => Routing.onOwner(state.poller)(finish(state)))
      .flatMap(_.fold(IO.unit)(pidfd => IO.blocking(keep(pidfd))))
      .flatMap(_ => IO.blocking(releaseAnchor(state.child)))

  // The release ladder, in this platform's own signals: SIGTERM asks, SIGKILL compels. Each reaches the
  // child's group where it leads one; under TermThenKill the grace then awaits the group, not the child
  // alone. A step's AlreadyClosed or ECHILD is no failure: nothing is left to reach.
  private def applyExitPolicy(state: ProcessState, policy: OnExit): IO[Unit] =
    val own = state.child.group == ProcessGroup.Own
    def send(signum: Int): IO[Unit] =
      if own then IO.blocking(signalGroupNow(state, signum, -1L)).void else IO(signalLeader(state, signum)).void
    policy match
      case OnExit.Await => Process.reap(state)
      case OnExit.Kill => send(posixSignal.SIGKILL).flatMap(_ => Process.reap(state))
      case OnExit.Term(grace) => send(posixSignal.SIGTERM).flatMap(_ => Process.reapWithin(state, grace))
      case OnExit.TermThenKill(grace) =>
        IO.monotonic.flatMap { started =>
          send(posixSignal.SIGTERM)
            .flatMap(_ => Process.reapedWithin(state, grace))
            .flatMap {
              case false => send(posixSignal.SIGKILL).flatMap(_ => Process.reap(state))
              case true if own => awaitGroup(state, started + grace, 1.millis, Duration.Zero).flatMap(_ => send(posixSignal.SIGKILL))
              case true => IO.unit
            }
        }
  end applyExitPolicy

  // After the leader's exit, until the group is empty or the grace ends at `deadline`: a count after
  // `delay` (1 ms doubling to 100 ms) and never sooner than ten times the last count took. The deadline is
  // checked before each count, whose budget is what remains, so the last SIGKILL comes within one cgroup's
  // list or one /proc record of the grace's end. Members that cannot be counted have the grace waited out;
  // members that can no longer be named end the wait.
  private def awaitGroup(state: ProcessState, deadline: FiniteDuration, delay: FiniteDuration, lastCount: FiniteDuration): IO[Unit] =
    IO.monotonic.flatMap { now =>
      val left = deadline - now
      if left <= Duration.Zero then IO.unit
      else
        IO.sleep(delay.max(lastCount * 10).min(left)).flatMap(_ => IO.monotonic).flatMap { counted =>
          val budget = deadline - counted
          if budget <= Duration.Zero then IO.unit
          else
            IO.blocking(countGroup(state, math.max(1L, budget.toMillis))).flatMap { members =>
              IO.monotonic.flatMap { after =>
                if members > 0 then awaitGroup(state, deadline, (delay * 2).min(100.millis), after - counted)
                else if members == -posixErrno.EACCES then IO.sleep((deadline - after).max(Duration.Zero))
                else IO.unit
              }
            }
        }
    }

  // The members of the child's group besides its anchor: from Linux 6.9 whether signal 0 through the
  // leader's pidfd reaches any (1 or 0), before a count (a negated errno where it cannot be made).
  private def countGroup(state: ProcessState, budgetMs: Long): Int =
    val child = state.child
    if groupByPidfd then if ChildNative.emile_child_signal_group(child.pidfd, 0) == 0 then 1 else 0
    else ChildNative.emile_child_group_members(state.pid, child.anchor, child.pidfd, child.anchorPid, budgetMs)

  // The child alone, through its pidfd, which no other process can take: AlreadyClosed once it is reaped.
  private def signalLeader(state: ProcessState, signum: Int): Either[EmileError.IO, Unit] =
    signalResult(ChildNative.emile_child_pidfd_signal(state.child.pidfd, signum))

  // The child's group. From Linux 6.9 through the leader's pidfd, which reaches the members whoever
  // reaped the leader, and never a group that took the number. Before, by the group's number while its
  // anchor or its leader keeps the number the group's: at once while the leader runs in the group, else
  // after a count (off the loop: it reads every process its source lists) that finds a member, or that
  // cannot be made, when the signal is sent and reported sent. AlreadyClosed once no process but the
  // anchor is in the group; System(ECHILD), sending nothing, once nothing keeps the number the group's.
  private def signalGroupNow(state: ProcessState, signum: Int, budgetMs: Long): Either[EmileError.IO, Unit] =
    val child = state.child
    if groupByPidfd then signalResult(ChildNative.emile_child_signal_group(child.pidfd, signum))
    else
      val leads = ChildNative.emile_child_group_leads(child.pidfd, state.pid)
      val members =
        if leads == 1 then 1
        else if leads < 0 then leads
        else ChildNative.emile_child_group_members(state.pid, child.anchor, child.pidfd, child.anchorPid, budgetMs)
      if members == 0 then closedSignal
      else if members > 0 || members == -posixErrno.EACCES then
        groupResult(ChildNative.emile_child_signal_group_anchored(child.anchor, child.pidfd, state.pid, signum))
      else groupResult(members)

  private def groupResult(rc: Int): Either[EmileError.IO, Unit] =
    if rc == -posixErrno.ECHILD then Left(EmileError.IO.System(ErrorCode(rc))) else signalResult(rc)

  // A use of the child's descriptors off its loop runs only while the Process is not released (None once
  // it is), and the release awaits it, so no reaping or close of the release's falls between a guard's
  // check and its signal.
  private[emile] def hold[A](state: ProcessState)(use: IO[A]): IO[Option[A]] =
    IO.uncancelable { poll =>
      Routing.onOwner(state.poller)(enter(state.child)).flatMap {
        case false => IO.pure(None)
        case true => poll(use).map(Some(_)).guarantee(Routing.onOwner(state.poller)(leave(state.child)))
      }
    }

  private def enter(child: ProcessChild): Boolean =
    if child.released then false
    else
      child.inFlight += 1
      true

  private def leave(child: ProcessChild): Unit =
    child.inFlight -= 1
    if child.inFlight == 0 then
      child.drained.foreach(done => done())
      child.drained = Nil

  // Marks the Process released, on its loop, and completes once no use is in flight.
  private def drain(state: ProcessState): IO[Unit] =
    IO.async[Unit] { cb =>
      Routing
        .onOwner(state.poller) {
          val child = state.child
          child.released = true
          if child.inFlight == 0 then cb(Right(())) else child.drained = (() => cb(Right(()))) :: child.drained
        }
        .as(None)
    }

  private[emile] def forceKill[I <: StdioState, O <: StdioState, E <: StdioState](p: Process[I, O, E]): Eff[EmileError.IO, Unit] =
    val state = Process.state(p)
    if state.child.group == ProcessGroup.Own then held(state)(IO.blocking(signalGroupNow(state, posixSignal.SIGKILL, -1L)))
    else held(state)(IO(signalLeader(state, posixSignal.SIGKILL)))

  private def held(state: ProcessState)(use: IO[Either[EmileError.IO, Unit]]): Eff[EmileError.IO, Unit] =
    Eff.lift(hold(state)(use).map(_.getOrElse(closedSignal)))

  private[emile] def forceKillDetached(detached: Detached): Eff[EmileError.IO, Unit] =
    signalDetached(detached, posixSignal.SIGKILL)

  private def signalDetached(detached: Detached, signum: Int): Eff[EmileError.IO, Unit] =
    Eff.delay(signalResult(ChildNative.emile_child_signal(Detached.child(detached).handle, signum)))

  private def signalResult(rc: Int): Either[EmileError.IO, Unit] =
    if rc == 0 then Right(())
    else if rc == ErrorCode.ESRCH.value then Left(EmileError.IO.AlreadyClosed)
    else Left(IOMapping.fromCode(ErrorCode(rc)))

  private val closedSignal: Either[EmileError.IO, Unit] = Left(EmileError.IO.AlreadyClosed)

  // FFI: the NUL-terminated `environ` array, walked entry by entry; the spawn request's C memory.
  // scalafix:off DisableSyntax

  // Read at the call from `environ`, not from sys.env, which Scala Native fills once at startup.
  private[emile] def environment: Map[String, String] =
    val variables = Map.newBuilder[String, String]
    var i = 0
    while unistd.environ(i) != null do
      val entry = fromCString(unistd.environ(i))
      val separator = entry.indexOf('=')
      // An entry carrying no '=' is not a variable, and passing it on as `NAME=` would make one.
      if separator > 0 then variables += (entry.substring(0, separator) -> entry.substring(separator + 1))
      i += 1
    variables.result()

  // A service manager's socket-activation variables describe this process's own descriptors; a child
  // that inherited them would take them for its own.
  private val Activation: Set[String] = Set("LISTEN_PID", "LISTEN_FDS", "LISTEN_FDNAMES")

  private def childEnvironment(env: Env): Map[String, String] = env match
    case Env.Inherit => environment -- Activation
    case Env.Replace(vars) => vars
    case Env.Extend(overrides) => (environment -- Activation) ++ overrides

  // Every text the child takes, through the one door for text into C; a refusal names the argument.
  final private class Texts(val file: CText, val argv: Array[CText], val envp: Array[CText], val cwd: Option[CText])

  private def texts(config: ProcessConfig[?, ?, ?]): Either[EmileError.Spawn, Texts] =
    def text(what: String, s: String): Either[EmileError.Spawn, CText] = CTexts.of(what, s)(EmileError.Spawn.InvalidArgument(_))
    def all(what: String, ss: List[String]): Either[EmileError.Spawn, Array[CText]] =
      ss.zipWithIndex
        .foldLeft[Either[EmileError.Spawn, List[CText]]](Right(Nil)) { case (acc, (s, i)) =>
          acc.flatMap(done => text(s"$what $i", s).map(_ :: done))
        }
        .map(_.reverse.toArray)
    for
      file <- text("file", config.file)
      argv <- all("argument", config.file :: config.args)
      environment <- named(childEnvironment(config.envSetting))
      envp <- all("environment entry", environment.iterator.map((k, v) => s"$k=$v").toList)
      cwd <- config.cwdPath.fold[Either[EmileError.Spawn, Option[CText]]](Right(None))(p => text("working directory", p.toString).map(Some(_)))
    yield new Texts(file, argv, envp, cwd)

  // An environment entry is NAME=value, and a child reads its name up to the first `=`: an empty name,
  // or one holding `=`, would reach the child as another variable than the one the program named.
  private def named(environment: Map[String, String]): Either[EmileError.Spawn, Map[String, String]] =
    environment.keys
      .collectFirst {
        case "" => "an environment name is empty"
        case name if name.contains('=') => s"the environment name \"${ResolverRule.shown(name)}\" holds '=', which ends a name"
      }
      .toLeft(environment)
      .left
      .map(EmileError.Spawn.InvalidArgument(_))

  // A piped slot: the parent's end and the child's, of one close-on-exec stream socketpair.
  final private class Pair(val parent: Int, val child: Int)

  private def pair(): Either[EmileError.Spawn, Pair] =
    val fds = stackalloc[CInt](2)
    if posixSocket.socketpair(posixSocket.AF_UNIX, posixSocket.SOCK_STREAM | SockCloexec, 0, fds) != 0 then
      Left(SpawnMapping.fromCode(ErrorCode(-scala.scalanative.libc.errno.errno)))
    else Right(new Pair(fds(0), fds(1)))

  private inline val SockCloexec = 0x80000

  // The child's descriptors in order (-1: /dev/null for 0..2), and the pairs made for its piped slots
  // by child descriptor. On a failure every pair already made is closed.
  final private class Wiring(val fds: Array[Int], val pairs: Map[Int, Pair])

  private def wiring(config: ProcessConfig[?, ?, ?]): Either[EmileError.Spawn, Wiring] =
    val slots: List[Either[Unit, Int]] =
      List(config.stdinState, config.stdoutState, config.stderrState).zipWithIndex.map {
        case (Stdio.Piped, _) => Left(())
        case (Stdio.Inherited, i) => Right(i)
        case (Stdio.Ignored, _) => Right(-1)
      } ++ config.extraFdList.map {
        case ExtraFd.Piped(_) => Left(())
        case ExtraFd.InheritFd(fd) => Right(fd)
      }
    val fds = new Array[Int](slots.length)
    val pairs = Map.newBuilder[Int, Pair]
    var made = List.empty[Pair]
    var failure: EmileError.Spawn | Null = null
    var i = 0
    while i < slots.length && failure.option.isEmpty do
      slots(i) match
        case Right(fd) => fds(i) = fd
        case Left(()) =>
          pair() match
            case Right(p) =>
              made = p :: made
              pairs += (i -> p)
              fds(i) = p.child
            case Left(error) => failure = error
      i += 1
    failure.fold(Right(new Wiring(fds, pairs.result()))) { error =>
      made.foreach { p =>
        unistd.close(p.parent): Unit
        unistd.close(p.child): Unit
      }
      Left(error)
    }
  end wiring

  private inline val SpawnGroup = 1
  private inline val SpawnSession = 2
  private inline val SpawnSetuid = 4
  private inline val SpawnSetgid = 8
  private inline val SpawnAnchor = 16

  // emile_child_ids: the child's pid and pidfd, and its group's anchor's pid and pidfd (-1 where none).
  final private class Ids(val pid: Int, val pidfd: Int, val anchorPid: Int, val anchor: Int)

  // emile_spawn_request, field for field.
  private type Request = CStruct10[CString, Ptr[CString], Ptr[CString], CString, Ptr[CInt], CInt, CInt, CInt, CUnsignedInt, CUnsignedInt]

  // Creates the child on the keeper thread, waiting until it has executed its program or failed to.
  // The wait blocks this thread, so it runs where a worker hands its loop off first.
  private def create(
    texts: Texts,
    wiring: Wiring,
    flags: Int,
    parentDeath: Int,
    creds: Option[(Long, Long)]): Either[EmileError.Spawn, Ids] =
    Zone {
      val argv = cTexts(texts.argv)
      val envp = cTexts(texts.envp)
      val fds = alloc[CInt](math.max(wiring.fds.length, 1))
      wiring.fds.indices.foreach(i => fds(i) = wiring.fds(i))
      val r = alloc[Request]()
      r._1 = texts.file.unsafePtr
      r._2 = argv
      r._3 = envp
      r._4 = texts.cwd.fold(null.asInstanceOf[CString])(_.unsafePtr)
      r._5 = fds
      r._6 = wiring.fds.length
      val (uid, gid, credFlags) = creds.fold((0L, 0L, 0))((u, g) => (u, g, SpawnSetuid | SpawnSetgid))
      r._7 = flags | credFlags
      r._8 = parentDeath
      r._9 = uid.toUInt
      r._10 = gid.toUInt
      val ids = stackalloc[CStruct5[CInt, CInt, CInt, CInt, CInt]]()
      val rc = ChildNative.emile_spawn(r.asInstanceOf[Ptr[Byte]], ids.asInstanceOf[Ptr[Byte]])
      // The texts are read by the child before the call returns; they stay reachable until here.
      val _ = (texts.file, texts.argv, texts.envp, texts.cwd)
      if rc < 0 then Left(spawnFailure(ids._5, ErrorCode(rc))) else Right(new Ids(ids._1, ids._2, ids._3, ids._4))
    }

  // emile_child.h's EMILE_STEP_*: a step before the program is a Setup failure; the program's own
  // failure keeps the executable's cases.
  private def spawnFailure(step: Int, code: ErrorCode): EmileError.Spawn = step match
    case 1 => EmileError.Spawn.Setup(SpawnStep.Create, code)
    case 2 => EmileError.Spawn.Setup(SpawnStep.Session, code)
    case 3 => EmileError.Spawn.Setup(SpawnStep.Group, code)
    case 4 => EmileError.Spawn.Setup(SpawnStep.Anchor, code)
    case 5 => EmileError.Spawn.Setup(SpawnStep.Descriptors, code)
    case 6 => EmileError.Spawn.Setup(SpawnStep.WorkingDirectory, code)
    case 7 => EmileError.Spawn.Setup(SpawnStep.Credentials, code)
    case 8 => EmileError.Spawn.Setup(SpawnStep.ParentDeath, code)
    case 9 => EmileError.Spawn.Setup(SpawnStep.SignalMask, code)
    case _ => SpawnMapping.fromCode(code)

  private def cTexts(ts: Array[CText])(using Zone): Ptr[CString] =
    val arr = alloc[CString](ts.length + 1)
    ts.indices.foreach(i => arr(i) = ts(i).unsafePtr)
    arr(ts.length) = null.asInstanceOf[CString]
    arr

  // scalafix:on DisableSyntax

  // The child-side work - the texts, the socketpairs, the creation - runs as blocking work, off the
  // loop; the parent's pipe ends and the exit watch are made on the loop that will drive them.
  private[emile] def createManaged(config: ProcessConfig[?, ?, ?]): Eff[EmileError.Spawn, ProcessState] =
    val group = config.settings.group.getOrElse(defaultGroup)
    val parentDeath = config.settings.parentDeath.getOrElse(defaultParentDeath) match
      case ParentDeath.Signal(signal) => SignalNumber.unwrap(signal)
      case ParentDeath.Survive => 0
    // Before Linux 6.9 an Own group keeps its number through an anchor; under emulation none can be
    // made, and the spawn is refused with ENOTSUP before any child exists.
    val flags = if group != ProcessGroup.Own then 0 else if groupByPidfd then SpawnGroup else SpawnGroup | SpawnAnchor
    Eff.lift(
      LibUVPollingSystem.currentPoller.flatMap { poller =>
        IO.blocking(prepare(config, flags, parentDeath)).flatMap {
          case Left(error) => IO.pure(Left(error))
          case Right((wiring, ids)) =>
            Routing.onOwner(poller)(install(poller, config, wiring, ids, group)).flatMap {
              case Right(state) => IO.pure(Right(state))
              case Left((error, opened)) =>
                // Nothing on the loop holds the child: its pipes close, and it is killed and handed
                // to the keeper to reap.
                opened
                  .foldLeft(IO.unit)((io, s) => io.flatMap(_ => StreamCore.release(s)))
                  .flatMap(_ => IO.blocking(abandon(ids)))
                  .as(Left(error))
            }
        }
      }
    )
  end createManaged

  private def prepare(config: ProcessConfig[?, ?, ?], flags: Int, parentDeath: Int): Either[EmileError.Spawn, (Wiring, Ids)] =
    for
      t <- texts(config)
      w <- wiring(config)
      created <- create(t, w, flags, parentDeath, config.creds) match
                   case Left(error) =>
                     closeParents(w)
                     closeChildren(w)
                     Left(error)
                   case right => right
    yield
      closeChildren(w)
      (w, created)

  private def closeChildren(w: Wiring): Unit = w.pairs.valuesIterator.foreach(p => unistd.close(p.child): Unit)
  private def closeParents(w: Wiring): Unit = w.pairs.valuesIterator.foreach(p => unistd.close(p.parent): Unit)

  // A child nothing on the loop holds: killed, and with its anchor handed to the keeper to reap.
  private def abandon(ids: Ids): Unit =
    ChildNative.emile_child_pidfd_signal(ids.pidfd, posixSignal.SIGKILL): Unit
    keep(ids.pidfd)
    if ids.anchor >= 0 then ChildNative.emile_child_release_anchor(ids.anchor): Unit

  // A child emile created has its keeper slot reserved at its creation, so the hand-off cannot fail.
  private def keep(pidfd: Int): Unit =
    val token = ChildNative.emile_child_keep(pidfd)
    if token <= 0 then throw new IllegalStateException(s"emile: the keeper refused a child it reserved (errno ${-token})") // scalafix:ok DisableSyntax.throw

  private def releaseAnchor(child: ProcessChild): Unit =
    if child.anchor >= 0 then ChildNative.emile_child_release_anchor(child.anchor): Unit

  // On the owner thread: each parent end opened as a uv_pipe, and a uv_poll on the pidfd that records
  // the exit. A failure closes every parent end not yet opened and gives back the pipes it opened,
  // for the caller to release.
  private def install(
    poller: LibUVPoller,
    config: ProcessConfig[?, ?, ?],
    wiring: Wiring,
    ids: Ids,
    group: ProcessGroup
  ): Either[(EmileError.Spawn, List[StreamState]), ProcessState] =
    val opened = scala.collection.mutable.Map.empty[Int, StreamState]
    val failure = wiring.pairs.toList
      .sortBy(_._1)
      .iterator
      .map { (slot, p) =>
        openPipe(poller, p.parent).map(state => opened(slot) = state)
      }
      .collectFirst { case Left(error) => error }
    failure match
      case Some(error) =>
        wiring.pairs.foreach((slot, p) => if !opened.contains(slot) then unistd.close(p.parent): Unit)
        Left((error, opened.values.toList))
      case None =>
        val exit = new ProcessExit
        val child = new ProcessChild(ids.pidfd, group, ids.anchor, ids.anchorPid)
        watch(poller, child, exit) match
          case Left(error) => Left((error, opened.values.toList))
          case Right(handle) =>
            val extras = config.extraFdList.zipWithIndex.collect { case (ExtraFd.Piped(direction), index) =>
              (3 + index) -> new ExtraState(opened(3 + index), direction)
            }.toMap
            Right(
              new ProcessState(
                LiveHandle(poller, handle),
                poller,
                ids.pid,
                config.exitPolicy,
                exit,
                pipeAt(opened, 0),
                pipeAt(opened, 1),
                pipeAt(opened, 2),
                extras,
                opened.toList.sortBy(_._1).map(_._2),
                child
              )
            )
        end match
    end match
  end install

  private def pipeAt(opened: scala.collection.mutable.Map[Int, StreamState], slot: Int): StreamState | Null =
    opened.get(slot).fold[StreamState | Null](null)(identity) // scalafix:ok DisableSyntax.null

  // scalafix:off DisableSyntax
  // On a failure the descriptor is still the caller's to close.
  private def openPipe(poller: LibUVPoller, fd: Int): Either[EmileError.Spawn, StreamState] =
    val handle = stdlib.calloc(1.toCSize, LibUV.uv_handle_size(LibUV.UV_NAMED_PIPE))
    if handle == null then throw new OutOfMemoryError("emile: uv_pipe_t allocation failed")
    val init = LibUV.uv_pipe_init(poller.loop, handle, 0)
    if init != 0 then
      stdlib.free(handle)
      Left(SpawnMapping.fromCode(ErrorCode(init)))
    else
      val rc = LibUV.uv_pipe_open(handle, fd)
      if rc != 0 then
        LibUV.uv_close(handle, Routing.freeHandleCb)
        Left(SpawnMapping.fromCode(ErrorCode(rc)))
      else Right(new StreamState(LiveHandle(poller, handle), Buffers.allocate(StreamCore.DefaultReadSize)))

  private def watch(poller: LibUVPoller, child: ProcessChild, exit: ProcessExit): Either[EmileError.Spawn, Ptr[Byte]] =
    val handle = stdlib.calloc(1.toCSize, LibUV.uv_handle_size(LibUV.UV_POLL))
    if handle == null then throw new OutOfMemoryError("emile: uv_poll_t allocation failed")
    val init = LibUV.uv_poll_init(poller.loop, handle, child.pidfd)
    if init != 0 then
      stdlib.free(handle)
      Left(SpawnMapping.fromCode(ErrorCode(init)))
    else
      Poller.store(poller, handle, new ExitWatch(poller, exit, child))
      val rc = LibUV.uv_poll_start(handle, LibUV.UV_READABLE, exitCb)
      if rc != 0 then
        LibUV.uv_close(handle, Routing.freeHandleCb)
        Left(SpawnMapping.fromCode(ErrorCode(rc)))
      else Right(handle)

  // The exit watch: the pidfd turns readable when the child ends.
  final private class ExitWatch(val poller: LibUVPoller, val exit: ProcessExit, val child: ProcessChild) extends Callback:
    // The status cannot be failed: an exit watch that threw is a defect, raised outside libuv.
    def fault(t: Throwable): Unit = throw new IllegalStateException("emile: a child's exit watch failed", t)

  // The readable pidfd stays readable, so the poll stops at once and the status is read.
  private val exitCb: LibUV.PollCB = (handle: Ptr[Byte], _: CInt, _: CInt) =>
    Poller.enter(handle)(LibUV.uv_poll_stop(handle): Unit) {
      case w: ExitWatch =>
        LibUV.uv_poll_stop(handle): Unit
        readStatus(w)
      case _ => LibUV.uv_poll_stop(handle): Unit
    }

  private val rereadCb: LibUV.TimerCB = (handle: Ptr[Byte]) =>
    Poller.enter(handle)(()) {
      case w: ExitWatch => readStatus(w)
      case _ => ()
    }

  // Reads the status, which reaps the child, and records it. A read of 0 is a pidfd readable before its
  // status: the window between the exit's notification and its record, or a tracer holding the exit. It is
  // read again after 1 ms, doubling to 100 ms.
  private def readStatus(w: ExitWatch): Unit =
    val wstatus = stackalloc[CInt]()
    val rc = ChildNative.emile_child_status(w.child.pidfd, wstatus)
    if rc != 0 then ProcessExit.complete(w.exit, statusOf(rc, !wstatus))
    else
      val timer = w.child.timer.fold(startTimer(w))(t => t)
      LibUV.uv_timer_start(timer, rereadCb, w.child.delayMs.toULong, 0.toULong): Unit
      w.child.delayMs = math.min(w.child.delayMs * 2, 100L)

  private def startTimer(w: ExitWatch): Ptr[Byte] =
    val timer = stdlib.calloc(1.toCSize, LibUV.uv_handle_size(LibUV.UV_TIMER))
    if timer == null then throw new OutOfMemoryError("emile: uv_timer_t allocation failed")
    LibUV.uv_timer_init(w.poller.loop, timer): Unit
    Poller.store(w.poller, timer, w)
    w.child.timer = timer
    timer

  // A non-zero read of emile_child_status: 1 with the status as wait(2) encodes it, or a negated
  // errno, of which ECHILD alone is a child whose status another reaper took and no record kept.
  private[emile] def statusOf(rc: Int, wstatus: Int): ExitStatus =
    if rc > 0 then
      if (wstatus & 0x7f) == 0 then ExitStatus.Exited((wstatus >> 8) & 0xff)
      else ExitStatus.Signaled(SignalNumber.trusted(wstatus & 0x7f))
    else if rc == -posixErrno.ECHILD then ExitStatus.Discarded
    else throw new IllegalStateException(s"emile: a child's status could not be read (errno ${-rc})") // scalafix:ok DisableSyntax.throw

  // On the owning loop, once the watch has closed: the timed re-read cancelled, then the status read a
  // last time where none is recorded, which reaps a child that has exited. A child whose exit is recorded
  // was reaped, and its pidfd is closed; a child still running comes back, for the keeper. Every waiter,
  // then and after, gets Released unless an exit was recorded.
  private def finish(state: ProcessState): Option[Int] =
    val child = state.child
    child.timer.fold(()) { timer =>
      LibUV.uv_close(timer, Routing.freeHandleCb)
      child.timer = null
    }
    val found =
      if state.exit.status.option.isDefined then None
      else
        val wstatus = stackalloc[CInt]()
        val rc = ChildNative.emile_child_status(child.pidfd, wstatus)
        if rc != 0 then Some(statusOf(rc, !wstatus)) else None
    ProcessExit.release(state.exit, found, ExitStatus.Released)
    if state.exit.status.option.isDefined then
      unistd.close(child.pidfd): Unit
      None
    else Some(child.pidfd)
  end finish

  // scalafix:on DisableSyntax

  private[emile] def createDetached(config: ProcessConfig[?, ?, ?]): Eff[EmileError.Spawn, Detached] =
    Eff.lift(
      IO.blocking(
        for
          t <- texts(config)
          w <- wiring(config)
          created <- create(t, w, SpawnSession, 0, config.creds)
        yield Detached.wrap(new DetachedChild(created.pid, ChildNative.emile_child_keep(created.pidfd)))
      )
    )

  /** While held, every child of this process that emile did not create is reaped once it exits, and
    * no child emile created ever is, so their statuses stay emile's to report: for a program that
    * is a pid namespace's first process, or a supervisor that adopts the orphans its workers leave.
    * This process is a subreaper (`PR_SET_CHILD_SUBREAPER`) while it is held, and is put back as it
    * was.
    *
    * What it takes from the program while held: a child the program made by other means than emile
    * is reaped once it exits, its status lost to its maker; and emile holds this process's
    * `SIGCHLD` disposition, so the program's own `SIGCHLD` handler does not run until the release
    * puts it back. Fails with [[EmileError.Spawn.System]] where the kernel refuses the subreaper
    * setting or emile's keeper cannot start.
    */
  def reapOrphans: EffResource[EmileError.Spawn, Unit] =
    for
      deliveries <- fromResource(LibUVPollingSystem.currentSupervisor.toResource.flatMap(_.register(SignalNumber.SIGCHLD)))
      _ <- EffResource.make[EmileError.Spawn, Unit](Eff.lift(IO.blocking(adoptResult(ChildNative.emile_child_adopt(1)))))(_ =>
             IO.blocking(ChildNative.emile_child_adopt(0)).void
           )
      _ <- fromResource(Stream.repeatEval(deliveries.take).evalMap(_ => IO(ChildNative.emile_child_adopted())).compile.drain.background)
    yield ()

  private def fromResource[A](resource: Resource[IO, A]): EffResource[Nothing, A] =
    EffResource.make[Nothing, (A, IO[Unit])](Eff.lift(resource.allocated.map(Right(_))))((_, release) => release).map(_._1)

  private def adoptResult(rc: Int): Either[EmileError.Spawn, Unit] =
    if rc == 0 then Right(()) else Left(EmileError.Spawn.System(ErrorCode(rc)))

  extension [I <: StdioState, O <: StdioState, E <: StdioState](p: Process[I, O, E])
    /** Send `signum` to the child, through its pidfd, which no other process can take. Once the
      * child has exited this fails with [[EmileError.IO.AlreadyClosed]].
      */
    def signal(signum: SignalNumber): Eff[EmileError.IO, Unit] =
      val state = Process.state(p)
      held(state)(IO(signalLeader(state, SignalNumber.unwrap(signum))))

    /** Send `signum` to every process in the child's group, which it leads under
      * [[ProcessGroup.Own]], including those left once the child has ended. Fails with
      * [[EmileError.IO.InvalidArgument]] for a child in this process's own group; with
      * [[EmileError.IO.AlreadyClosed]] once no process is left in the group, or the [[Process]] is
      * released; and before Linux 6.9 with [[EmileError.IO.System]] (`ECHILD`), sending nothing,
      * where another wait in this process took the group's anchor after the child's reaping, so its
      * number may name another group.
      */
    def signalGroup(signum: SignalNumber): Eff[EmileError.IO, Unit] =
      val state = Process.state(p)
      if state.child.group != ProcessGroup.Own then
        Eff.fail(EmileError.IO.InvalidArgument("the child runs in this process's group; it has no group of its own to signal"))
      else held(state)(IO.blocking(signalGroupNow(state, SignalNumber.unwrap(signum), -1L)))
  end extension

  extension (detached: Detached)
    /** Send `signum` to the child. Once the child has exited and been reaped this fails with
      * [[EmileError.IO.AlreadyClosed]], and it never reaches another process that took the pid.
      */
    def signal(signum: SignalNumber): Eff[EmileError.IO, Unit] = signalDetached(detached, SignalNumber.unwrap(signum))

  extension [I <: StdioState, O <: StdioState, E <: StdioState](c: ProcessConfig[I, O, E])
    /** Run the child as `owner` / `group` (via `setuid` / `setgid`); requires the parent to hold
      * the privilege to switch.
      */
    def credentials(owner: Uid, group: Gid): ProcessConfig[I, O, E] =
      ProcessConfig.replace(c)(creds = Some((Uid.unwrap(owner), Gid.unwrap(group))))

    /** Run the child in `group`: [[ProcessGroup.Own]] for a supervisor whose release ends the
      * child's whole group, [[ProcessGroup.Parent]] (the default) for a child that uses this
      * process's terminal.
      */
    def group(group: ProcessGroup): ProcessConfig[I, O, E] =
      ProcessConfig.replace(c)(settings = c.settings.copy(group = Some(group)))

    /** What the child receives when this process dies, however it dies: by default `SIGKILL`. */
    def parentDeath(parentDeath: ParentDeath): ProcessConfig[I, O, E] =
      ProcessConfig.replace(c)(settings = c.settings.copy(parentDeath = Some(parentDeath)))
  end extension

end ProcessPlatform

// emile_child.c. emile_spawn waits until the keeper has created the child, so it is a blocking call.
@extern private object ChildNative:
  @blocking def emile_spawn(request: Ptr[Byte], ids: Ptr[Byte]): CInt = extern
  def emile_child_keep(pidfd: CInt): CLongLong = extern
  def emile_child_signal(token: CLongLong, sig: CInt): CInt = extern
  def emile_child_group_by_pidfd(): CInt = extern
  def emile_child_signal_group(pidfd: CInt, sig: CInt): CInt = extern
  def emile_child_signal_group_anchored(anchor: CInt, pidfd: CInt, pgid: CInt, sig: CInt): CInt = extern
  def emile_child_group_leads(pidfd: CInt, pgid: CInt): CInt = extern
  def emile_child_group_members(pgid: CInt, anchor: CInt, pidfd: CInt, anchorPid: CInt, budgetMs: CLongLong): CInt = extern
  def emile_child_release_anchor(anchor: CInt): CInt = extern
  def emile_child_status(pidfd: CInt, wstatus: Ptr[CInt]): CInt = extern
  def emile_child_pidfd_signal(pidfd: CInt, sig: CInt): CInt = extern
  def emile_child_adopt(on: CInt): CInt = extern
  def emile_child_adopted(): Unit = extern
