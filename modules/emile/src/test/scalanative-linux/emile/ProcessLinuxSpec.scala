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

import java.nio.file.Files
import java.nio.file.Path
import scala.concurrent.duration.*
import scala.scalanative.libc.signal as libcSignal
import scala.scalanative.libc.stdlib
import scala.scalanative.posix.errno.ECHILD
import scala.scalanative.posix.signal as posixSignal
import scala.scalanative.posix.unistd
import scala.scalanative.unsafe.*
import scala.scalanative.unsigned.*

import boilerplate.effect.Eff
import cats.effect.IO
import cats.effect.Resource
import cats.syntax.all.*

import emile.unsafe.SignalDisposition

// The subprocess surface that is this platform's own: sending an arbitrary signal to a child, the
// terminate-then-force release ladder those signals build, and reading a child's exit whatever this
// process does with SIGCHLD. What every platform does the same way is in ProcessSpec.
final class ProcessLinuxSpec extends EmileSuite:

  // Each child that ignores SIGTERM says so on stdout once its trap is set, and the row waits for it: a
  // release that came first would end the child by SIGTERM, and the rule would go unexercised.
  test("TermThenKill escalates to SIGKILL against a child that ignores SIGTERM") {
    Process
      .spawn(ignoring("sleep 30").onExit(OnExit.TermThenKill(300.millis)))
      .use(p => ready(p) *> IO { assert(posixSignal.kill(Pid.unwrap(p.pid), 0) == 0, "child is alive during use"); p.pid })
      .flatMap(pid => IO(assert(posixSignal.kill(Pid.unwrap(pid), 0) < 0, "child was reaped after release")))
      .absolve
      .timeout(15.seconds)
  }

  test("a signalled exit reports Signaled with the terminating signal") {
    Process
      .spawn(silent(ProcessConfig("/bin/sleep", List("30"))))
      .use(p => p.signal(SignalNumber.SIGTERM) *> p.status)
      .map(status => assertEquals(status, ExitStatus.Signaled(SignalNumber.SIGTERM)))
      .absolve
      .timeout(10.seconds)
  }

  test("signalling an already-reaped child yields AlreadyClosed") {
    Process
      .spawn(silent(ProcessConfig("/bin/sh", List("-c", "exit 0"))))
      .use { p =>
        p.status *> p.signal(SignalNumber.SIGTERM).either.absolve.map {
          case Left(EmileError.IO.AlreadyClosed) => ()
          case other => fail(s"expected IO.AlreadyClosed, got: $other")
        }
      }
      .absolve
      .timeout(10.seconds)
  }

  // A child's exit is read from its pidfd, so a program's own SIGCHLD watch and emile's read both see it.
  test("a user SIGCHLD watch coexists with exit reaping") {
    val userWatch: Eff[EmileError.Spawn | EmileError.IO, Unit] =
      Signal.watch(SignalNumber.SIGCHLD).take(1).compile.drain
    val childRun: Eff[EmileError.Spawn | EmileError.IO, ExitStatus] =
      Process
        .spawn(silent(ProcessConfig("/bin/sh", List("-c", "sleep 1; exit 0"))))
        .use(p => p.status)
    childRun
      .both(userWatch)
      .map((status, _) => assertEquals(status, ExitStatus.Exited(0)))
      .absolve
      .timeout(15.seconds)
  }

  test("an inherited close-on-exec descriptor is handed to the child as fd 3") {
    pipeResource.use { (readFd, writeFd) =>
      Process
        .spawn(
          ProcessConfig("/bin/sh", List("-c", "cat <&3")).ignoreStdin.ignoreStderr
            .extraFds(List(ExtraFd.InheritFd(readFd)))
        )
        .use { p =>
          IO(writeString(writeFd, "FD3_PAYLOAD_ABC")) *>
            IO(closeFd(writeFd)) *>
            readAll(p.stdout)
        }
        .map(out => assertEquals(out, "FD3_PAYLOAD_ABC"))
        .absolve
        .timeout(10.seconds)
    }
  }
  // Under Own the release's signals go to the child's group, so they reach a process the child
  // started; under Parent they would reach the child alone.
  test("a child in a group of its own takes its descendants with it at release") {
    Process
      .spawn(
        ProcessConfig("/bin/sh", List("-c", "sleep 30 & echo $!; wait")).ignoreStdin.ignoreStderr
          .group(ProcessGroup.Own)
          .onExit(OnExit.Term(2.seconds))
      )
      .use(p => p.stdout.read(s => Eff.succeed(new String(s.toArray, "UTF-8").trim)))
      .absolve
      .flatMap(descendant => untilGone(descendant.getOrElse(fail("the child printed no pid")).toInt, 200))
      .timeout(15.seconds)
  }

  // signalGroup reaches the child's whole group, so a process the child started takes the signal while
  // the Process is still in use.
  test("signalGroup reaches a process an Own child started") {
    Process
      .spawn(ProcessConfig("/bin/sh", List("-c", "sleep 30 & echo $!; wait")).ignoreStdin.ignoreStderr.group(ProcessGroup.Own))
      .use(p =>
        p.stdout
          .read(s => Eff.succeed(new String(s.toArray, "UTF-8").trim))
          .flatMap(descendant => p.signalGroup(SignalNumber.SIGKILL).map(_ => descendant))
          .absolve
          .flatMap(descendant => untilGone(descendant.getOrElse(fail("the child printed no pid")).toInt, 200))
      )
      .absolve
      .timeout(15.seconds)
  }

  // A child in this process's group has no group of its own: signalGroup is refused rather than sent to
  // this process's group. SIGCONT harms nothing should a mutant send it.
  test("signalGroup is refused for a child in this process's group") {
    Process
      .spawn(silent(ProcessConfig("/bin/sleep", List("30"))))
      .use(p =>
        p.signalGroup(SignalNumber.SIGCONT).either.absolve.map {
          case Left(EmileError.IO.InvalidArgument(_)) => ()
          case other => fail(s"expected IO.InvalidArgument, got: $other")
        }
      )
      .absolve
      .timeout(10.seconds)
  }

  test("a child that outlives Term's grace is reaped when it exits") {
    Process
      .spawn(ignoring("sleep 0.3").onExit(OnExit.Term(50.millis)))
      .use(p => ready(p).as(Pid.unwrap(p.pid)))
      .absolve
      .flatMap(pid => untilGone(pid, 300))
      .timeout(15.seconds)
  }

  test("spawnDetached refuses a process group or a parent-death signal") {
    val sleeper = ProcessConfig("/bin/sleep", List("30")).ignoreStdin.ignoreStdout.ignoreStderr
    List(sleeper.group(ProcessGroup.Own), sleeper.parentDeath(ParentDeath.Survive))
      .traverse(config => Process.spawnDetached(config).either.absolve)
      .map(_.zipWithIndex.foreach {
        case (Left(EmileError.Spawn.InvalidArgument(_)), _) => ()
        case (other, i) => fail(s"config $i: expected Spawn.InvalidArgument, got: $other")
      })
      .timeout(10.seconds)
  }

  // Nothing names a child by its number after its exit, so its status is read and it is reaped there.
  test("a child is reaped as its status is read, before its release") {
    Process
      .spawn(silent(ProcessConfig("/bin/sh", List("-c", "exit 3"))))
      .use(p => p.status.flatMap(status => IO((status, Pid.unwrap(p.pid)))).flatMap((status, pid) => untilGone(pid, 0).as(status)))
      .absolve
      .map(status => assertEquals(status, ExitStatus.Exited(3)))
      .timeout(10.seconds)
  }

  // The child outlives Term's grace, so its release hands it to the keeper before its exit is recorded.
  test("a status pending at the release, and one asked after it, is Released") {
    Process
      .spawn(ignoring("sleep 1").onExit(OnExit.Term(50.millis)))
      .absolve
      .allocated
      .flatMap { (p, release) =>
        for
          _ <- ready(p)
          pending <- p.status.absolve.start
          _ <- release
          before <- pending.joinWithNever.map(Some(_)).timeoutTo(3.seconds, IO.pure(None))
          after <- p.status.absolve
        yield
          assertEquals(before, Some(ExitStatus.Released))
          assertEquals(after, ExitStatus.Released)
      }
      .timeout(10.seconds)
  }

  // The leader takes SIGTERM and exits at once; a member started first ignores it. Its grace is the
  // group's, so the member gets SIGKILL at the grace's end rather than outliving the release. The grace
  // is long enough for the leader to exit within it on a loaded host: a leader still running at its end
  // is killed with its group, which this row does not hold.
  test("TermThenKill's grace awaits an Own child's group, and SIGKILL reaches a member that outlives it") {
    Process
      .spawn(
        ProcessConfig("/bin/sh", List("-c", "sh -c 'trap \"\" TERM; echo $$; exec sleep 30' & wait")).ignoreStdin.ignoreStderr
          .group(ProcessGroup.Own)
          .onExit(OnExit.TermThenKill(3.seconds))
      )
      .use(p => p.stdout.read(s => Eff.succeed(new String(s.toArray, "UTF-8").trim)))
      .absolve
      .flatMap(member => untilGone(member.getOrElse(fail("the child printed no pid")).toInt, 50))
      .timeout(15.seconds)
  }

  // A member that exits on its own soon after the leader ends the group's wait long before the grace. The
  // member is orphaned when the leader exits and leaves the group only once reaped, so this process reaps
  // orphans itself: a container's first process may reap none.
  test("an Own child's release ends once its group has emptied, not at the grace's end") {
    Process.reapOrphans
      .use(_ =>
        Process
          .spawn(silent(ProcessConfig("/bin/sh", List("-c", "sleep 0.2 &"))).group(ProcessGroup.Own).onExit(OnExit.TermThenKill(10.seconds)))
          .use(_ => IO.unit)
          .absolve
          .timed
      )
      .absolve
      .map((took, _) => assert(took < 5.seconds, s"the release took $took"))
      .timeout(15.seconds)
  }

  test("a use of a Process's descriptors in flight holds its release, and one after it finds it released") {
    Process
      .spawn(silent(ProcessConfig("/bin/sleep", List("30"))).onExit(OnExit.Kill))
      .absolve
      .allocated
      .flatMap { (p, release) =>
        val state = Process.state(p)
        for
          order <- IO.ref(Vector.empty[String])
          use <- ProcessPlatform.hold(state)(IO.sleep(300.millis) *> order.update(_ :+ "use ends")).start
          _ <- IO.sleep(50.millis)
          _ <- release *> order.update(_ :+ "released")
          _ <- use.joinWithNever
          late <- ProcessPlatform.hold(state)(IO.unit)
          seen <- order.get
        yield
          assertEquals(seen, Vector("use ends", "released"))
          assertEquals(late, None)
      }
      .timeout(10.seconds)
  }

  // The orphan is the child's own child; its parent exits at once, so it becomes this process's while
  // reapOrphans makes this process a subreaper, and is reaped at its exit. The emile child's status stays
  // emile's.
  test("reapOrphans adopts an orphan as a subreaper and reaps it, and keeps emile's own child's status") {
    Process.reapOrphans
      .use(_ =>
        Process
          .spawn(ProcessConfig("/bin/sh", List("-c", "sleep 0.5 & echo $!")).ignoreStdin.ignoreStderr)
          .use(p => p.stdout.read(s => Eff.succeed(new String(s.toArray, "UTF-8").trim)).product(p.status))
          .absolve
          .flatMap { (orphan, status) =>
            val pid = orphan.getOrElse(fail("the child printed no pid")).toInt
            IO.sleep(100.millis) *> IO(assertEquals(parentOf(Files.readString(Path.of(s"/proc/$pid/stat"))), unistd.getpid())) *>
              untilReaped(pid, 300) *> IO(assertEquals(status, ExitStatus.Exited(0)))
          }
      )
      .absolve
      .timeout(15.seconds)
  }

  // A host that ignores SIGCHLD or sets SA_NOCLDWAIT has the kernel reap a child at its exit, before
  // emile reads it; the status still comes from the kernel's record for the child's pidfd.
  test("a child's status is its exit code under a host that ignores SIGCHLD") {
    underHost(1)(exitSeven)
  }

  test("a child's status is its exit code under a host that sets SA_NOCLDWAIT") {
    underHost(2)(exitSeven)
  }

  test("a status another reaper took with no exit record kept is Discarded, and completes every waiter") {
    assertEquals(ProcessPlatform.statusOf(1, 7 << 8), ExitStatus.Exited(7))
    assertEquals(ProcessPlatform.statusOf(1, 15), ExitStatus.Signaled(SignalNumber.SIGTERM))
    val discarded = ProcessPlatform.statusOf(-ECHILD, 0)
    assertEquals(discarded, ExitStatus.Discarded)
    val exit = new ProcessExit
    val seen = new java.util.concurrent.atomic.AtomicInteger(0)
    exit.waiters = List(
      s => if s == ExitStatus.Discarded then seen.incrementAndGet(): Unit,
      s => if s == ExitStatus.Discarded then seen.incrementAndGet(): Unit
    )
    ProcessExit.complete(exit, discarded)
    assertEquals(seen.get(), 2, "a waiter was left waiting")
  }

  test("a missing working directory fails at its step, not as a missing program") {
    Process
      .spawn(silent(ProcessConfig("/bin/true", Nil).cwd(Path.of("/emile-no-such-directory"))))
      .use(_ => Eff.succeed(()))
      .either
      .absolve
      .map {
        case Left(EmileError.Spawn.Setup(SpawnStep.WorkingDirectory, code)) => assertEquals(code, ErrorCode.ENOENT)
        case other => fail(s"expected the working directory's ENOENT, got: $other")
      }
      .timeout(10.seconds)
  }

  test("a change of identity the kernel refuses fails at its step, not as a forbidden program") {
    assume(unistd.geteuid() != 0.toUInt, "root may take any identity")
    Process
      .spawn(silent(ProcessConfig("/bin/true", Nil).credentials(Uid(0L), Gid(0L))))
      .use(_ => Eff.succeed(()))
      .either
      .absolve
      .map {
        case Left(EmileError.Spawn.Setup(SpawnStep.Credentials, code)) => assertEquals(code, ErrorCode.EPERM)
        case other => fail(s"expected the credentials' EPERM, got: $other")
      }
      .timeout(10.seconds)
  }

  // An exec keeps an ignored signal ignored, so only the child's own reset brings a real-time signal
  // this process ignores back to its default; the shell's grep reads the mask it inherited.
  test("a real-time signal this process ignores reaches the child at its default") {
    val signum = 45
    ignored(signum)
      .use(_ =>
        for
          own <- IO.blocking(ignoredMask(Files.readString(Path.of("/proc/self/status"))))
          child <- Process
                     .spawn(ProcessConfig("/bin/sh", List("-c", "cat /proc/self/status")).ignoreStdin.ignoreStderr)
                     .use(p => readAll(p.stdout))
                     .absolve
        yield
          assertEquals((own >>> (signum - 1)) & 1L, 1L, "this process does not ignore the signal")
          assertEquals((ignoredMask(child) >>> (signum - 1)) & 1L, 0L, s"signal $signum reached the child ignored")
      )
      .timeout(10.seconds)
  }

  // The SigIgn mask a /proc status lists.
  private def ignoredMask(status: String): Long =
    status.linesIterator
      .find(_.startsWith("SigIgn:"))
      .fold(fail("no SigIgn line"))(line => java.lang.Long.parseUnsignedLong(line.drop(7).trim, 16))

  // `signum` ignored by this process for the resource's life, its disposition restored after.
  private def ignored(signum: Int): Resource[IO, Unit] =
    Resource
      .make(IO {
        val slot = stdlib.malloc(SignalDisposition.slotBytes.toCSize)
        SignalDisposition.capture(signum, slot)
        libcSignal.signal(signum, libcSignal.SIG_IGN): Unit
        slot
      })(slot =>
        IO {
          SignalDisposition.restore(signum, slot)
          stdlib.free(slot)
        }
      )
      .void

  private def exitSeven: IO[Unit] =
    Process
      .spawn(silent(ProcessConfig("/bin/sh", List("-c", "exit 7"))))
      .use(_.status)
      .absolve
      .map(status => assertEquals(status, ExitStatus.Exited(7)))
      .timeout(10.seconds)

  private def underHost[A](mode: Int)(body: IO[A]): IO[A] =
    Resource
      .make(IO(assertEquals(SignalTest.emile_signal_test_host(mode), 0)))(_ => IO(SignalTest.emile_signal_test_host_restore(): Unit))
      .use(_ => body)

  // Waits for `pid` to be gone - no process, or one ended and waiting to be reaped by a parent other
  // than this process (a container's first process may reap nothing) - checking every 10 ms.
  private def untilGone(pid: Int, left: Int): IO[Unit] =
    IO(Files.readString(Path.of(s"/proc/$pid/stat"))).attempt.flatMap {
      case Left(_) => IO.unit
      case Right(stat) if stat.substring(stat.lastIndexOf(')') + 2).startsWith("Z") && parentOf(stat) != unistd.getpid() => IO.unit
      case Right(_) if left > 0 => IO.sleep(10.millis) *> untilGone(pid, left - 1)
      case Right(stat) => IO(fail(s"process $pid is still there: $stat"))
    }

  // Waits for `pid` to be gone altogether: reaped, not a zombie of any parent.
  private def untilReaped(pid: Int, left: Int): IO[Unit] =
    IO(Files.exists(Path.of(s"/proc/$pid"))).flatMap {
      case false => IO.unit
      case true if left > 0 => IO.sleep(10.millis) *> untilReaped(pid, left - 1)
      case true => IO(fail(s"process $pid was not reaped"))
    }

  private def parentOf(stat: String): Int = stat.substring(stat.lastIndexOf(')') + 4).takeWhile(_ != ' ').toInt

  private def readAll(output: ProcessOutput): Eff[EmileError.IO, String] =
    output.reads.compile.toList.map(chunk => new String(chunk.toArray, "UTF-8"))

  // A close-on-exec pipe, so only the descriptor the spawn wires reaches the child; both ends are
  // closed on release (a double close is EBADF, which is ignored).
  private def pipeResource: Resource[IO, (Int, Int)] =
    Resource.make(IO {
      val fds = stackalloc[CInt](2)
      assertEquals(Pipe2.pipe2(fds, Pipe2Flags.O_CLOEXEC), 0)
      (fds(0), fds(1))
    })((readFd, writeFd) => IO { closeFd(readFd); closeFd(writeFd) })

  private def writeString(fd: Int, payload: String): Unit =
    val array = payload.getBytes("UTF-8")
    assertEquals(unistd.write(fd, array.at(0), array.length.toCSize).toInt, array.length)

  private def closeFd(fd: Int): Unit = unistd.close(fd): Unit

  // A shell that ignores SIGTERM and prints a line once its trap is set, then runs `command`.
  private def ignoring(command: String): ProcessConfig[StdioState.Ignored, StdioState.Piped, StdioState.Ignored] =
    ProcessConfig("/bin/sh", List("-c", s"trap '' TERM; echo ready; $command")).ignoreStdin.ignoreStderr

  // Completes once the child has printed its first output.
  private def ready(p: Process[StdioState.Ignored, StdioState.Piped, StdioState.Ignored]): IO[Unit] =
    p.stdout.read(_ => Eff.succeed(())).absolve.void

  private def silent[I <: StdioState, O <: StdioState, E <: StdioState](
    config: ProcessConfig[I, O, E]
  ): ProcessConfig[StdioState.Ignored, StdioState.Ignored, StdioState.Ignored] =
    config.ignoreStdin.ignoreStdout.ignoreStderr

end ProcessLinuxSpec

// pipe2 is not in scala-native's POSIX bindings.
@extern
private object Pipe2:
  def pipe2(fds: Ptr[CInt], flags: CInt): CInt = extern

private object Pipe2Flags:
  inline val O_CLOEXEC = 0x80000
