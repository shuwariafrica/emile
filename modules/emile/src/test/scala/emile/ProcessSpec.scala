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
import scala.compiletime.testing.typeChecks
import scala.concurrent.duration.*
import scala.scalanative.posix.unistd
import scala.scalanative.unsafe.*
import scala.scalanative.unsigned.*

import boilerplate.Slice
import boilerplate.effect.Eff
import cats.effect.IO
import cats.effect.Resource

import emile.unsafe.LibUV
import emile.unsafe.Routing

final class ProcessSpec extends EmileSuite:

  test("a piped round-trip echoes stdin back through stdout") {
    Process
      .spawn(ProcessConfig(PlatformFixtures.copier.toString, Nil))
      .use { p =>
        p.stdin.write(bytes("hello uv_spawn")) *> p.stdin.close *> readAll(p.stdout)
      }
      .map(out => assertEquals(out, "hello uv_spawn"))
      .absolve
      .timeout(10.seconds)
  }

  test("stdin, stdout, and stderr accessors resolve only on a piped stream") {
    assert(typeChecks("def f(p: Process[StdioState.Piped, StdioState.Piped, StdioState.Piped]) = p.stdin"))
    assert(typeChecks("def f(p: Process[StdioState.Inherited, StdioState.Piped, StdioState.Piped]) = p.stdout"))
    assert(!typeChecks("def f(p: Process[StdioState.Inherited, StdioState.Piped, StdioState.Piped]) = p.stdin"))
    assert(!typeChecks("def f(p: Process[StdioState.Piped, StdioState.Piped, StdioState.Ignored]) = p.stderr"))
  }

  test("spawning a missing executable fails with NotFound") {
    Process
      .spawn(ProcessConfig("/no/such/executable-xyz-12345", Nil))
      .use(_ => Eff.unit)
      .either
      .absolve
      .map {
        case Left(EmileError.Spawn.NotFound) => ()
        case other => fail(s"expected Spawn.NotFound, got: $other")
      }
      .timeout(10.seconds)
  }

  test("spawning a non-executable file fails with PermissionDenied") {
    Process
      .spawn(ProcessConfig("/etc/hostname", Nil))
      .use(_ => Eff.unit)
      .either
      .absolve
      .map {
        case Left(EmileError.Spawn.PermissionDenied) => ()
        case other => fail(s"expected Spawn.PermissionDenied, got: $other")
      }
      .timeout(10.seconds)
  }

  test("a spawn that fails in the child leaves its loop holding what it held before") {
    val missing =
      Process.spawn(ProcessConfig("/no/such/executable-xyz-12345", Nil)).use(_ => Eff.unit).either.absolve
    for
      before <- handlesHeld
      outcomes <- missing.replicateA(8)
      after <- handlesHeld
    yield
      outcomes.foreach {
        case Left(EmileError.Spawn.NotFound) => ()
        case other => fail(s"expected Spawn.NotFound, got: $other")
      }
      assertEquals(after, before)
  }

  test("an empty executable path is rejected before libuv with InvalidArgument") {
    Process
      .spawn(ProcessConfig("", Nil))
      .use(_ => Eff.unit)
      .either
      .absolve
      .map {
        case Left(EmileError.Spawn.InvalidArgument(_)) => ()
        case other => fail(s"expected Spawn.InvalidArgument, got: $other")
      }
      .timeout(10.seconds)
  }

  test("a normal exit reports Exited with its code") {
    Process
      .spawn(silent(ProcessConfig(PlatformFixtures.shell.toString, List("-c", "exit 7"))))
      .use(p => p.status)
      .map(status => assert(PlatformFixtures.exitedWith(status, 7), s"expected an ordinary exit with code 7, got: $status"))
      .absolve
      .timeout(10.seconds)
  }

  test("killing an already-reaped child yields AlreadyClosed") {
    Process
      .spawn(silent(ProcessConfig(PlatformFixtures.shell.toString, List("-c", "exit 0"))))
      .use { p =>
        p.status *> p.kill.either.absolve.map {
          case Left(EmileError.IO.AlreadyClosed) => ()
          case other => fail(s"expected IO.AlreadyClosed, got: $other")
        }
      }
      .absolve
      .timeout(10.seconds)
  }

  test("an inherited close-on-exec descriptor is handed to the child as fd 3") {
    pipeResource.use { (readFd, writeFd) =>
      Process
        .spawn(
          ProcessConfig(PlatformFixtures.shell.toString, List("-c", "cat <&3")).ignoreStdin.ignoreStderr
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

  test("a piped extra descriptor round-trips through extraInput") {
    Process
      .spawn(
        ProcessConfig(PlatformFixtures.shell.toString, List("-c", "cat <&3")).ignoreStdin.ignoreStderr
          .extraFds(List(ExtraFd.Piped(PipeDirection.Read)))
      )
      .use { p =>
        val input = p.extraInput(3).getOrElse(fail("extra descriptor 3 has no parent write end"))
        input.write(bytes("PIPED_FD3")) *> input.close *> readAll(p.stdout)
      }
      .map(out => assertEquals(out, "PIPED_FD3"))
      .absolve
      .timeout(10.seconds)
  }

  test("Env.Extend merges the parent environment with the overrides") {
    Process
      .spawn(
        silentIn(
          ProcessConfig(PlatformFixtures.shell.toString, List("-c", "printf %s \"$EMILE_TEST_VAR\"; [ -n \"$PATH\" ] && printf :pathset"))
        )
          .env(Env.Extend(Map("EMILE_TEST_VAR" -> "merged")))
      )
      .use(p => readAll(p.stdout))
      .map(out => assertEquals(out, "merged:pathset"))
      .absolve
      .timeout(10.seconds)
  }

  test("cwd runs the child in the given working directory") {
    Process
      .spawn(silentIn(ProcessConfig(PlatformFixtures.shell.toString, List("-c", "pwd"))).cwd(Path.of("/tmp")))
      .use(p => readAll(p.stdout).map(_.trim))
      .map(out => assertEquals(out, "/tmp"))
      .absolve
      .timeout(10.seconds)
  }

  test("kill terminates a child that ignores every catchable signal") {
    Process
      .spawn(silent(ProcessConfig(PlatformFixtures.shell.toString, List("-c", "trap '' TERM INT; sleep 30")).onExit(OnExit.Await)))
      .use(p => p.kill *> p.status)
      .absolve
      .map(status => assert(PlatformFixtures.wasKilled(status), s"expected the platform's killed status, got: $status"))
      .timeout(15.seconds)
  }

  test("a detached child outlives the loop reference and is killable by pid") {
    Process
      .spawnDetached(ProcessConfig(PlatformFixtures.sleeper.toString, List("30")).ignoreStdin.ignoreStdout.ignoreStderr)
      .flatMap { detached =>
        for
          _ <- IO(assert(LibUV.uv_kill(Pid.unwrap(detached.pid), 0) == 0, "detached child is alive"))
          _ <- detached.kill.absolve
          _ <- IO.sleep(300.millis)
        yield assert(LibUV.uv_kill(Pid.unwrap(detached.pid), 0) < 0, "detached child died on the by-pid kill")
      }
      .absolve
      .timeout(15.seconds)
  }

  test("spawnDetached rejects a piped standard stream with InvalidArgument") {
    Process
      .spawnDetached(ProcessConfig(PlatformFixtures.sleeper.toString, List("30")))
      .either
      .absolve
      .map {
        case Left(EmileError.Spawn.InvalidArgument(_)) => ()
        case other => fail(s"expected Spawn.InvalidArgument, got: $other")
      }
      .timeout(10.seconds)
  }

  // Reads a piped output fully as a UTF-8 string, ending at the child's stream close.
  private def readAll(output: ProcessOutput): Eff[EmileError.IO, String] =
    output.reads.compile.toList.map(chunk => new String(chunk.toArray, "UTF-8"))

  private def bytes(s: String): Slice =
    val array = s.getBytes("UTF-8")
    Slice.of(array, 0, array.length)

  // A child whose three standard streams are all ignored - for exit-status and signalling rows that
  // never touch stdio.
  private def silent[I <: StdioState, O <: StdioState, E <: StdioState](
    config: ProcessConfig[I, O, E]
  ): ProcessConfig[StdioState.Ignored, StdioState.Ignored, StdioState.Ignored] =
    config.ignoreStdin.ignoreStdout.ignoreStderr

  // As silent, but leaving stdout piped (the entry point pipes it) - for rows that read the child.
  private def silentIn[I <: StdioState, O <: StdioState, E <: StdioState](
    config: ProcessConfig[I, O, E]
  ): ProcessConfig[StdioState.Ignored, O, StdioState.Ignored] =
    config.ignoreStdin.ignoreStderr

  // A close-on-exec pipe for the InheritFd row, both ends closed on release (a double close is EBADF,
  // which the helper swallows).
  private def pipeResource: Resource[IO, (Int, Int)] =
    Resource.make(IO(openCloexecPipe()))((readFd, writeFd) => IO { closeFd(readFd); closeFd(writeFd) })

  // FFI: raw pipe, write, and close over native descriptors.
  // scalafix:off DisableSyntax

  // O_CLOEXEC on Linux - so only the descriptor uv_spawn explicitly wires reaches the child.
  private inline val O_CLOEXEC = 0x80000

  private def openCloexecPipe(): (Int, Int) =
    val fds = stackalloc[CInt](2)
    if CPosix.pipe2(fds, O_CLOEXEC) != 0 then throw new RuntimeException("pipe2 failed")
    (fds(0), fds(1))

  private def writeString(fd: Int, payload: String): Unit = Zone.acquire { implicit z =>
    val array = payload.getBytes("UTF-8")
    val buffer = z.alloc(array.length.toCSize).asInstanceOf[Ptr[Byte]]
    var i = 0
    while i < array.length do
      buffer(i) = array(i)
      i += 1
    unistd.write(fd, buffer, array.length.toCSize): Unit
  }

  private def closeFd(fd: Int): Unit = unistd.close(fd): Unit

  // Every handle on every worker's loop, each loop walked on its own thread.
  private def handlesHeld: IO[Int] =
    LibUVPollingSystem.allPollers.flatMap(
      _.foldLeft(IO.pure(0))((total, poller) => total.flatMap(sum => Routing.onOwner(poller)(handles(poller.loop) + sum)))
    )

  private def handles(loop: Ptr[Byte]): Int =
    val count = stackalloc[CInt]()
    !count = 0
    LibUV.uv_walk(loop, ProcessSpec.countCb, count.asInstanceOf[Ptr[Byte]])
    !count

  // scalafix:on DisableSyntax

end ProcessSpec

private object ProcessSpec:
  // scalafix:off DisableSyntax
  val countCb: LibUV.WalkCB = (_: Ptr[Byte], arg: Ptr[Byte]) =>
    val count = arg.asInstanceOf[Ptr[CInt]]
    !count = !count + 1
  // scalafix:on DisableSyntax

// pipe2 is not in scala-native's POSIX bindings; declared locally to create the close-on-exec pipe.
@extern
private object CPosix:
  def pipe2(fds: Ptr[CInt], flags: CInt): CInt = extern
