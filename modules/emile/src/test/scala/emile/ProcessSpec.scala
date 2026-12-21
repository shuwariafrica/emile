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
import scala.compiletime.testing.typeCheckErrors
import scala.concurrent.duration.*
import scala.scalanative.unsafe.*

import boilerplate.Read
import boilerplate.Slice
import boilerplate.effect.Eff
import cats.effect.IO
import cats.effect.Resource
import cats.syntax.all.*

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
    assertEquals(
      typeCheckErrors("def f(p: Process[StdioState.Piped, StdioState.Piped, StdioState.Piped]) = (p.stdin, p.stdout, p.stderr)"),
      Nil
    )
    val stdin = typeCheckErrors("def f(p: Process[StdioState.Inherited, StdioState.Piped, StdioState.Piped]) = p.stdin")
    val stderr = typeCheckErrors("def f(p: Process[StdioState.Piped, StdioState.Piped, StdioState.Ignored]) = p.stderr")
    assert(stdin.exists(_.message.contains("stdin")), s"stdin on an inherited stream: ${stdin.map(_.message)}")
    assert(stderr.exists(_.message.contains("stderr")), s"stderr on an ignored stream: ${stderr.map(_.message)}")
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
    Resource
      .make(IO(Files.createTempFile("emile-processspec", ".txt")))(file => IO(Files.deleteIfExists(file): Unit))
      .use(file => Process.spawn(ProcessConfig(file.toString, Nil)).use(_ => Eff.unit).either.absolve)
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

  test("an executable, argument, environment entry or directory holding U+0000 or a lone surrogate is refused") {
    val refused = List(
      ProcessConfig(s"${PlatformFixtures.shell}\u0000x", Nil),
      ProcessConfig(PlatformFixtures.shell.toString, List("-c", "true\u0000x")),
      ProcessConfig(PlatformFixtures.shell.toString, List("-c", "true\ud800")),
      ProcessConfig(PlatformFixtures.shell.toString, List("-c", "true")).env(Env.Replace(Map("A" -> "b\u0000c"))),
      ProcessConfig(PlatformFixtures.shell.toString, List("-c", "true")).cwd(Path.of("/\u0000x"))
    )
    refused
      .traverse(config => Process.spawn(silent(config)).use(_ => Eff.unit).either.absolve)
      .map(_.zipWithIndex.foreach {
        case (Left(EmileError.Spawn.InvalidArgument(_)), _) => ()
        case (other, i) => fail(s"config $i: expected Spawn.InvalidArgument, got: $other")
      })
      .timeout(10.seconds)
  }

  // A child reads an entry's name up to its first `=`, so these would reach it as other variables.
  test("an environment name that is empty or holds = is refused") {
    val shell = ProcessConfig(PlatformFixtures.shell.toString, List("-c", "true"))
    List(shell.env(Env.Replace(Map("PATH=/x:" -> "v"))), shell.env(Env.Extend(Map("" -> "v"))))
      .traverse(config => Process.spawn(silent(config)).use(_ => Eff.unit).either.absolve)
      .map(_.zipWithIndex.foreach {
        case (Left(EmileError.Spawn.InvalidArgument(_)), _) => ()
        case (other, i) => fail(s"config $i: expected Spawn.InvalidArgument, got: $other")
      })
      .timeout(10.seconds)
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
    Resource
      .make(IO(Files.createTempDirectory("emile-processspec")))(dir => IO(Files.deleteIfExists(dir): Unit))
      .use(dir =>
        Process
          .spawn(silentIn(ProcessConfig(PlatformFixtures.shell.toString, List("-c", "pwd -P"))).cwd(dir))
          .use(p => readAll(p.stdout).map(_.trim))
          .absolve
          .map(out => assertEquals(out, dir.toRealPath().toString))
      )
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

  // The keeper names the child by its pidfd, so once it has reaped the child no signal can reach a
  // process that has since taken the pid.
  test("a detached child takes kill until the keeper reaps it, then answers AlreadyClosed") {
    def untilClosed(detached: Detached, left: Int): IO[Unit] =
      detached.kill.either.absolve.flatMap {
        case Left(EmileError.IO.AlreadyClosed) => IO.unit
        case Right(()) if left > 0 => IO.sleep(10.millis) *> untilClosed(detached, left - 1)
        case other => IO(fail(s"expected AlreadyClosed once reaped, got: $other"))
      }
    Process
      .spawnDetached(ProcessConfig(PlatformFixtures.sleeper.toString, List("30")).ignoreStdin.ignoreStdout.ignoreStderr)
      .absolve
      .flatMap(detached => detached.kill.absolve *> untilClosed(detached, 500))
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

  private def bytes(s: String): Slice[Read] =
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

  // Every handle on every worker's loop, each loop walked on its own thread.
  private def handlesHeld: IO[Int] =
    LibUVPollingSystem.allPollers.flatMap(
      _.foldLeft(IO.pure(0))((total, poller) => total.flatMap(sum => Routing.onOwner(poller)(handles(poller.loop) + sum)))
    )

  // scalafix:off DisableSyntax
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
