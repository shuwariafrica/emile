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

import boilerplate.effect.Eff
import cats.effect.IO

import emile.unsafe.LibUV

// The subprocess surface that is this platform's own: sending an arbitrary signal to a managed or a
// detached child, the terminate-then-force release ladder those signals build, and coexisting with
// an application's own SIGCHLD watch, which is the signal the reaper itself rides on. What every
// platform does the same way is in ProcessSpec.
final class ProcessLinuxSpec extends EmileSuite:

  test("TermThenKill escalates to SIGKILL against a child that ignores SIGTERM") {
    Process
      .spawn(silent(ProcessConfig("/bin/sh", List("-c", "trap '' TERM; sleep 30")).onExit(OnExit.TermThenKill(300.millis))))
      .use(p => IO { assert(LibUV.uv_kill(Pid.unwrap(p.pid), 0) == 0, "child is alive during use"); p.pid })
      .flatMap(pid => IO(assert(LibUV.uv_kill(Pid.unwrap(pid), 0) < 0, "child was reaped after release")))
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

  test("a detached child takes a signal by pid") {
    Process
      .spawnDetached(ProcessConfig("/bin/sleep", List("30")).ignoreStdin.ignoreStdout.ignoreStderr)
      .flatMap { detached =>
        for
          _ <- IO(assert(LibUV.uv_kill(Pid.unwrap(detached.pid), 0) == 0, "detached child is alive"))
          _ <- detached.signal(SignalNumber.SIGTERM).absolve
          _ <- IO.sleep(300.millis)
        yield assert(LibUV.uv_kill(Pid.unwrap(detached.pid), 0) < 0, "detached child died on the by-pid signal")
      }
      .absolve
      .timeout(15.seconds)
  }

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

  private def silent[I <: StdioState, O <: StdioState, E <: StdioState](
    config: ProcessConfig[I, O, E]
  ): ProcessConfig[StdioState.Ignored, StdioState.Ignored, StdioState.Ignored] =
    config.ignoreStdin.ignoreStdout.ignoreStderr

end ProcessLinuxSpec
