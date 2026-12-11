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

// What a platform's test directory owes the shared suites: the values a common behaviour needs but
// cannot name portably. A shared suite takes every platform value from here, so a behaviour that is
// the same everywhere is written once; a behaviour that differs lives in a suite beside this file.
object PlatformFixtures:

  // An address a test may bind and connect within its own temporary directory.
  def ipcAddress(dir: Path, name: String): IPCAddress =
    IPCAddress.Path(dir.resolve(s"$name.sock").toString)

  // The shell a row drives a small script through.
  val shell: Path = Path.of("/bin/sh")

  // A program that sleeps for the number of seconds it is given.
  val sleeper: Path = Path.of("/bin/sleep")

  // A program that copies its standard input to its standard output.
  val copier: Path = Path.of("/bin/cat")

  // The ordinary termination signal, which a test may send to itself and watch for.
  val termination: CatchableSignal = SignalNumber.SIGTERM

  // A signal a test may raise at its own process without ending it - its default disposition
  // ignores it.
  val raisable: CatchableSignal = SignalNumber.SIGCHLD

  // A catchable signal no other suite watches, for a test that swaps its disposition and asserts
  // what was restored.
  val spare: CatchableSignal = SignalNumber.SIGUSR1

  // The signals that reach a process but never a handler.
  val uncatchable: List[SignalNumber] = List(SignalNumber.SIGKILL, SignalNumber.SIGSTOP)

  // The ioctl request that sets a terminal's window size (TIOCSWINSZ).
  val setWindowSize: Int = 0x5414

  // Whether `status` is an ordinary exit carrying `code`.
  def exitedWith(status: ExitStatus, code: Int): Boolean = status == ExitStatus.Exited(code)

  // Whether `status` is how this platform reports a child that Process.kill ended.
  def wasKilled(status: ExitStatus): Boolean = status == ExitStatus.Signaled(SignalNumber.SIGKILL)
end PlatformFixtures
