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

// The values every platform's test directory must supply for the shared suites to compile and mean
// the same thing there. An arm's own copy answers with its real values; this one only fixes the
// shape, so a shared suite that reaches for a platform value it cannot get is a compile error here.
object PlatformFixtures:

  // An address a test may bind and connect within its own temporary directory.
  def ipcAddress(dir: Path, name: String): IPCAddress = ???

  // The shell a row drives a small script through.
  val shell: Path = ???

  // A program that sleeps for the number of seconds it is given.
  val sleeper: Path = ???

  // A program that copies its standard input to its standard output.
  val copier: Path = ???

  // The ordinary termination signal, which a test may send to itself and watch for.
  val termination: CatchableSignal = ???

  // A signal a test may raise at its own process without ending it.
  val raisable: CatchableSignal = ???

  // A catchable signal no other suite watches, for a test that swaps its disposition.
  val spare: CatchableSignal = ???

  // The signals that reach a process but never a handler.
  val uncatchable: List[SignalNumber] = ???

  // The ioctl request that sets a terminal's window size (TIOCSWINSZ).
  val setWindowSize: Int = ???

  // Whether `status` is an ordinary exit carrying `code`.
  def exitedWith(status: ExitStatus, code: Int): Boolean = ???

  // Whether `status` is how this platform reports a child that Process.kill ended.
  def wasKilled(status: ExitStatus): Boolean = ???
end PlatformFixtures
