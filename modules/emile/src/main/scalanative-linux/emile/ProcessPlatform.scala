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
import scala.scalanative.posix.signal as posixSignal
import scala.scalanative.posix.unistd
import scala.scalanative.unsafe.fromCString

import boilerplate.effect.Eff
import cats.effect.IO

// The subprocess operations this platform serves, exported into `Process`, `Detached`,
// and `ProcessConfig`: arbitrary signalling, which only a platform with real signals can
// offer, and the `setuid` / `setgid` credentials switch.
private[emile] object ProcessPlatform:

  // The default terminate-then-force grace. A middle ground: long enough for an orderly child to
  // clean up on SIGTERM, short enough that a stuck child does not stall a resource release for long.
  private val DefaultGrace: FiniteDuration = 5.seconds

  // What a spawn does with a child still running at release when the caller names nothing. The
  // ladder below is what makes this policy meaningful, and both are the platform's.
  private[emile] val defaultExitPolicy: OnExit = OnExit.TermThenKill(DefaultGrace)

  // The release ladder, in this platform's own signals: SIGTERM asks, SIGKILL compels.
  private[emile] def applyExitPolicy(state: ProcessState, policy: OnExit): IO[Unit] = policy match
    case OnExit.Await => Process.reap(state)
    case OnExit.Kill => Process.signalProcess(state, posixSignal.SIGKILL).flatMap(_ => Process.reap(state))
    case OnExit.Term(grace) => Process.signalProcess(state, posixSignal.SIGTERM).flatMap(_ => Process.reapWithin(state, grace))
    case OnExit.TermThenKill(grace) =>
      Process
        .signalProcess(state, posixSignal.SIGTERM)
        .flatMap(_ =>
          Process.reapedWithin(state, grace).flatMap {
            case true => IO.unit
            case false => Process.signalProcess(state, posixSignal.SIGKILL).flatMap(_ => Process.reap(state))
          }
        )

  // exit_status carries the 8-bit wait code and term_signal the terminating signal; they are mutually
  // exclusive, so a non-zero signal means the child was signalled. trusted, not apply: waitpid always
  // yields a valid signal number, and a throw must never cross the C callback boundary.
  private[emile] def decodeStatus(exitStatus: Long, termSignal: Int): ExitStatus =
    if termSignal != 0 then ExitStatus.Signaled(SignalNumber.trusted(termSignal))
    else ExitStatus.Exited(exitStatus.toInt)

  // What "terminate now" is on this platform, for the kind-erased managed and detached kills.
  private[emile] def forceKill[I <: StdioState, O <: StdioState, E <: StdioState](p: Process[I, O, E]): Eff[EmileError.IO, Unit] =
    Process.killEff(p, SignalNumber.SIGKILL)

  private[emile] def forceKillDetached(pid: Int): Eff[EmileError.IO, Unit] =
    Process.killDetached(pid, SignalNumber.SIGKILL)

  // FFI: the NUL-terminated `environ` array, walked entry by entry.
  // scalafix:off DisableSyntax

  // Read at the call from `environ`, not from sys.env, which Scala Native fills once at startup: a
  // variable removed after startup - as a socket-activation claim removes the LISTEN_* set - would
  // otherwise reappear in an Env.Extend child.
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

  // scalafix:on DisableSyntax

  extension [I <: StdioState, O <: StdioState, E <: StdioState](p: Process[I, O, E])
    /** Send `signum` to the child. `ESRCH` (the child has exited and been reaped) maps to
      * [[EmileError.IO.AlreadyClosed]].
      */
    def signal(signum: SignalNumber): Eff[EmileError.IO, Unit] = Process.killEff(p, signum)

  extension (detached: Detached)
    /** Send `signum` to the child by pid. `ESRCH` (the child has exited and been reaped) maps to
      * [[EmileError.IO.AlreadyClosed]]. Since it signals by pid, a pid the kernel has recycled
      * could in principle be signalled instead - inherent to detached, best-effort signalling.
      */
    def signal(signum: SignalNumber): Eff[EmileError.IO, Unit] =
      Process.killDetached(Detached.rawPid(detached), signum)

  extension [I <: StdioState, O <: StdioState, E <: StdioState](c: ProcessConfig[I, O, E])
    /** Run the child as `owner` / `group` (via `setuid` / `setgid`); requires the parent to hold
      * the privilege to switch.
      */
    def credentials(owner: Uid, group: Gid): ProcessConfig[I, O, E] =
      ProcessConfig.replace(c)(creds = Some((Uid.unwrap(owner), Gid.unwrap(group))))

end ProcessPlatform
