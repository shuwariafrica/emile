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

import scala.concurrent.duration.FiniteDuration
import scala.scalanative.unsafe.Ptr

/** The policy applied to a still-running child when a [[Process]] resource releases. Every child is
  * reaped once it exits, whatever the policy. Under [[ProcessGroup.Own]] each signal reaches every
  * process in the child's group.
  */
enum OnExit derives CanEqual:

  /** Wait for the child to exit on its own - no signal is sent, so release blocks until it does. */
  case Await

  /** Send `SIGKILL` and await the reaping. */
  case Kill

  /** Send `SIGTERM` and await the child's exit for up to `grace`; a child that outlives the grace
    * keeps running and is reaped when it exits. Under [[ProcessGroup.Own]] the signal reaches the
    * group, and the wait is for the child alone.
    */
  case Term(grace: FiniteDuration)

  /** Send `SIGTERM`, await the reaping for up to `grace`, then `SIGKILL` and await it if the child
    * is still alive - the terminate-then-force ladder, and the [[ProcessConfig]] default. Under
    * [[ProcessGroup.Own]] the grace awaits the group: `SIGKILL` reaches whatever in it outlives the
    * grace, though the child itself ended sooner.
    */
  case TermThenKill(grace: FiniteDuration)
end OnExit

/** How a child ended, as a [[Process]] reports it: [[ExitStatus.Exited Exited]] with its 0-255
  * status code, [[ExitStatus.Signaled Signaled]] by the signal that terminated it,
  * [[ExitStatus.Discarded Discarded]], or [[ExitStatus.Released Released]].
  */
enum ExitStatus derives CanEqual:
  case Exited(code: Int)
  case Signaled(signal: SignalNumber)

  /** The child ended, and its status was taken first by this process's own `SIGCHLD` disposition
    * (ignored, or `SA_NOCLDWAIT`) or by another wait in it, on a kernel that keeps no exit record
    * for a pidfd (before Linux 6.15). From 6.15 such a child's real status is reported.
    */
  case Discarded

  /** The [[Process]] was released before it recorded the child's exit: the child outlived
    * [[OnExit.Term]]'s grace, or a tracer held its exit. emile reaps it when it ends, and its
    * status reaches no one.
    */
  case Released

/** The process group a supervised child runs in. Set with [[ProcessConfig.group]]; the default is
  * [[ProcessGroup.Parent Parent]].
  */
enum ProcessGroup derives CanEqual:

  /** The child leads a group of its own: [[OnExit]]'s signals and [[Process.kill]] reach every
    * process in it. A child in its own group that reads or configures this process's controlling
    * terminal is stopped by the kernel (`SIGTTIN`, `SIGTTOU`), as a shell's background job is.
    *
    * A member whose parent has ended belongs to PID 1, or to the nearest subreaper, and counts as a
    * member until that process reaps it. A PID 1 that reaps no orphans, such as a container's first
    * process started without an init, never does, so [[OnExit.TermThenKill]]'s release waits out
    * the whole grace unless this process holds [[Process.reapOrphans]].
    *
    * Before Linux 6.9 the group also holds a zombie child of this process named `emile-group` until
    * the child's release, which keeps the group's number from naming another group: `ps` shows it
    * as `[emile-group] <defunct>`, and it costs this process a second descriptor and a process
    * slot. There, once the leader has ended or left the group, [[Process.signalGroup]] and
    * [[Process.kill]] first count the group's members, off the loop, over every process the cgroup
    * hierarchy (or `/proc`) lists; [[OnExit.TermThenKill]] sees a group that empties within about
    * ten times one count's time, and sends `SIGKILL` at its grace's end. Where this process can
    * read neither the cgroup hierarchy nor a `/proc` that hides nothing, the members cannot be
    * counted, and that release lasts the whole grace even when the group has ended sooner. Under
    * QEMU user mode such a spawn is refused with [[EmileError.Spawn.System]] (`ENOTSUP`).
    */
  case Own

  /** The child joins this process's group, as a shell's foreground command does: it can use this
    * process's terminal, the terminal's job control reaches it as it reaches this process, and
    * [[OnExit]]'s signals and [[Process.kill]] reach the child alone.
    */
  case Parent
end ProcessGroup

/** What a supervised child receives when this process dies, however it dies. Set with
  * [[ProcessConfig.parentDeath]]; the default is `Signal(SignalNumber.SIGKILL)`. The kernel clears
  * it when the child executes a set-user-ID, set-group-ID or file-capability program.
  */
enum ParentDeath derives CanEqual:
  case Signal(signal: SignalNumber)
  case Survive

// A config's group and parent-death settings, each unset until a transition sets it: a supervised
// spawn reads an unset one as its default, and a detached spawn refuses a set one.
final private[emile] case class ProcessSettings(group: Option[ProcessGroup], parentDeath: Option[ParentDeath])

// What this arm keeps of a supervised child: the pidfd that names it, the group it runs in, and that
// group's anchor (its pidfd and pid; -1 where none was made). The rest is the owning loop thread's:
// whether the Process is released, the uses of its descriptors in flight off the loop and what awaits
// their end, and the timer that reads a status again while the pidfd is readable before it is ready.
final private[emile] class ProcessChild(val pidfd: Int, val group: ProcessGroup, val anchor: Int, val anchorPid: Int):
  // scalafix:off DisableSyntax.var, DisableSyntax.null
  var released: Boolean = false
  var inFlight: Int = 0
  var drained: List[() => Unit] = Nil
  var timer: Ptr[Byte] | Null = null
  var delayMs: Long = 1L
  // scalafix:on DisableSyntax.var, DisableSyntax.null
