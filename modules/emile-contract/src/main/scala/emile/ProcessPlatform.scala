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

import boilerplate.effect.Eff
import cats.effect.IO

// The subprocess operations this platform serves, exported into Process, Detached, and
// ProcessConfig. `environment` is read at the call, not from a startup snapshot: an Env.Extend child
// must see the parent's environment as it stands at the spawn. The rest is what "terminate a child"
// means here - the release ladder, its default, how an exit is read, and what a forced kill is -
// none of which the shared engine can name without assuming this platform's signals.
private[emile] object ProcessPlatform:

  private[emile] def environment: Map[String, String] = ???

  // What a spawn does with a child still running at release when the caller names nothing.
  private[emile] val defaultExitPolicy: OnExit = ???

  // Bring the child to an exit as `policy` asks, then reap it. Built from the shared reap and signal
  // steps, in whatever order and with whatever signals this platform's orderly shutdown means.
  private[emile] def applyExitPolicy(state: ProcessState, policy: OnExit): IO[Unit] = ???

  // Read the platform's raw exit report - libuv's exit status and terminating signal - as the
  // ExitStatus this arm models.
  private[emile] def decodeStatus(exitStatus: Long, termSignal: Int): ExitStatus = ???

  // Terminate a child now, with no chance to handle it: the shared Process.kill and Detached.kill.
  private[emile] def forceKill[I <: StdioState, O <: StdioState, E <: StdioState](p: Process[I, O, E]): Eff[EmileError.IO, Unit] = ???

  private[emile] def forceKillDetached(pid: Int): Eff[EmileError.IO, Unit] = ???
end ProcessPlatform
