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
// ProcessConfig. `environment` is read at the call, not from a startup snapshot. The arm creates,
// watches, signals and reaps its children: a supervised spawn records the exit through
// Process.completeExit and its release sees the child reaped whether or not it has exited; what
// "terminate a child" means - the release ladder, its default, a forced kill - is the arm's, as are
// the settings only a supervised child honours, which a detached spawn refuses.
private[emile] object ProcessPlatform:

  private[emile] def environment: Map[String, String] = ???

  private[emile] val defaultExitPolicy: OnExit = ???

  private[emile] val initialSettings: ProcessSettings = ???

  private[emile] def detachedRefusal(settings: ProcessSettings): Option[EmileError.Spawn] = ???

  private[emile] def createManaged(config: ProcessConfig[?, ?, ?]): Eff[EmileError.Spawn, ProcessState] = ???

  private[emile] def createDetached(config: ProcessConfig[?, ?, ?]): Eff[EmileError.Spawn, Detached] = ???

  private[emile] def release(state: ProcessState, pipes: IO[Unit]): IO[Unit] = ???

  private[emile] def forceKill[I <: StdioState, O <: StdioState, E <: StdioState](p: Process[I, O, E]): Eff[EmileError.IO, Unit] = ???

  private[emile] def forceKillDetached(detached: Detached): Eff[EmileError.IO, Unit] = ???
end ProcessPlatform
