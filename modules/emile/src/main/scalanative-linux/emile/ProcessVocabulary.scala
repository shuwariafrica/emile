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

/** The policy applied to a still-running child when a [[Process]] resource releases. The parent
  * always awaits the child's reaping before the handle is closed, so a reaped child never lingers
  * as a zombie - except where [[OnExit.Term Term]]'s grace elapses without the child exiting.
  */
enum OnExit derives CanEqual:

  /** Wait for the child to exit on its own - no signal is sent, so release blocks until it does. */
  case Await

  /** Send `SIGKILL` and await the reaping. */
  case Kill

  /** Send `SIGTERM` and await the reaping for up to `grace`; if the child outlives the grace it
    * keeps running and, once the handle closes, is reaped only when the parent process exits.
    */
  case Term(grace: FiniteDuration)

  /** Send `SIGTERM`, await the reaping for up to `grace`, then `SIGKILL` and await it if the child
    * is still alive - the terminate-then-force ladder, and the [[ProcessConfig]] default.
    */
  case TermThenKill(grace: FiniteDuration)
end OnExit

/** How a child ended: [[ExitStatus.Exited Exited]] with its 0-255 status code, or
  * [[ExitStatus.Signaled Signaled]] by the signal that terminated it. The two are mutually
  * exclusive, mirroring the single `exit_cb` invocation.
  */
enum ExitStatus derives CanEqual:
  case Exited(code: Int)
  case Signaled(signal: SignalNumber)
