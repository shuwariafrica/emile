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
package emile.unsafe

import scala.scalanative.unsafe.Ptr

import emile.LoopConfig

// The wait a parked worker blocks in: whether `loop`'s backend has an event for a pass to run,
// after at most `nanos` (`-1`: without limit, and a limit under a millisecond is still waited
// for). An arm runs no libuv callback inside it, makes the call as one the collector does not wait
// on, honours what `config` asks of the loop's wait without unblocking any signal the thread holds
// blocked, and answers false only when the limit passed or the wait was cut short: a wait that
// fails answers true, so the failure reaches the pass rather than another wait.
private[emile] object LoopWait:

  def ready(loop: Ptr[Byte], config: LoopConfig, nanos: Long): Boolean = ???
