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

import scala.scalanative.unsafe.*

import emile.LoopConfig

// The one call a parked worker blocks in, and the one @blocking call, so a collection does not
// wait on a parked worker. It runs no libuv callback, which would otherwise re-enter the runtime
// through the lock a collection holds and run while cats-effect counts the worker parked.
private[emile] object LoopWait:

  // Whether `loop` has an event for a pass to run, waiting at most `nanos` for one (`-1`: without
  // limit). False only when the limit passed or a signal cut the wait short: a wait that fails
  // answers true and leaves the failure to the pass, where libuv aborts on a dead descriptor if it
  // is built with assertions and otherwise runs nothing. The wait is the shipped C in
  // emile_loop.c, which takes the limit to the nanosecond and, where `config` asks the loop to,
  // holds SIGPROF off for its length on top of every signal the thread already holds off.
  def ready(loop: Ptr[Byte], config: LoopConfig, nanos: Long): Boolean =
    LoopWaitNative.emile_loop_wait(loop, nanos, if config.blockProfilerSignal then 1 else 0) != 0

@extern private object LoopWaitNative:
  @blocking def emile_loop_wait(loop: Ptr[Byte], nanos: Long, blockProfilerSignal: CInt): CInt = extern
