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

// Linux raises SIGPIPE at a thread whose write meets a closed peer, and libuv's stream writes pass
// no MSG_NOSIGNAL; emile_sigpipe.c holds it off for the span of emile's own writing calls only.
private[emile] object SigPipe:

  // Begins a span; the value is what `release` needs to restore the thread's mask.
  def hold(): Int = SigPipeNative.emile_sigpipe_hold()

  // Ends a span, taking back a SIGPIPE raised inside it.
  def release(held: Int): Unit = SigPipeNative.emile_sigpipe_release(held)

  // Has libuv's worker threads created now with SIGPIPE held off for their life; nothing where they
  // already exist.
  def prepareThreadpool(): Int = SigPipeNative.emile_prepare_threadpool()

@extern private object SigPipeNative:
  def emile_sigpipe_hold(): CInt = extern
  def emile_sigpipe_release(held: CInt): Unit = extern
  def emile_prepare_threadpool(): CInt = extern
