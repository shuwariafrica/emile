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

// The span around emile's own writing libuv calls in which a write to a peer that has gone never
// ends the process: `hold` begins it and gives what `release` needs to restore the thread's signal
// state, taking back what the span raised. `prepareThreadpool` has libuv's worker threads keep that
// protection for their life where the arm can arrange it. An arm whose platform raises no such
// signal makes all three do nothing.
private[emile] object SigPipe:

  def hold(): Int = ???

  def release(held: Int): Unit = ???

  def prepareThreadpool(): Int = ???
