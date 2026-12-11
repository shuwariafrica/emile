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

// The raw window's crash restore: the catchable signals whose default action ends the process and that
// nothing holds, each taken for the window by a handler that resets the terminal and ends the process as
// the signal would have.
private[emile] object TtyRestore:

  def install(): Int = ???

  def uninstall(): Unit = ???

  // Whether the open window holds `signum`.
  def taken(signum: Int): Boolean = ???
