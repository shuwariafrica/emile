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

// The raw window's crash restore, in emile_tty_restore.c: the catchable signals whose default action ends
// the process and that nothing holds, each taken for the window by a handler that resets the terminal and
// ends the process as the signal would have.
private[emile] object TtyRestore:

  def install(): Int = TtyRestoreNative.emile_tty_restore_install()

  def uninstall(): Unit = TtyRestoreNative.emile_tty_restore_uninstall()

  // Whether the open window holds `signum`.
  def taken(signum: Int): Boolean = TtyRestoreNative.emile_tty_restore_taken(signum) != 0

@extern private object TtyRestoreNative:
  def emile_tty_restore_install(): CInt = extern
  def emile_tty_restore_uninstall(): Unit = extern
  def emile_tty_restore_taken(sig: CInt): CInt = extern
