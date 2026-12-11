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

import java.util.concurrent.atomic.AtomicBoolean

// The two non-Resource legs of a raw tty's crash-restore contract, and the process-wide single-raw guard they
// rest on. Only one tty may hold raw mode at a time (`uv_tty_reset_mode` restores a single process-global
// tty), so `install` takes the guard and returns false if it is already held; `uninstall` releases it. While
// held, two death modes the Resource release cannot cover are handled: a signal that ends the process
// (`TtyRestore`, which takes only a signal nothing holds, so the runtime's own and a program's stay theirs),
// and a non-signal hard exit (a shutdown hook runs `uv_tty_reset_mode` when the guard is held). Orderly exit
// is the Resource release's job.
private[emile] object TtyRawRestore:

  // The process-wide single-raw guard: the crash-restore contract is only honest with one raw tty. Its
  // held state also gates the shutdown hook, which restores the terminal only while a raw window is open.
  private val active = new AtomicBoolean(false)

  // The shutdown hook is registered once, on the first raw window, and left for the process lifetime; it
  // reads `active` to know whether a restore is due, so no per-window add/remove (and no Thread held in
  // this module) is needed.
  private val hookInstalled = new AtomicBoolean(false)

  // Take the single-raw guard and, if taken, install both non-Resource legs: the signal restore and - on
  // the first ever call - the shutdown hook. Returns false without touching either if a raw tty already holds
  // the guard.
  def install(): Boolean =
    if !active.compareAndSet(false, true) then false
    else
      TtyRestore.install(): Unit
      ensureShutdownHook()
      true

  // Give back the signals the restore took and release the guard - the orderly counterpart to `install`, run
  // from the raw Resource's release once the terminal is back to cooked mode. The shutdown hook stays
  // registered but goes dormant, as the guard it reads is now released.
  def uninstall(): Unit =
    TtyRestore.uninstall()
    active.set(false)

  private def ensureShutdownHook(): Unit =
    if hookInstalled.compareAndSet(false, true) then
      java.lang.Runtime.getRuntime.addShutdownHook(new Thread(() => restoreOnHardExit(), "emile-tty-raw-restore"))

  // Restore the terminal on a non-signal hard exit, but only while a raw window is open - the shutdown hook's
  // body.
  private[emile] def restoreOnHardExit(): Unit =
    if active.get() then LibUV.uv_tty_reset_mode(): Unit

end TtyRawRestore
