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

import scala.scalanative.unsafe.*

// emile_signal_test.c: a counting handler and the calling thread's mask.
@extern
private[emile] object SignalTest:
  def emile_signal_test_install(signum: CInt): CInt = extern
  def emile_signal_test_restore(signum: CInt): CInt = extern
  def emile_signal_test_handled(): CInt = extern
  def emile_signal_test_mask(signum: CInt, block: CInt): CInt = extern
  def emile_signal_test_pending(signum: CInt): CInt = extern
  def emile_signal_test_host(mode: CInt): CInt = extern
  def emile_signal_test_host_restore(): CInt = extern
