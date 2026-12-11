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

import boilerplate.EnumSet
import boilerplate.effect.EffResource
import cats.effect.IO

// Descriptor admission and ownership for FDPoll, exported into it. `watch` BORROWS the descriptor
// and `adopt` takes ownership of it - the two entry points the shared FDPoll surface publishes.
// `admit` is SYNCHRONOUS because the shared open runs it and uv_poll_init in one owner-thread step;
// it answers the typed refusal for a descriptor this platform cannot poll. `closeOwned` closes an
// adopted descriptor and does nothing for a borrowed one.
private[emile] object FDPollPlatform:

  def watch(fd: Int, events: EnumSet[FDEvent]): EffResource[EmileError.IO, FDPoll] = ???

  def adopt(fd: Int, events: EnumSet[FDEvent]): EffResource[EmileError.IO, FDPoll] = ???

  private[emile] def admit(fd: Int): Either[EmileError.IO, Unit] = ???

  private[emile] def closeOwned(fd: Option[Int]): IO[Unit] = ???
