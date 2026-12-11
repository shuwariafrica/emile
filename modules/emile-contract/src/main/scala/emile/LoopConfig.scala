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

import scala.scalanative.unsafe.Ptr

// LoopConfig's fields are the arm's own; the shared runtime only carries one and hands it back to
// `LoopConfig.configure`.
final class LoopConfig

object LoopConfig:

  val default: LoopConfig = ???

  // Applies `config` to an initialised `uv_loop_t`, answering the libuv rc - non-zero fails the
  // worker's start rather than leaving it half-configured.
  private[emile] def configure(config: LoopConfig, loop: Ptr[Byte]): Int = ???
