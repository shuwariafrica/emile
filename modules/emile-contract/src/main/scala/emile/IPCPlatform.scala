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

import scala.scalanative.unsafe.CInt
import scala.scalanative.unsafe.Ptr

// What an IPC bind observed about the address it took, carried on the server as the engine's opaque
// facts value. An arm that has nothing to report still declares the type the engine stores.
final private[emile] case class IPCBindFacts(reclaimed: Boolean) derives CanEqual

// The IPC entry points this platform serves, exported into IPC. Whatever an arm publishes there -
// descriptor adoption, the bind's own facts - is its own; `preListen` is the one step the shared
// bind engine calls into, between the bind and the listen, where an endpoint that needs hardening
// gets it before anything can reach it. A non-zero answer fails the bind with that code.
private[emile] object IPCPlatform:

  private[emile] def preListen(handle: Ptr[Byte], address: Matchable, options: IPCOptions): CInt = ???
