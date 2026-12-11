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

// What a bind that found the address in use should do next, where the platform can tell a stale
// address from a live one. Right(true) licenses exactly one retry, the stale residue having been
// removed; Right(false) leaves the bind's AddressInUse standing.
private[emile] object StaleReclaim:

  def reclaim(address: IPCAddress, options: IPCOptions): Either[EmileError.Bind, Boolean] = ???
