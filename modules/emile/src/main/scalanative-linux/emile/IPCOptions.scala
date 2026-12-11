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

/** What [[IPC$ IPC]].bind does when the socket path is already in use. Variants are on
  * [[StalePolicy$ StalePolicy]].
  */
enum StalePolicy derives CanEqual:

  /** Fail with [[EmileError.Bind.AddressInUse]] - the address belongs to someone else until proven
    * otherwise.
    */
  case Fail

  /** Probe the path for a live listener and, finding none, unlink the stale socket file and bind
    * again. The probe is what makes this safe against a running peer; see [[IPCOptions]] for the
    * two races it does not close.
    */
  case Reclaim

/** Options for an [[IPCServer]], applied during [[IPC$ IPC]].bind. Construct from
  * [[IPCOptions$ IPCOptions]].default with `copy`.
  *
  * @param permissions the socket file's mode bits, applied between the bind and the listen through
  *   the bound file, so the socket is never reachable at the umask's mode and a symbolic link put
  *   in its path's place is refused; `None` leaves what the umask yields. Connecting needs write
  *   access, so read-only bits serve nobody: [[Permissions.ownerOnly ownerOnly]] (`0600`) is the
  *   private socket and [[Permissions.groupShared groupShared]] (`0660`) the one a daemon shares
  *   with a group. A filesystem-path server only: an abstract-namespace or autobind socket has no
  *   file, and permissions on such an address are rejected.
  * @param listenBacklog the `listen(2)` backlog
  * @param stale what to do about a socket file left behind by a process that died without unlinking
  *   it. [[StalePolicy.Reclaim]] unlinks and rebinds only where a non-blocking connect proves
  *   nothing is accepting there, and only for a filesystem path. Two races remain, both inherent:
  *   two processes reclaiming the same path at once, and a foreign server caught between its own
  *   `bind` and `listen` - emile's own bind runs both in one owner-thread step
  */
final case class IPCOptions(permissions: Option[Permissions], listenBacklog: Int, stale: StalePolicy) derives CanEqual

/** Presets for [[IPCOptions]]. */
object IPCOptions:

  /** No permission override - the umask default at bind - a listen backlog of 128, and no reclaim
    * of an address already in use.
    */
  val default: IPCOptions = IPCOptions(permissions = None, listenBacklog = 128, stale = StalePolicy.Fail)
