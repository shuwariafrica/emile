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

/** Whether a watch reports changes below the watched directory. Variants are on
  * [[Recursion$ Recursion]].
  */
enum Recursion derives CanEqual:

  /** Only the watched path itself and its immediate entries. A subtree needs a watch per directory. */
  case None

  /** The whole subtree, reported as changes happen. */
  case Genuine

  /** The whole subtree, but only from the second batch onward: the backend reports the first batch
    * non-recursively and widens afterwards.
    */
  case ForcedAfterFirstBatch

/** What a watch does when its backend's event queue overflows. Variants are on
  * [[Overflow$ Overflow]].
  */
enum Overflow derives CanEqual:

  /** The overflow itself is reported, so a consumer knows to re-scan. */
  case Signalled

  /** Overflow is indistinguishable from an ordinary change - a re-scan is always warranted. */
  case Ambiguous

  /** Overflow is not reported at all; changes are lost with no signal. A consumer that must not
    * miss a change re-scans on a pulse rather than trusting the event feed.
    */
  case Silent

  /** There is no queue to overflow: changes are observed as state differences at each interval, so
    * several within one interval surface as one report and an intermediate state is never seen -
    * but a change that persists is never lost.
    */
  case Coalesced
end Overflow

/** Which path a watch's events are reported against. Variants are on
  * [[PathIdentity$ PathIdentity]].
  */
enum PathIdentity derives CanEqual:

  /** The path as given, symbolic links unresolved. */
  case GivenPath

  /** The fully resolved real path, which may differ from the one passed in. */
  case RealPath

/** What the platform's change-notification backend can and cannot tell a watcher - read from the
  * acquired watcher rather than assumed, because it varies with the platform and, on some, with the
  * mount.
  *
  * @param recursion whether changes below the watched directory are reported
  * @param overflow what happens to changes the backend's queue could not hold
  * @param identity which path events are reported against
  */
final case class WatchCaps(recursion: Recursion, overflow: Overflow, identity: PathIdentity) derives CanEqual
