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

// PeerIdentity's fields are the arm's own; the shared socket surface only hands the value back to
// the caller.
final class PeerIdentity

object PeerIdentity:

  // Left is the platform code, which the caller maps to its typed error.
  private[emile] def read(fd: Int): Either[ErrorCode, PeerIdentity] = ???
