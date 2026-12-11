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

import java.nio.file.Path
import scala.scalanative.unsafe.Ptr

import boilerplate.CText
import boilerplate.effect.Eff
import cats.effect.IO

import emile.unsafe.LibUVPoller

// The filesystem operations and watch facts this platform serves, exported into FS. `watchCaps` is
// read once per started watcher and stored on it, so an arm whose backend is chosen per path
// answers for that watcher rather than for the platform. `statfsOf` gives every field of
// FileSystemInfo from the platform's own record, off the loop.
private[emile] object FSPlatform:

  private[emile] def watchCaps(handle: Ptr[Byte]): WatchCaps = ???

  private[emile] def statfsOf(path: Path): Eff[EmileError.IO, FileSystemInfo] = ???

  // A file's access and modification times to the nanosecond: the file a path names, or an open
  // file, whose request counts against its release.
  private[emile] def setTimesOf(
    poller: IO[LibUVPoller],
    target: Either[CText, OpenFile],
    atime: SetTime,
    mtime: SetTime
  ): Eff[EmileError.IO, Unit] = ???
