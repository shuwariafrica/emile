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

import java.nio.file.Files
import java.nio.file.Path as JPath
import scala.concurrent.duration.*

import cats.effect.IO
import cats.effect.Resource

// What the watcher reports about its own backend. A consumer branches on these rather than assuming
// them, so a change in what inotify can tell us has to change this row too.
final class WatchCapsSpec extends EmileSuite:

  test("a watcher reports this platform's inotify capabilities") {
    tempDir
      .use(dir =>
        FS.watch(dir)
          .use(fs => IO(assertEquals(fs.caps, WatchCaps(Recursion.None, Overflow.Silent, PathIdentity.GivenPath))))
          .absolve
      )
      .timeout(10.seconds)
  }

  test("a poll watcher reports coalescing rather than a queue that can overflow") {
    tempDir
      .use(dir =>
        FS.poll(dir, 1.second)
          .use(fs => IO(assertEquals(fs.caps, WatchCaps(Recursion.None, Overflow.Coalesced, PathIdentity.GivenPath))))
          .absolve
      )
      .timeout(10.seconds)
  }

  private def tempDir: Resource[IO, JPath] =
    Resource.make(IO(Files.createTempDirectory("emile-watchcaps")))(dir => IO.blocking(Files.deleteIfExists(dir): Unit))

end WatchCapsSpec
