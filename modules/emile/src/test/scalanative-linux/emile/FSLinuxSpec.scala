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
import java.nio.file.Path

import boilerplate.Slice
import cats.effect.IO
import cats.effect.Resource

// The filesystem surface that is this platform's own: the POSIX mode bits, the access modes beyond
// existence, and the copy options. What every platform does the same way is in FSSpec.
final class FSLinuxSpec extends EmileSuite:

  test("access reports the read and write bits of a read-only file") {
    tempDir.use: dir =>
      val path = dir.resolve("readonly.txt")
      IO.blocking(Files.write(path, "x".getBytes("UTF-8")): Unit) *>
        FS.chmod(path, Permissions(RWX.r, RWX.none, RWX.none)).absolve *>
        (for
          readable <- FS.access(path, FileAccess.Read).absolve
          writable <- FS.access(path, FileAccess.Write).absolve
        yield
          assert(readable, "readable file reported inaccessible")
          assert(!writable, "read-only file reported writable"))
  }

  test("chmod sets a path's permission bits") {
    tempDir.use: dir =>
      val path = dir.resolve("chmod.txt")
      IO.blocking(Files.write(path, "x".getBytes("UTF-8")): Unit) *>
        FS.chmod(path, Permissions.ownerWrite).absolve *>
        FS.stat(path).absolve.map(status => assertEquals(status.permissions, Permissions.ownerWrite))
  }

  test("an open file's chmod sets the permission bits, read back through stat") {
    tempDir.use: dir =>
      val path = dir.resolve("chmod.bin")
      OpenFile
        .open(path, OpenMode.Write)
        .use(file => file.write(Slice.of("x".getBytes("UTF-8"))) *> file.chmod(Permissions.ownerOnly) *> file.stat)
        .absolve
        .map(status => assertEquals(status.permissions, Permissions.ownerOnly))
  }

  test("copy refuses an existing destination without overwrite") {
    tempDir.use: dir =>
      val src = dir.resolve("src.bin")
      val dst = dir.resolve("dst.bin")
      IO.blocking(Files.write(src, "source".getBytes("UTF-8")): Unit) *>
        IO.blocking(Files.write(dst, "old".getBytes("UTF-8")): Unit) *>
        FS.copy(src, dst, CopyOptions(overwrite = false, ReflinkMode.None)).either.absolve.map {
          case Left(EmileError.IO.AlreadyExists) => ()
          case other => fail(s"expected AlreadyExists on a no-overwrite copy, got: $other")
        }
  }

  private def tempDir: Resource[IO, Path] =
    Resource.make(IO(Files.createTempDirectory("emile-fslinuxspec")))(dir => IO.blocking(deleteRecursively(dir)))

  private def deleteRecursively(path: Path): Unit =
    if Files.isDirectory(path) && !Files.isSymbolicLink(path) then
      val entries = Files.list(path)
      try entries.forEach(deleteRecursively)
      finally entries.close()
    Files.deleteIfExists(path): Unit

end FSLinuxSpec
