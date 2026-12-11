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
import scala.scalanative.posix.unistd
import scala.scalanative.unsafe.*
import scala.scalanative.unsigned.*

import boilerplate.Slice
import cats.effect.IO
import cats.effect.Resource

// The filesystem surface that is this platform's own: the POSIX mode bits, the access modes beyond
// existence, and the copy options. What every platform does the same way is in FSSpec.
final class FSLinuxSpec extends EmileSuite:

  test("access reports the read and write bits of a read-only file") {
    assume(unistd.geteuid() != 0.toUInt, "root writes a file whatever its mode")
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

  // The record is the kernel's own, read in emile's C; the fields compared are the filesystem's shape,
  // which other writers on it do not move, and the counts are checked for consistency.
  test("statfs reports the kernel's record for the holding filesystem, every field") {
    tempDir.use: dir =>
      FS.statfs(dir)
        .absolve
        .map: info =>
          val kernel = stackalloc[CUnsignedLongLong](4)
          assertEquals(Zone(FSTest.emile_fs_test_statfs(toCString(dir.toString), kernel)), 0)
          assertEquals(
            List(info.fsType, info.blockSize, info.blocks, info.fragmentSize),
            List(kernel(0), kernel(1), kernel(2), kernel(3)).map(_.toLong)
          )
          assert(info.blocksAvailable <= info.blocksFree && info.blocksFree <= info.blocks, s"block counts: $info")
          assert(info.filesFree <= info.files, s"file counts: $info")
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

// emile_fs_test.c.
@extern
private object FSTest:
  def emile_fs_test_statfs(path: CString, out: Ptr[CUnsignedLongLong]): CInt = extern
