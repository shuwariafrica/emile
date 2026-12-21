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

import boilerplate.effect.Eff
import cats.effect.IO
import cats.effect.Resource
import cats.syntax.all.*

// The path-scoped FS operations: metadata, mutation, the streaming directory list, and the
// temporary-directory and temporary-file factories.
final class FSSpec extends EmileSuite:

  test("stat follows a symlink to its target, lstat reports the link itself") {
    tempDir.use: dir =>
      val target = dir.resolve("target.txt")
      val link = dir.resolve("link.txt")
      IO.blocking(Files.write(target, "target".getBytes("UTF-8")): Unit) *>
        FS.symlink(Path.of("target.txt"), link).absolve *>
        (for
          viaStat <- FS.stat(link).absolve
          viaLstat <- FS.lstat(link).absolve
        yield
          assert(viaStat.isFile, "stat did not follow the link to the regular-file target")
          assert(viaLstat.isSymlink, "lstat did not report the symlink itself"))
  }

  test("a path holding U+0000 or a lone surrogate is refused before it reaches C") {
    List(Path.of("emile\u0000x"), Path.of("emile\ud800"))
      .traverse(path => FS.stat(path).either.absolve.product(OpenFile.open(path).use(_ => Eff.unit).either.absolve))
      .map(_.foreach {
        case (Left(EmileError.IO.InvalidArgument(_)), Left(EmileError.IO.InvalidArgument(_))) => ()
        case other => fail(s"expected InvalidArgument from stat and open, got: $other")
      })
  }

  test("exists answers both ways without raising") {
    tempDir.use: dir =>
      val present = dir.resolve("present.txt")
      val missing = dir.resolve("missing.txt")
      IO.blocking(Files.write(present, "x".getBytes("UTF-8")): Unit) *>
        (for
          existsPresent <- FS.exists(present).absolve
          existsMissing <- FS.exists(missing).absolve
        yield
          assert(existsPresent, "present file reported absent")
          assert(!existsMissing, "missing file reported present"))
  }

  test("setTimes sets each time to the nanosecond, and Now and Omit each apply to either time") {
    val access = FileTime(1_500_000L, 123456789L)
    val modify = FileTime(2_500_000L, 999999999L)
    tempDir.use: dir =>
      val path = dir.resolve("times.txt")
      for
        _ <- IO.blocking(Files.write(path, "t".getBytes("UTF-8")): Unit)
        _ <- FS.setTimes(path, SetTime.At(access), SetTime.At(modify)).absolve
        exact <- FS.stat(path).absolve
        _ <- FS.setTimes(path, SetTime.Now, SetTime.Omit).absolve
        accessNow <- FS.stat(path).absolve
        _ <- FS.setTimes(path, SetTime.Omit, SetTime.Now).absolve
        modifyNow <- FS.stat(path).absolve
      yield
        assertEquals(exact.lastAccess, access)
        assertEquals(exact.lastModified, modify)
        assert(accessNow.lastAccess.seconds > access.seconds, "Now did not set the access time")
        assertEquals(accessNow.lastModified, modify, "Omit changed the modification time")
        assertEquals(modifyNow.lastAccess, accessNow.lastAccess, "Omit changed the access time")
        assert(modifyNow.lastModified.seconds > modify.seconds, "Now did not set the modification time")
  }

  test("rename moves a file and unlink removes it") {
    tempDir.use: dir =>
      val from = dir.resolve("from.txt")
      val to = dir.resolve("to.txt")
      IO.blocking(Files.write(from, "payload".getBytes("UTF-8")): Unit) *>
        FS.rename(from, to).absolve *>
        (for
          fromGone <- FS.exists(from).absolve
          toPresent <- FS.exists(to).absolve
          _ <- FS.unlink(to).absolve
          toGone <- FS.exists(to).absolve
        yield
          assert(!fromGone, "rename left the source in place")
          assert(toPresent, "rename did not create the destination")
          assert(!toGone, "unlink did not remove the file"))
  }

  test("copy overwrites an existing destination") {
    tempDir.use: dir =>
      val src = dir.resolve("src.bin")
      val dst = dir.resolve("dst.bin")
      IO.blocking(Files.write(src, "source".getBytes("UTF-8")): Unit) *>
        IO.blocking(Files.write(dst, "old".getBytes("UTF-8")): Unit) *>
        FS.copy(src, dst).absolve *>
        IO.blocking(Files.readAllBytes(dst)).flatMap(read => IO(assertEquals(new String(read, "UTF-8"), "source")))
  }

  test("link creates a hard link to the same content, readlink reads a symlink's target") {
    tempDir.use: dir =>
      val src = dir.resolve("original.txt")
      val hard = dir.resolve("hard.txt")
      val soft = dir.resolve("soft.txt")
      IO.blocking(Files.write(src, "shared".getBytes("UTF-8")): Unit) *>
        FS.link(src, hard).absolve *>
        FS.symlink(Path.of("original.txt"), soft).absolve *>
        (for
          hardContent <- IO.blocking(Files.readAllBytes(hard))
          target <- FS.readlink(soft).absolve
        yield
          assertEquals(new String(hardContent, "UTF-8"), "shared")
          assertEquals(target, Path.of("original.txt")))
  }

  test("realpath resolves to the canonical absolute path") {
    tempDir.use: dir =>
      val path = dir.resolve("real.txt")
      IO.blocking(Files.write(path, "x".getBytes("UTF-8")): Unit) *>
        FS.realpath(dir.resolve(".").resolve("real.txt"))
          .absolve
          .map: resolved =>
            assert(resolved.isAbsolute, "realpath did not return an absolute path")
            assertEquals(resolved.getFileName.toString, "real.txt")
  }

  test("mkdir creates a directory and rmdir refuses a non-empty one") {
    tempDir.use: dir =>
      val made = dir.resolve("made")
      val child = made.resolve("child.txt")
      FS.mkdir(made).absolve *>
        FS.stat(made).absolve.map(status => assert(status.isDirectory, "mkdir did not create a directory")) *>
        IO.blocking(Files.write(child, "x".getBytes("UTF-8")): Unit) *>
        FS.rmdir(made).either.absolve.map {
          case Left(EmileError.IO.DirectoryNotEmpty) => ()
          case other => fail(s"expected DirectoryNotEmpty, got: $other")
        } *>
        FS.unlink(child).absolve *>
        FS.rmdir(made).absolve *>
        FS.exists(made).absolve.map(present => assert(!present, "rmdir did not remove the emptied directory"))
  }

  test("list streams a populated directory's entries with their kinds") {
    tempDir.use: dir =>
      val fileA = dir.resolve("a.txt")
      val subdir = dir.resolve("sub")
      IO.blocking(Files.write(fileA, "a".getBytes("UTF-8")): Unit) *>
        IO.blocking(Files.createDirectory(subdir): Unit) *>
        FS.list(dir)
          .compile
          .toList
          .absolve
          .map: entries =>
            val byName = entries.map(e => e.name -> e.kind).toMap
            assertEquals(byName.keySet, Set("a.txt", "sub"))
            // A filesystem without d_type reports Unknown; both real kinds are otherwise expected.
            assert(byName("a.txt") == DirEntryKind.File || byName("a.txt") == DirEntryKind.Unknown)
            assert(byName("sub") == DirEntryKind.Directory || byName("sub") == DirEntryKind.Unknown)
  }

  test("list of an empty directory is an empty stream") {
    tempDir.use: dir =>
      val empty = dir.resolve("empty")
      IO.blocking(Files.createDirectory(empty): Unit) *>
        FS.list(empty).compile.toList.absolve.map(entries => assertEquals(entries, Nil))
  }

  test("tempDirectory creates a directory the caller owns") {
    tempDir.use: dir =>
      FS.tempDirectory(dir.resolve("scratch-XXXXXX").toString)
        .absolve
        .flatMap: created =>
          IO.blocking(Files.isDirectory(created)).map(isDir => assert(isDir, "tempDirectory did not create a directory"))
  }

  test("tempFile yields a writable file that persists after the descriptor closes") {
    val payload = "temp-file-contents".getBytes("UTF-8")
    tempDir.use: dir =>
      FS.tempFile(dir.resolve("scratch-XXXXXX").toString)
        .use(temp => temp.file.write(boilerplate.Slice.of(payload)).as(temp.path))
        .absolve
        .flatMap: path =>
          IO.blocking((Files.exists(path), Files.readAllBytes(path)))
            .map: (exists, read) =>
              assert(exists, "temp file did not persist past the resource scope")
              assertEquals(read.toList, payload.toList)
  }

  private def tempDir: Resource[IO, Path] =
    Resource.make(IO(Files.createTempDirectory("emile-fsspec")))(dir => IO.blocking(deleteRecursively(dir)))

  private def deleteRecursively(path: Path): Unit =
    if Files.isDirectory(path) && !Files.isSymbolicLink(path) then
      val entries = Files.list(path)
      try entries.forEach(deleteRecursively)
      finally entries.close()
    Files.deleteIfExists(path): Unit

end FSSpec
