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
import scala.scalanative.libc.errno as libcErrno
import scala.scalanative.posix.fcntl
import scala.scalanative.posix.unistd
import scala.scalanative.unsafe.*
import scala.scalanative.unsigned.*

import cats.effect.IO
import cats.effect.Resource

// Which descriptors may be watched, and who owns the one that is. Both questions are answered
// before libuv sees the descriptor, because the codes it would return for an unpollable one differ
// per backend and collide with unrelated misuse.
final class FDPollAdmissionSpec extends EmileSuite:

  test("watch borrows the descriptor: it is still open after the resource releases") {
    pipe
      .use((readFd, _) =>
        FDPoll
          .watch(readFd, Set(FDEvent.Readable))
          .use(_ => IO.unit)
          .absolve
          .flatMap(_ => IO(assert(isOpen(readFd), "a borrowed descriptor is the caller's to close")))
      )
      .timeout(10.seconds)
  }

  test("adopt takes the descriptor: it is closed once the resource releases") {
    pipe
      .use((readFd, _) => FDPoll.adopt(readFd, Set(FDEvent.Readable)).use(_ => IO.unit).absolve.as(readFd))
      .flatMap(readFd => IO(assert(!isOpen(readFd), "an adopted descriptor is closed with the watcher")))
      .timeout(10.seconds)
  }

  test("an adopted descriptor still delivers readiness while the watcher lives") {
    pipe
      .use((readFd, writeFd) =>
        FDPoll
          .adopt(readFd, Set(FDEvent.Readable))
          .use(poll => IO(writeByte(writeFd)).flatMap(_ => poll.await.absolve).map(events => assert(events.contains(FDEvent.Readable))))
          .absolve
      )
      .timeout(10.seconds)
  }

  test("a regular file is refused before libuv sees it") {
    regularFile
      .use(fd =>
        FDPoll
          .watch(fd, Set(FDEvent.Readable))
          .use(_ => IO.unit)
          .either
          .absolve
          .map {
            case Left(EmileError.IO.InvalidArgument(detail)) => assertEquals(detail, "descriptor kind is not pollable")
            case other => fail(s"expected InvalidArgument, got: $other")
          }
      )
      .timeout(10.seconds)
  }

  test("a directory is refused before libuv sees it") {
    directory
      .use(fd =>
        FDPoll
          .adopt(fd, Set(FDEvent.Readable))
          .use(_ => IO.unit)
          .either
          .absolve
          .map {
            case Left(EmileError.IO.InvalidArgument(detail)) => assertEquals(detail, "descriptor kind is not pollable")
            case other => fail(s"expected InvalidArgument, got: $other")
          }
      )
      .timeout(10.seconds)
  }

  // Raw descriptors of each kind the admission check has to tell apart.
  private def pipe: Resource[IO, (Int, Int)] =
    Resource.make(IO {
      val fds = stackalloc[CInt](2)
      assert(unistd.pipe(fds) == 0, s"pipe: ${libcErrno.errno}")
      (fds(0), fds(1))
    })((readFd, writeFd) =>
      IO {
        unistd.close(readFd): Unit
        unistd.close(writeFd): Unit
      }
    )

  private def regularFile: Resource[IO, Int] =
    openThenClose(IO {
      val path = Files.createTempFile("emile-fdpoll", ".bin")
      Files.writeString(path, "x"): Unit
      (openPath(path), path)
    })

  private def directory: Resource[IO, Int] =
    openThenClose(IO {
      val path = Files.createTempDirectory("emile-fdpoll")
      (openPath(path), path)
    })

  private def openThenClose(acquire: IO[(Int, JPath)]): Resource[IO, Int] =
    Resource
      .make(acquire) { (fd, path) =>
        IO {
          unistd.close(fd): Unit
          Files.deleteIfExists(path): Unit
        }
      }
      .map((fd, _) => fd)

  private def openPath(path: JPath): Int =
    val fd = Zone(fcntl.open(toCString(path.toString), fcntl.O_RDONLY))
    assert(fd >= 0, s"open: ${libcErrno.errno}")
    fd

  private def writeByte(fd: Int): Unit =
    val byte = stackalloc[Byte]()
    !byte = 1.toByte
    assert(unistd.write(fd, byte, 1.toCSize).toInt == 1, s"write: ${libcErrno.errno}")

  // F_GETFD on a closed descriptor is EBADF, which is how the ownership rows tell the two apart.
  private def isOpen(fd: Int): Boolean = fcntl.fcntl(fd, fcntl.F_GETFD, 0) != -1

end FDPollAdmissionSpec
