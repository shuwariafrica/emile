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
import scala.scalanative.libc.string
import scala.scalanative.posix.sys.socket as posixSocket
import scala.scalanative.posix.sys.un
import scala.scalanative.posix.unistd
import scala.scalanative.unsafe.*
import scala.scalanative.unsigned.*

import cats.effect.IO
import cats.effect.Resource

// StalePolicy.Reclaim's whole value is that it is narrow: it unlinks a socket file only where a
// non-blocking connect proves nothing is accepting there, and touches nothing else. Each row is one
// of the cases the probe has to tell apart.
final class StaleSocketSpec extends EmileSuite:

  private val reclaiming: IPCOptions = IPCOptions.default.copy(stale = StalePolicy.Reclaim)

  test("a socket file no process is accepting on is reclaimed and the bind succeeds") {
    tempDir
      .use(dir =>
        val path = dir.resolve("stale.sock").toString
        IO(leaveStaleSocket(path)).flatMap(_ =>
          IPC
            .bind(IPCAddress.Path(path), reclaiming)
            .use(server =>
              IO:
                assertEquals(server.address, IPCAddress.Path(path))
                assert(server.reclaimed, "the bind reports that it reclaimed the stale socket file")
            )
            .absolve
        )
      )
      .timeout(10.seconds)
  }

  test("a bind that reclaimed nothing says so") {
    tempDir
      .use(dir =>
        val path = dir.resolve("fresh.sock").toString
        IPC
          .bind(IPCAddress.Path(path), reclaiming)
          .use(server => IO(assert(!server.reclaimed, "a bind on a free path reclaimed nothing")))
          .absolve
      )
      .timeout(10.seconds)
  }

  test("the shipped policy leaves the stale file alone and fails with AddressInUse") {
    tempDir
      .use(dir =>
        val path = dir.resolve("stale.sock").toString
        IO(leaveStaleSocket(path)).flatMap(_ =>
          IPC
            .bind(IPCAddress.Path(path), IPCOptions.default)
            .use(_ => IO.unit)
            .either
            .absolve
            .map {
              case Left(EmileError.Bind.AddressInUse) => assert(Files.exists(JPath.of(path)), "the stale file is left as it was")
              case other => fail(s"expected AddressInUse, got: $other")
            }
        )
      )
      .timeout(10.seconds)
  }

  test("a live listener is never reclaimed, whatever the policy says") {
    tempDir
      .use(dir =>
        val path = dir.resolve("live.sock").toString
        IPC
          .bind(IPCAddress.Path(path), IPCOptions.default)
          .use(_ =>
            IPC
              .bind(IPCAddress.Path(path), reclaiming)
              .use(_ => IO.unit)
              .either
              .absolve
              .map {
                case Left(EmileError.Bind.AddressInUse) => ()
                case other => fail(s"expected AddressInUse against a live listener, got: $other")
              }
          )
          .absolve
      )
      .timeout(10.seconds)
  }

  test("a regular file at the path is never unlinked") {
    tempDir
      .use(dir =>
        val path = dir.resolve("regular.file")
        IO(Files.writeString(path, "not a socket"): Unit).flatMap(_ =>
          IPC
            .bind(IPCAddress.Path(path.toString), reclaiming)
            .use(_ => IO.unit)
            .either
            .absolve
            .map { outcome =>
              assert(outcome.isLeft, s"binding over a regular file must fail, got: $outcome")
              assertEquals(Files.readString(path), "not a socket")
            }
        )
      )
      .timeout(10.seconds)
  }

  test("Reclaim is refused on an address with no socket file to reclaim") {
    IPC
      .bind(IPCAddress.Autobind, reclaiming)
      .use(_ => IO.unit)
      .either
      .absolve
      .map {
        case Left(EmileError.Bind.InvalidAddress(detail)) => assert(detail.contains("Reclaim"), detail)
        case other => fail(s"expected InvalidAddress, got: $other")
      }
      .timeout(10.seconds)
  }

  // FFI: a bound-then-abandoned Unix-domain socket - what a process that died without unlinking
  // leaves behind.
  // scalafix:off DisableSyntax

  private def leaveStaleSocket(path: String): Unit =
    val fd = posixSocket.socket(posixSocket.AF_UNIX, posixSocket.SOCK_STREAM, 0)
    assert(fd >= 0, s"socket: ${libcErrno.errno}")
    val addr = stackalloc[un.sockaddr_un]()
    addr._1 = posixSocket.AF_UNIX.toUShort
    val sunPath = addr.at2.asInstanceOf[Ptr[Byte]]
    string.memset(sunPath, 0, IPCAddress.SunPathMax.toCSize): Unit
    val bytes = path.getBytes("UTF-8")
    var i = 0
    while i < bytes.length do
      sunPath(i) = bytes(i)
      i += 1
    val bound = posixSocket.bind(fd, addr.asInstanceOf[Ptr[posixSocket.sockaddr]], (2 + bytes.length + 1).toUInt)
    assert(bound == 0, s"bind: ${libcErrno.errno}")
    // Closed without listening and without unlinking: the file stays, and nothing accepts on it.
    unistd.close(fd): Unit
  end leaveStaleSocket

  // scalafix:on DisableSyntax

  private def tempDir: Resource[IO, JPath] =
    Resource.make(IO(Files.createTempDirectory("emile-stale")))(dir =>
      IO.blocking:
        Files.list(dir).forEach(entry => Files.deleteIfExists(entry): Unit)
        Files.deleteIfExists(dir): Unit
    )

end StaleSocketSpec
