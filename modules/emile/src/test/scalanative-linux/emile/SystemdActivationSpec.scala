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

import scala.concurrent.duration.*
import scala.scalanative.libc.errno as libcErrno
import scala.scalanative.libc.stdlib as libcStdlib
import scala.scalanative.posix.fcntl
import scala.scalanative.posix.stdlib as posixStdlib
import scala.scalanative.posix.sys.socket as posixSocket
import scala.scalanative.posix.unistd
import scala.scalanative.unsafe.*
import scala.scalanative.unsigned.*

import cats.effect.IO
import cats.effect.Resource
import fs2.Chunk
import com.comcast.ip4s.*

import emile.unsafe.SockAddr

// Socket activation end to end: a listening descriptor the process was handed - here one it created
// itself, which is the same thing to `adopt` - becomes a server that accepts, and the environment
// half is driven against descriptors this suite opened, since 3 upwards are already held here.
final class SystemdActivationSpec extends EmileSuite:

  test("an already-listening descriptor adopts into a server that accepts and serves") {
    listeningFd
      .use(fd =>
        TCP
          .adopt(fd, TCPOptions.default)
          .use(server =>
            val serve = server.accepted.evalMap(_.use(socket => socket.write(Chunk.array("adopted".getBytes("UTF-8"))))).head.compile.drain
            val client = TCP.connect(server.address).use(socket => socket.readN(7))
            serve.absolve.background.use(_ => client.absolve.map(chunk => assertEquals(new String(chunk.toArray, "UTF-8"), "adopted")))
          )
          .absolve
      )
      .timeout(15.seconds)
  }

  test("the adopted descriptor is closed with the server, not left to the caller") {
    listeningFd
      .use(fd => TCP.adopt(fd, TCPOptions.default).use(_ => IO.unit).absolve.as(fd))
      .flatMap(fd => IO(assertEquals(unistd.close(fd), -1, "the server already closed the adopted descriptor")))
      .timeout(10.seconds)
  }

  test("an unactivated process reports no inherited descriptors, and says it was never activated") {
    Systemd.listenFds.absolve
      .map { claimed =>
        assertEquals(claimed, Nil)
        assert(!Systemd.activated, "the test process was not socket-activated")
      }
      .timeout(5.seconds)
  }

  test("an activated process claims its descriptors close-on-exec and leaves the environment clear") {
    listeningFd
      .use(fd =>
        IO(activate(count = 1, names = "emile-listener"))
          .flatMap(_ => Systemd.listenFdsFrom(fd).absolve)
          .flatMap(claimed => Systemd.listenFdsFrom(fd).absolve.map(second => (claimed, second)))
          .map { (claimed, second) =>
            assertEquals(claimed, List(Systemd.ActivatedFd(fd, Some("emile-listener"))))
            assert((fcntl.fcntl(fd, fcntl.F_GETFD, 0) & fcntl.FD_CLOEXEC) != 0, "the claimed descriptor is close-on-exec")
            assert(environment("LISTEN_PID").isEmpty, "LISTEN_PID is removed")
            assert(environment("LISTEN_FDS").isEmpty, "LISTEN_FDS is removed")
            assert(environment("LISTEN_FDNAMES").isEmpty, "LISTEN_FDNAMES is removed")
            assertEquals(second, Nil, "the descriptors are claimed once")
          }
          .guarantee(IO(unistd.close(fd): Unit))
      )
      .timeout(10.seconds)
  }

  test("a descriptor the manager named `unknown` is claimed with no name") {
    listeningFd
      .use(fd =>
        IO(activate(count = 1, names = "unknown"))
          .flatMap(_ => Systemd.listenFdsFrom(fd).absolve)
          .map(claimed => assertEquals(claimed, List(Systemd.ActivatedFd(fd, None))))
          .guarantee(IO(unistd.close(fd): Unit))
      )
      .timeout(10.seconds)
  }

  test("a descriptor this process does not hold fails with the platform's own code") {
    IO(activate(count = 1, names = "absent"))
      .flatMap(_ => Systemd.listenFdsFrom(UnheldFd).either.absolve)
      .map {
        case Left(EmileError.IO.System(code)) => assertEquals(code, ErrorCode.EBADF)
        case other => fail(s"expected the typed EBADF, got: $other")
      }
      .guarantee(IO(clearActivation()))
      .timeout(10.seconds)
  }

  // FFI: a raw listening socket, standing in for one a service manager would have passed, and the
  // environment the manager would have set alongside it.
  // scalafix:off DisableSyntax

  // sizeof(struct sockaddr_in).
  private inline val SockAddrInSize = 16

  // Well above any descriptor a test binary holds, so fcntl answers EBADF for it rather than for a
  // descriptor another worker opened between the close and the claim.
  private inline val UnheldFd = 9999

  private def activate(count: Int, names: String): Unit =
    Zone:
      posixStdlib.setenv(toCString("LISTEN_PID"), toCString(unistd.getpid().toString), 1): Unit
      posixStdlib.setenv(toCString("LISTEN_FDS"), toCString(count.toString), 1): Unit
      posixStdlib.setenv(toCString("LISTEN_FDNAMES"), toCString(names), 1): Unit

  private def clearActivation(): Unit =
    Zone:
      posixStdlib.unsetenv(toCString("LISTEN_PID")): Unit
      posixStdlib.unsetenv(toCString("LISTEN_FDS")): Unit
      posixStdlib.unsetenv(toCString("LISTEN_FDNAMES")): Unit

  private def environment(name: String): Option[String] =
    Zone:
      val value = libcStdlib.getenv(toCString(name))
      if value == null then None else Some(fromCString(value))

  private def listeningFd: Resource[IO, Int] =
    Resource.make(IO {
      val fd = posixSocket.socket(posixSocket.AF_INET, posixSocket.SOCK_STREAM, 0)
      assert(fd >= 0, s"socket: ${libcErrno.errno}")
      val sockaddr = scala.scalanative.libc.stdlib.calloc(1.toCSize, SockAddr.storageSize.toCSize)
      SockAddr.write(SocketAddress(ipv4"127.0.0.1", Port.fromInt(0).get), sockaddr)
      // bind wants the length of the family's own sockaddr, not the storage union's.
      val bound = posixSocket.bind(fd, sockaddr.asInstanceOf[Ptr[posixSocket.sockaddr]], SockAddrInSize.toUInt)
      scala.scalanative.libc.stdlib.free(sockaddr)
      assert(bound == 0, s"bind: ${libcErrno.errno}")
      assert(posixSocket.listen(fd, 16) == 0, s"listen: ${libcErrno.errno}")
      fd
    })(_ => IO.unit) // adopt takes ownership; a row that does not adopt closes it itself

  // scalafix:on DisableSyntax

end SystemdActivationSpec
