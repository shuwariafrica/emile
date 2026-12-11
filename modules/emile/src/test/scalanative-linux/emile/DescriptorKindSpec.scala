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
import scala.concurrent.duration.*
import scala.scalanative.posix.fcntl
import scala.scalanative.posix.sys.socket as posixSocket
import scala.scalanative.posix.sys.un
import scala.scalanative.posix.unistd
import scala.scalanative.unsafe.*
import scala.scalanative.unsigned.*

import cats.effect.IO
import cats.effect.Resource
import cats.syntax.all.*

// What an inherited descriptor is, read without touching it, and each adopt taking only its own.
final class DescriptorKindSpec extends EmileSuite:

  private val tcpListener = DescriptorKind.Socket(SocketFamily.IPv4(IPProtocol.TCP), SocketType.Stream, listening = true)
  private val udpSocket = DescriptorKind.Socket(SocketFamily.IPv4(IPProtocol.UDP), SocketType.Datagram, listening = false)
  private val unixListener = DescriptorKind.Socket(SocketFamily.Unix, SocketType.Stream, listening = true)

  test("each descriptor reads as the kernel holds it: family with its protocol, type, listening, or none") {
    (tcp(6), udp, unix, pipe).tupled
      .use { (t, u, x, p) =>
        for kinds <- List(t, u, x, p._1, Unheld).traverse(fd => DescriptorKind.read(fd).absolve)
        yield assertEquals(kinds, List(tcpListener, udpSocket, unixListener, DescriptorKind.Other, DescriptorKind.NotOpen))
      }
      .timeout(10.seconds)
  }

  test("each adopt refuses another's descriptor by what it is, and leaves it open with its flags as they were") {
    (tcp(6), udp, unix).tupled
      .use { (t, u, x) =>
        for
          before <- IO(List(t, u, x).map(flags))
          tcpOfUdp <- TCP.adopt(u, TCPOptions.default).use(_ => IO.unit).either.absolve
          tcpOfUnix <- TCP.adopt(x, TCPOptions.default).use(_ => IO.unit).either.absolve
          ipcOfTcp <- IPC.adopt(t, IPCOptions.default).use(_ => IO.unit).either.absolve
          tcpOfNone <- TCP.adopt(Unheld, TCPOptions.default).use(_ => IO.unit).either.absolve
          after <- IO(List(t, u, x).map(flags))
        yield
          assertEquals(tcpOfUdp, Left(EmileError.Bind.InvalidDescriptor(udpSocket)))
          assertEquals(tcpOfUnix, Left(EmileError.Bind.InvalidDescriptor(unixListener)))
          assertEquals(ipcOfTcp, Left(EmileError.Bind.InvalidDescriptor(tcpListener)))
          assertEquals(tcpOfNone, Left(EmileError.Bind.InvalidDescriptor(DescriptorKind.NotOpen)))
          assertEquals(after, before)
      }
      .timeout(10.seconds)
  }

  // MPTCP serves a peer without it as TCP, so TCP.adopt takes an MPTCP listener whose kernel takes the
  // options TCPOptions sets on each connection. A kernel or container without MPTCP has no such socket.
  test("an MPTCP listener reads as MPTCP and is adopted when its kernel takes the options set on each connection") {
    val probe = posixSocket.socket(posixSocket.AF_INET, posixSocket.SOCK_STREAM, Mptcp)
    assume(probe >= 0, "this kernel or container opens no MPTCP socket")
    unistd.close(probe): Unit
    tcp(Mptcp)
      .use { fd =>
        DescriptorKind.read(fd).absolve.flatMap { kind =>
          assertEquals(kind, DescriptorKind.Socket(SocketFamily.IPv4(IPProtocol.MPTCP), SocketType.Stream, listening = true))
          // The adopt owns, and closes, the descriptor it takes: it takes a duplicate, and this row's
          // own stays this row's to close.
          TCP.adopt(unistd.dup(fd), TCPOptions.server).use(server => IO(assert(server.address.port.value > 0))).absolve
        }
      }
      .timeout(10.seconds)
  }

  // Well above any descriptor a test binary holds.
  private inline val Unheld = 9999
  private inline val Mptcp = 262

  private def flags(fd: Int): (Int, Int) = (fcntl.fcntl(fd, fcntl.F_GETFL, 0), fcntl.fcntl(fd, fcntl.F_GETFD, 0))

  private def closing(open: => Int): Resource[IO, Int] =
    Resource.make(IO {
      val fd = open
      assert(fd >= 0, s"the descriptor could not be made: $fd")
      fd
    })(fd => IO(unistd.close(fd): Unit))

  // A listening IPv4 socket of `protocol` on a kernel-picked loopback port.
  private def tcp(protocol: Int): Resource[IO, Int] =
    closing {
      val fd = posixSocket.socket(posixSocket.AF_INET, posixSocket.SOCK_STREAM, protocol)
      val addr = stackalloc[Byte](16)
      addr(0) = posixSocket.AF_INET.toByte
      addr(4) = 127.toByte
      addr(7) = 1.toByte
      if fd >= 0 && posixSocket.bind(fd, addr.asInstanceOf[Ptr[posixSocket.sockaddr]], 16.toUInt) == 0 && posixSocket.listen(fd, 4) == 0 // scalafix:ok DisableSyntax.asInstanceOf
      then fd
      else -1
    }

  private def udp: Resource[IO, Int] = closing(posixSocket.socket(posixSocket.AF_INET, posixSocket.SOCK_DGRAM, 0))

  private def unix: Resource[IO, Int] =
    Resource
      .make(IO(Files.createTempDirectory("emile-descriptorkindspec")))(dir =>
        IO(Files.deleteIfExists(dir.resolve("s")): Unit) *> IO(Files.deleteIfExists(dir): Unit)
      )
      .flatMap { dir =>
        closing {
          val fd = posixSocket.socket(posixSocket.AF_UNIX, posixSocket.SOCK_STREAM, 0)
          val addr = stackalloc[un.sockaddr_un]()
          addr._1 = posixSocket.AF_UNIX.toUShort
          val path = dir.resolve("s").toString.getBytes("UTF-8")
          path.indices.foreach(i => addr._2(i) = path(i))
          if posixSocket
            .bind(fd, addr.asInstanceOf[Ptr[posixSocket.sockaddr]], (2 + path.length + 1).toUInt) == 0 && posixSocket.listen(fd, 4) == 0 // scalafix:ok DisableSyntax.asInstanceOf
          then fd
          else -1
        }
      }

  private def pipe: Resource[IO, (Int, Int)] =
    Resource.make(IO {
      val fds = stackalloc[CInt](2)
      assertEquals(unistd.pipe(fds), 0)
      (fds(0), fds(1))
    })((r, w) => IO { unistd.close(r): Unit; unistd.close(w): Unit })

end DescriptorKindSpec
