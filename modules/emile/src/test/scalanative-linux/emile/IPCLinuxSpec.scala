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
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.duration.*
import scala.scalanative.libc.errno as libcErrno
import scala.scalanative.libc.string
import scala.scalanative.posix.sys.socket as posixSocket
import scala.scalanative.posix.sys.types.gid_t
import scala.scalanative.posix.sys.un
import scala.scalanative.posix.unistd
import scala.scalanative.unsafe.*
import scala.scalanative.unsigned.*

import boilerplate.effect.Eff
import cats.effect.IO
import cats.effect.Resource
import fs2.Chunk

// The IPC forms that are this platform's own: the abstract namespace, which needs no filesystem
// entry and so is hermetic; the socket file's permission bits, before and after the listen; the
// identity the kernel attests for a local peer; the sun_path length limit; and the unnamed address
// every unbound client carries. What every platform does the same way is in IPCSpec.
final class IPCLinuxSpec extends EmileSuite:

  private val nameCounter = new AtomicInteger(0)

  // A unique abstract name per bind, without java.util.UUID (its SecureRandom is unported on Native):
  // this process's pid plus a per-suite counter.
  private def uniqueName: String = s"emile-ipclinuxspec-${unistd.getpid()}-${nameCounter.incrementAndGet()}"

  private def uniqueAbstract: IPCAddress = IPCAddress.Abstract(uniqueName)

  test("abstract-namespace server-client echo via read + write") {
    val payload: Chunk[Byte] = Chunk.array("hello, ipc!".getBytes("UTF-8"))
    IPC
      .bind(uniqueAbstract)
      .use(server => echoRoundTrip(server, payload))
      .absolve
      .timeout(5.seconds)
  }

  test("bind reports the bound abstract address") {
    val name = uniqueName
    IPC
      .bind(IPCAddress.Abstract(name))
      .use(server => Eff.suspend(assertEquals(server.address, IPCAddress.Abstract(name))))
      .absolve
      .timeout(5.seconds)
  }

  test("peerIdentity reports the identity the kernel attests for the connected peer") {
    IPC
      .bind(uniqueAbstract)
      .use(server => checkPeerIdentity(server))
      .absolve
      .timeout(5.seconds)
  }

  test("an accepted socket reports an unbound client's peer address as Unnamed") {
    IPC
      .bind(uniqueAbstract)
      .use(server =>
        val accepted: IO[IPCAddress] =
          server.accepted.evalMap(_.use(socket => Eff.succeed(socket.peerAddress))).head.compile.lastOrError.absolve
        val connect: IO[Unit] = IPC.connect(server.address).use(_ => IO.sleep(100.millis)).absolve
        accepted.both(connect).map((peer, _) => assertEquals(peer, IPCAddress.Unnamed))
      )
      .absolve
      .timeout(5.seconds)
  }

  test("bind and connect refuse an unnamed address") {
    val bound = IPC.bind(IPCAddress.Unnamed).use(_ => Eff.succeed(())).either.absolve
    val connected = IPC.connect(IPCAddress.Unnamed).use(_ => Eff.succeed(())).either.absolve
    bound
      .both(connected)
      .map { (bindOutcome, connectOutcome) =>
        bindOutcome match
          case Left(EmileError.Bind.InvalidAddress(_)) => ()
          case other => fail(s"expected Bind.InvalidAddress, got: $other")
        connectOutcome match
          case Left(EmileError.Connect.InvalidAddress(_)) => ()
          case other => fail(s"expected Connect.InvalidAddress, got: $other")
      }
      .timeout(5.seconds)
  }

  test("chmod sets the socket file's permission bits on a filesystem-path server") {
    tempSocketPath
      .use(path =>
        IPC
          .bind(IPCAddress.Path(path))
          .use(server => server.chmod(Permissions.ownerOnly).flatMap(_ => FS.stat(Path.of(path))))
          .absolve
          .map(status => assertEquals(status.permissions, Permissions.ownerOnly))
      )
      .timeout(5.seconds)
  }

  test("socket permissions are applied before the server accepts, blocking a wider connect") {
    // The socket is bound read-only, so a connect - which needs write access - is refused; that the
    // refusal holds inside the server's scope proves the bits were set during acquire, before listening.
    // Relies on the non-root test process (root bypasses the file-permission check).
    tempSocketPath
      .use(path =>
        IPC
          .bind(IPCAddress.Path(path), IPCOptions.default.copy(permissions = Some(Permissions(0x100))))
          .use(_ =>
            IPC.connect(IPCAddress.Path(path)).use(_ => Eff.succeed(())).either.absolve.map {
              case Left(EmileError.Connect.PermissionDenied) => ()
              case other => fail(s"expected Connect.PermissionDenied, got: $other")
            }
          )
          .absolve
      )
      .timeout(5.seconds)
  }

  test("connect rejects an empty path") {
    IPC
      .connect(IPCAddress.Path(""))
      .use(_ => Eff.succeed(()))
      .either
      .absolve
      .map {
        case Left(EmileError.Connect.InvalidAddress(_)) => ()
        case other => fail(s"expected Connect.InvalidAddress, got: $other")
      }
      .timeout(5.seconds)
  }

  test("a bound socket refuses a connect until it listens, so the permissions window is unreachable") {
    // The bind creates the socket file at the umask's mode and the permissions follow before the
    // listen. Nothing can connect in between - a bound, not-yet-listening Unix socket answers
    // ECONNREFUSED - which is what makes that window harmless.
    tempSocketPath
      .use(path =>
        IO:
          val bound = bindWithoutListen(path)
          try assertEquals(connectErrno(path), ECONNREFUSED)
          finally unistd.close(bound): Unit
      )
      .timeout(5.seconds)
  }

  test("bind rejects a name longer than the sun_path limit rather than truncating it") {
    IPC
      .bind(IPCAddress.Path("a" * 200))
      .use(_ => Eff.succeed(()))
      .either
      .absolve
      .map {
        case Left(EmileError.Bind.InvalidAddress(_)) => ()
        case other => fail(s"expected Bind.InvalidAddress, got: $other")
      }
      .timeout(5.seconds)
  }

  test("connect rejects a name longer than the sun_path limit rather than truncating it") {
    IPC
      .connect(IPCAddress.Path("a" * 200))
      .use(_ => Eff.succeed(()))
      .either
      .absolve
      .map {
        case Left(EmileError.Connect.InvalidAddress(_)) => ()
        case other => fail(s"expected Connect.InvalidAddress, got: $other")
      }
      .timeout(5.seconds)
  }

  // FFI: a bound-but-not-listening socket and a raw connect against it, so the refusal is the
  // kernel's answer rather than a libuv reading of it.
  // scalafix:off DisableSyntax

  private inline val ECONNREFUSED = 111

  private def bindWithoutListen(path: String): Int =
    val fd = posixSocket.socket(posixSocket.AF_UNIX, posixSocket.SOCK_STREAM, 0)
    assert(fd >= 0, s"socket: ${libcErrno.errno}")
    // The sockaddr is built in this frame: a stackalloc handed back from a helper dies with it.
    val addr = stackalloc[un.sockaddr_un]()
    val length = writeAddress(path, addr)
    assert(posixSocket.bind(fd, addr.asInstanceOf[Ptr[posixSocket.sockaddr]], length) == 0, s"bind: ${libcErrno.errno}")
    fd

  private def connectErrno(path: String): Int =
    val fd = posixSocket.socket(posixSocket.AF_UNIX, posixSocket.SOCK_STREAM, 0)
    assert(fd >= 0, s"socket: ${libcErrno.errno}")
    val addr = stackalloc[un.sockaddr_un]()
    val length = writeAddress(path, addr)
    val rc = posixSocket.connect(fd, addr.asInstanceOf[Ptr[posixSocket.sockaddr]], length)
    val failure = libcErrno.errno
    unistd.close(fd): Unit
    assert(rc != 0, "a connect to a bound, not-yet-listening socket must not succeed")
    failure

  private def writeAddress(path: String, addr: Ptr[un.sockaddr_un]): posixSocket.socklen_t =
    addr._1 = posixSocket.AF_UNIX.toUShort
    val sunPath = addr.at2.asInstanceOf[Ptr[Byte]]
    string.memset(sunPath, 0, IPCAddress.SunPathMax.toCSize): Unit
    val bytes = path.getBytes("UTF-8")
    var i = 0
    while i < bytes.length do
      sunPath(i) = bytes(i)
      i += 1
    (2 + bytes.length + 1).toUInt

  // scalafix:on DisableSyntax

  private def echoRoundTrip(server: IPCServer, payload: Chunk[Byte]): IO[Unit] =
    val srvWork: IO[Unit] =
      server.accepted
        .evalMap(
          _.use(socket =>
            socket
              .read(payload.size)
              .flatMap:
                case Some(chunk) => socket.write(chunk)
                case None => Eff.succeed(())
          )
        )
        .head
        .compile
        .drain
        .absolve

    val cliWork: IO[Unit] =
      IPC
        .connect(server.address)
        .use(socket =>
          for
            _ <- socket.write(payload).absolve
            echo <- socket.read(payload.size).absolve
            _ <- IO(assertEquals(echo.fold(List.empty[Byte])(_.toList), payload.toList))
          yield ()
        )
        .absolve

    srvWork.background.use(_ => cliWork)
  end echoRoundTrip

  private def checkPeerIdentity(server: IPCServer): IO[Unit] =
    // The peer of the client socket is this very process (the server listens here), so the reported
    // process and user ids must be this process's own.
    val srvWork: IO[Unit] =
      server.accepted.evalMap(_.use(_ => IO.sleep(500.millis))).head.compile.drain.absolve

    val cliWork: IO[Unit] =
      IPC
        .connect(server.address)
        .use(socket =>
          socket.peerIdentity.absolve.flatMap(identity =>
            IO:
              assertEquals(identity.pid, Pid.ofUnsafe(unistd.getpid()))
              assertEquals(identity.euid, Uid.ofUnsafe(unistd.geteuid().toLong))
              assertEquals(identity.egid, Gid.ofUnsafe(unistd.getegid().toLong))
              assert(identity.isCurrentUser, "the peer is this process")
              assertEquals(identity.groups, supplementaryGroups())
          )
        )
        .absolve

    srvWork.background.use(_ => cliWork)
  end checkPeerIdentity

  // This process's supplementary groups as the kernel reports them, in the kernel's order: the
  // same record SO_PEERGROUPS reads for a peer.
  private def supplementaryGroups(): List[Gid] =
    val probe = stackalloc[gid_t]()
    val count = unistd.getgroups(0, probe)
    val buffer = stackalloc[gid_t](math.max(count, 1))
    val read = unistd.getgroups(count, buffer)
    assert(read >= 0, s"getgroups: ${libcErrno.errno}")
    List.tabulate(read)(i => Gid.ofUnsafe(buffer(i).toLong))

  private def tempSocketPath: Resource[IO, String] =
    Resource
      .make(IO(Files.createTempDirectory("emile-ipclinuxspec")))(dir => IO(deleteDir(dir)))
      .map(dir => dir.resolve("test.sock").toString)

  // libuv unlinks the bound socket file on release, so the directory is normally empty by now; remove
  // any residue and the directory itself.
  private def deleteDir(dir: Path): Unit =
    Files.deleteIfExists(dir.resolve("test.sock")): Unit
    Files.deleteIfExists(dir): Unit

end IPCLinuxSpec
