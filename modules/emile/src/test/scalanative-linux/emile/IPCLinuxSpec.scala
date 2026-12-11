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
import scala.scalanative.posix.sys.types.gid_t
import scala.scalanative.posix.unistd
import scala.scalanative.unsafe.*
import scala.scalanative.unsigned.*

import boilerplate.effect.Eff
import boilerplate.testkit.fixtures.*
import cats.effect.IO
import cats.effect.Resource
import cats.syntax.all.*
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

  // An unpaired surrogate has no UTF-8 encoding, so the name would bind or connect as another; U+0000 is
  // an abstract name's own byte and is kept.
  test("bind and connect refuse an abstract name holding an unpaired surrogate, and keep one holding U+0000") {
    val name = IPCAddress.Abstract(s"$uniqueName\ud800")
    val bound = IPC.bind(name).use(_ => Eff.succeed(())).either.absolve
    val connected = IPC.connect(name).use(_ => Eff.succeed(())).either.absolve
    val withNul = IPCAddress.Abstract(s"$uniqueName\u0000x")
    bound
      .both(connected)
      .flatMap { (bindOutcome, connectOutcome) =>
        bindOutcome match
          case Left(EmileError.Bind.InvalidAddress(_)) => ()
          case other => fail(s"expected Bind.InvalidAddress, got: $other")
        connectOutcome match
          case Left(EmileError.Connect.InvalidAddress(_)) => ()
          case other => fail(s"expected Connect.InvalidAddress, got: $other")
        IPC.bind(withNul).use(server => Eff.suspend(assertEquals(server.address, withNul))).absolve
      }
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

  test("chmod refuses a symbolic link put in the socket's place, and the file it names keeps its mode") {
    replaced((path, target) => IO.blocking(Files.createSymbolicLink(Path.of(path), target): Unit))((_, target) => target)
  }

  test("chmod refuses a regular file put in the socket's place, and keeps its mode") {
    replaced((path, target) => IO.blocking(Files.move(target, Path.of(path)): Unit))((path, _) => Path.of(path))
  }

  // Moves the bound socket file aside and puts `swap` in its place (given the path and a 0600 regular
  // file), then asks the server for 0666: the chmod is refused, and the file `kept` names keeps 0600.
  private def replaced(swap: (String, Path) => IO[Unit])(kept: (String, Path) => Path): IO[Unit] =
    tempSocketPath.use: path =>
      val target = Path.of(path).resolveSibling("target")
      val aside = Path.of(path).resolveSibling("aside.sock")
      IPC
        .bind(IPCAddress.Path(path))
        .use(server =>
          for
            _ <- IO.blocking(Files.write(target, Array[Byte](1)): Unit)
            _ <- FS.chmod(target, Permissions(0x180)).absolve
            _ <- IO.blocking(Files.move(Path.of(path), aside): Unit)
            _ <- swap(path, target)
            outcome <- server.chmod(Permissions(0x1b6)).either.absolve
            status <- FS.stat(kept(path, target)).absolve
            _ <- IO.blocking(List(Path.of(path), aside, target).foreach(Files.deleteIfExists(_): Unit))
          yield
            assert(outcome.isLeft, "chmod set a mode through a path that no longer names the socket")
            assertEquals(status.permissions, Permissions(0x180), "the file in the socket's place changed mode")
        )
        .absolve
        .timeout(5.seconds)

  test("socket permissions are applied before the server accepts, blocking a wider connect") {
    assume(unistd.geteuid() != 0.toUInt, "root connects whatever the socket's mode")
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

  // The kernel copies sockaddr_un with its length and would stop at the U+0000, binding another path.
  test("bind and connect refuse a path holding U+0000 or a lone surrogate") {
    List("/tmp/emile\u0000x", "/tmp/emile\ud800")
      .traverse(path =>
        IPC
          .bind(IPCAddress.Path(path))
          .use(_ => Eff.unit)
          .either
          .absolve
          .product(
            IPC.connect(IPCAddress.Path(path)).use(_ => Eff.unit).either.absolve
          )
      )
      .map(_.foreach {
        case (Left(EmileError.Bind.InvalidAddress(_)), Left(EmileError.Connect.InvalidAddress(_))) => ()
        case other => fail(s"expected Bind.InvalidAddress and Connect.InvalidAddress, got: $other")
      })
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
