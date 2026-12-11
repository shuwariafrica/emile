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
import scala.scalanative.libc.errno as libcErrno
import scala.scalanative.libc.string
import scala.scalanative.posix.sys.socket as posixSocket
import scala.scalanative.posix.sys.un
import scala.scalanative.posix.unistd
import scala.scalanative.runtime.Intrinsics
import scala.scalanative.runtime.fromRawPtr
import scala.scalanative.unsafe.*
import scala.scalanative.unsigned.*

import boilerplate.testkit.fixtures.*
import cats.effect.IO
import cats.effect.Resource

// The sd_notify wire contract against a receiver this suite hosts itself, so the bytes that reach
// the socket are the assertion rather than a service manager's opinion of them. What the manager
// then does with a correct datagram is systemd's contract, not emile's.
final class SystemdSpec extends EmileSuite:

  test("a notification carries one assignment per message, newline-joined, in one datagram") {
    pathReceiver.use((target, fd) =>
      Systemd
        .notifyTo(target, Systemd.NotifyMessage.Ready, status("serving"))
        .absolve
        .flatMap(_ => IO(assertEquals(receive(fd), "READY=1\nSTATUS=serving")))
    )
  }

  test("Reloading carries the monotonic timestamp the manager synchronises reloads on") {
    pathReceiver.use((target, fd) =>
      Systemd
        .notifyTo(target, Systemd.NotifyMessage.Reloading)
        .absolve
        .flatMap(_ =>
          IO:
            val lines = receive(fd).split('\n').toList
            assertEquals(lines.head, "RELOADING=1")
            assert(lines(1).startsWith("MONOTONIC_USEC="), lines.mkString("\n"))
            assert(lines(1).drop("MONOTONIC_USEC=".length).forall(_.isDigit), lines.mkString("\n"))
        )
    )
  }

  test("an abstract-namespace target receives the same bytes as a filesystem one") {
    val name = s"emile-systemd-${unistd.getpid()}"
    abstractReceiver(name).use(fd =>
      Systemd
        .notifyTo(Systemd.NotifyTarget.Abstract(name), Systemd.NotifyMessage.Stopping)
        .absolve
        .flatMap(_ => IO(assertEquals(receive(fd), "STOPPING=1")))
    )
  }

  test("the vocabulary renders the assignments the protocol defines") {
    pathReceiver.use((target, fd) =>
      Systemd
        .notifyTo(
          target,
          Systemd.NotifyMessage.Watchdog,
          Systemd.NotifyMessage.WatchdogTrigger,
          Systemd.NotifyMessage.ExtendTimeout(2.seconds),
          Systemd.NotifyMessage.MainPid(Pid.ofUnsafe(unistd.getpid())),
          Systemd.NotifyMessage.Errno(2),
          busError("org.freedesktop.DBus.Error.TimedOut"),
          custom("X_EMILE_STATE", "warm")
        )
        .absolve
        .flatMap(_ =>
          IO:
            assertEquals(
              receive(fd),
              List(
                "WATCHDOG=1",
                "WATCHDOG=trigger",
                "EXTEND_TIMEOUT_USEC=2000000",
                s"MAINPID=${unistd.getpid()}",
                "ERRNO=2",
                "BUSERROR=org.freedesktop.DBus.Error.TimedOut",
                "X_EMILE_STATE=warm"
              ).mkString("\n")
            )
        )
    )
  }

  test("a send to a target nothing is listening on fails with a typed error rather than blocking") {
    val gone = Systemd.NotifyTarget.Path(s"/tmp/emile-systemd-absent-${unistd.getpid()}.sock")
    Systemd
      .notifyTo(gone, Systemd.NotifyMessage.Ready)
      .either
      .absolve
      .map {
        case Left(EmileError.IO.NotFound) => ()
        case Left(EmileError.IO.System(_)) => ()
        case other => fail(s"expected a typed send failure, got: $other")
      }
      .timeout(5.seconds)
  }

  test("content that would inject a further protocol line is refused at construction") {
    assert(Systemd.NotifyMessage.Status.of("first\nREADY=1").isLeft)
    assert(Systemd.NotifyMessage.BusError.of("org.example.Failed\nREADY=1").isLeft)
    assert(Systemd.NotifyMessage.Custom.of("READY", "1").isLeft, "a private key must be namespaced")
    assert(Systemd.NotifyMessage.Custom.of("X_EMILE_KEY=x", "1").isLeft)
    assert(Systemd.NotifyMessage.Custom.of("X_EMILE_KEY", "a\nREADY=1").isLeft)
    assert(Systemd.NotifyMessage.Status.of("serving").isRight)
    assert(Systemd.NotifyMessage.Custom.of("X_EMILE_KEY", "value").isRight)
  }

  test("NOTIFY_SOCKET parses the two forms this platform serves") {
    assertEquals(Systemd.parseTarget("/run/systemd/notify"), Some(Systemd.NotifyTarget.Path("/run/systemd/notify")))
    assertEquals(Systemd.parseTarget("@emile"), Some(Systemd.NotifyTarget.Abstract("emile")))
    assertEquals(Systemd.parseTarget(""), None)
  }

  test("a form this capability cannot reach is named rather than read as no target at all") {
    val longPath = "/" + "a" * IPCAddress.SunPathMax
    val longName = "@" + "a" * IPCAddress.SunPathMax
    assertEquals(Systemd.parseTarget("vsock:2:1234"), Some(Systemd.NotifyTarget.Unsupported("vsock:2:1234")))
    assertEquals(Systemd.parseTarget("vsock-stream:2:1234"), Some(Systemd.NotifyTarget.Unsupported("vsock-stream:2:1234")))
    assertEquals(
      Systemd.parseTarget("vsock-seqpacket:2:1234"),
      Some(Systemd.NotifyTarget.Unsupported("vsock-seqpacket:2:1234"))
    )
    assertEquals(Systemd.parseTarget(longPath), Some(Systemd.NotifyTarget.Unsupported(longPath)))
    assertEquals(Systemd.parseTarget(longName), Some(Systemd.NotifyTarget.Unsupported(longName)))
  }

  test("a notification to a target this process cannot reach fails typed rather than being sent") {
    Systemd
      .notifyTo(Systemd.NotifyTarget.Unsupported("vsock:2:1234"), Systemd.NotifyMessage.Ready)
      .either
      .absolve
      .map {
        case Left(EmileError.IO.InvalidArgument(detail)) => assert(detail.contains("cannot reach"), detail)
        case other => fail(s"expected InvalidArgument, got: $other")
      }
      .timeout(5.seconds)
  }

  test("the heartbeat pings while the application reports itself healthy and completes when it does not") {
    pathReceiver.use((target, fd) =>
      val healthChecks = new java.util.concurrent.atomic.AtomicInteger(0)
      Systemd
        .heartbeatTo(target, 100.millis, IO(healthChecks.getAndIncrement() < 2))
        .absolve
        .map { _ =>
          assertEquals(receive(fd), "WATCHDOG=1")
          assertEquals(receive(fd), "WATCHDOG=1")
          assertEquals(healthChecks.get(), 3, "health is asked once more than it pings, and that answer ends it")
        }
        .timeout(10.seconds)
    )
  }

  test("an unsupervised process has no watchdog to keep, so the heartbeat returns at once") {
    Systemd.heartbeat(IO(true)).absolve.timeout(5.seconds)
  }

  test("an unsupervised process sends nothing and reports no watchdog") {
    assert(Systemd.socket.isEmpty, "the test process must not be supervised")
    assert(Systemd.watchdog.isEmpty, "the test process has no watchdog configured")
    Systemd.notify(Systemd.NotifyMessage.Ready).absolve.timeout(5.seconds)
  }

  private def status(text: String): Systemd.NotifyMessage =
    Systemd.NotifyMessage.Status.of(text).fold(e => fail(e.detail), identity)

  private def busError(name: String): Systemd.NotifyMessage =
    Systemd.NotifyMessage.BusError.of(name).fold(e => fail(e.detail), identity)

  private def custom(key: String, value: String): Systemd.NotifyMessage =
    Systemd.NotifyMessage.Custom.of(key, value).fold(e => fail(e.detail), identity)

  private def pathReceiver: Resource[IO, (Systemd.NotifyTarget, Int)] =
    Resource
      .make(IO {
        val path = Files.createTempDirectory("emile-systemd").resolve("notify.sock").toString
        (path, bindDatagram(path, abstractNs = false))
      }) { (path, fd) =>
        IO {
          unistd.close(fd): Unit
          Files.deleteIfExists(java.nio.file.Path.of(path)): Unit
        }
      }
      .map((path, fd) => (Systemd.NotifyTarget.Path(path), fd))

  private def abstractReceiver(name: String): Resource[IO, Int] =
    Resource.make(IO(bindDatagram(name, abstractNs = true)))(fd => IO(unistd.close(fd): Unit))

  // FFI: the receiver's own sockaddr_un, built here so the assertion is the exact wire bytes.
  // scalafix:off DisableSyntax

  private def bindDatagram(name: String, abstractNs: Boolean): Int =
    val fd = posixSocket.socket(posixSocket.AF_UNIX, posixSocket.SOCK_DGRAM, 0)
    assert(fd >= 0, s"receiver socket: ${libcErrno.errno}")
    val addr = stackalloc[un.sockaddr_un]()
    addr._1 = posixSocket.AF_UNIX.toUShort
    val sunPath = addr.at2.asInstanceOf[Ptr[Byte]]
    string.memset(sunPath, 0, IPCAddress.SunPathMax.toCSize): Unit
    val bytes = name.getBytes("UTF-8")
    val offset = if abstractNs then 1 else 0
    var i = 0
    while i < bytes.length do
      sunPath(offset + i) = bytes(i)
      i += 1
    val len = (2 + offset + bytes.length + (if abstractNs then 0 else 1)).toUInt
    assert(posixSocket.bind(fd, addr.asInstanceOf[Ptr[posixSocket.sockaddr]], len) == 0, s"bind: ${libcErrno.errno}")
    fd
  end bindDatagram

  private val nullAddr: Ptr[posixSocket.sockaddr] = fromRawPtr(Intrinsics.castLongToRawPtr(0L))
  private val nullLen: Ptr[posixSocket.socklen_t] = fromRawPtr(Intrinsics.castLongToRawPtr(0L))

  private def receive(fd: Int): String =
    val buf = stackalloc[Byte](4096)
    val n = posixSocket.recvfrom(fd, buf, 4096.toCSize, 0, nullAddr, nullLen)
    assert(n.toInt > 0, s"recvfrom: ${libcErrno.errno}")
    new String(Array.tabulate(n.toInt)(buf(_)), "UTF-8")

  // scalafix:on DisableSyntax

end SystemdSpec
