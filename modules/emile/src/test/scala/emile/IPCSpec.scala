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

import boilerplate.effect.Eff
import cats.effect.IO
import cats.effect.Resource
import fs2.Chunk

// IPC.bind / IPC.connect / accepted and the IPCSocket surface end to end: the read-and-write round
// trip, the streaming one, an address refusal, the guard on a released server, and the local socket
// pair. Every address comes from PlatformFixtures, so the forms that differ between platforms - the
// abstract namespace, socket-file permissions, the identity the kernel attests - are in the suite
// beside the platform's own sources.
final class IPCSpec extends EmileSuite:

  private val nameCounter = new AtomicInteger(0)

  private def uniqueName: String = s"emile-ipcspec-${nameCounter.incrementAndGet()}"

  test("server-client echo via read + write") {
    val payload: Chunk[Byte] = Chunk.array("hello, ipc!".getBytes("UTF-8"))
    socketDir
      .use(dir =>
        IPC
          .bind(PlatformFixtures.ipcAddress(dir, uniqueName))
          .use(server => echoRoundTrip(server, payload))
          .absolve
      )
      .timeout(5.seconds)
  }

  test("server streams the payload through a pipe echo") {
    val payload: Chunk[Byte] = Chunk.array("streaming-ipc-payload".getBytes("UTF-8"))
    socketDir
      .use(dir =>
        IPC
          .bind(PlatformFixtures.ipcAddress(dir, uniqueName))
          .use(server => streamingEcho(server, payload))
          .absolve
      )
      .timeout(5.seconds)
  }

  test("an operation on a released server fails with AlreadyClosed, not a use-after-free") {
    socketDir
      .use(dir =>
        IPC
          .bind(PlatformFixtures.ipcAddress(dir, uniqueName))
          .use(server => Eff.succeed(server))
          .absolve
          .flatMap(leaked =>
            leaked.acceptOne.use(_ => Eff.succeed(())).either.absolve.map {
              case Left(EmileError.IO.AlreadyClosed) => ()
              case other => fail(s"expected AlreadyClosed, got: $other")
            }
          )
      )
      .timeout(5.seconds)
  }

  test("an accept parked when the server releases is completed rather than left waiting") {
    socketDir
      .use(dir =>
        IPC
          .bind(PlatformFixtures.ipcAddress(dir, uniqueName))
          .use(server => server.acceptOne.use(_ => Eff.unit).either.absolve.start.flatMap(fibre => IO.sleep(200.millis).as(fibre)))
          .absolve
          .flatMap(fibre => fibre.joinWithNever.timeout(10.seconds))
          .map {
            case Left(EmileError.IO.AlreadyClosed) => ()
            case other => fail(s"expected AlreadyClosed, got: $other")
          }
      )
      .timeout(15.seconds)
  }

  test("pair exchanges bytes in both directions and closes both ends on release") {
    Socket.pair
      .use { pair =>
        val (a, b) = pair

        for
          _ <- a.write(Chunk.array("ping".getBytes("UTF-8"))).absolve
          atB <- b.read(4).absolve
          _ <- b.write(Chunk.array("pong".getBytes("UTF-8"))).absolve
          atA <- a.read(4).absolve
          _ <- IO(assertEquals(atB.fold(List.empty[Byte])(_.toList), "ping".getBytes("UTF-8").toList))
          _ <- IO(assertEquals(atA.fold(List.empty[Byte])(_.toList), "pong".getBytes("UTF-8").toList))
        yield ()

      }
      .absolve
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

  private def streamingEcho(server: IPCServer, payload: Chunk[Byte]): IO[Unit] =
    val srvWork: IO[Unit] =
      server.accepted
        .evalMap(_.use(socket => socket.reads.through(socket.writes).compile.drain.flatMap(_ => socket.endOfOutput)))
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
            _ <- socket.endOfOutput.absolve
            echo <- socket.reads.compile.to(Chunk).absolve
            _ <- IO(assertEquals(echo.toList, payload.toList))
          yield ()
        )
        .absolve

    srvWork.background.use(_ => cliWork)
  end streamingEcho

  // libuv unlinks a bound socket file on release, so the directory is normally empty by now; remove
  // any residue and the directory itself.
  private def socketDir: Resource[IO, Path] =
    Resource.make(IO(Files.createTempDirectory("emile-ipcspec")))(dir => IO.blocking(deleteDir(dir)))

  private def deleteDir(dir: Path): Unit =
    val entries = Files.list(dir)
    try entries.forEach(entry => Files.deleteIfExists(entry): Unit)
    finally entries.close()
    Files.deleteIfExists(dir): Unit

end IPCSpec
