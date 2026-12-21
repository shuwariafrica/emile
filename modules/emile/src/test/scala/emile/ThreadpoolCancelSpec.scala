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

import java.io.File
import java.io.FileOutputStream
import java.nio.file.Files
import java.nio.file.Path
import java.util.concurrent.TimeoutException
import scala.concurrent.duration.*
import scala.scalanative.posix.fcntl
import scala.scalanative.posix.unistd
import scala.scalanative.unsafe.*
import scala.scalanative.unsigned.*

import boilerplate.Slice
import boilerplate.effect.Eff
import cats.effect.IO
import com.comcast.ip4s.IpAddress
import com.comcast.ip4s.Ipv4Address
import com.comcast.ip4s.Port
import com.comcast.ip4s.SocketAddress

import emile.unsafe.Routing

// A threadpool request's cancel and release against what it holds: a lent write ends only once no
// worker reads its bytes; a released file, directory or socket keeps its descriptor until the
// request using it returns; a result that holds something is released when its fibre is gone, in
// whichever order the cancel and the completion meet; and an acquisition queued behind a busy
// threadpool returns at its deadline.
final class ThreadpoolCancelSpec extends EmileSuite:

  test("a cancelled write a worker has begun ends after the write, and the pipe receives the lent bytes") {
    val lent = Array.fill[Byte](65536)(0x5a)
    Threadpool.fifo.use: path =>
      pipe(path).use: (reader, filled) =>
        OpenFile
          .open(Path.of(path), OpenMode.Write)
          .use: file =>
            for
              drain <-
                (IO.sleep(600.millis) *> IO(System.nanoTime()).flatMap(at => drainPipe(reader, filled + lent.length).map((at, _)))).start
              outcome <- file.write(Slice.of(lent)).absolve.timeout(200.millis).attempt
              ended <- IO(System.nanoTime())
              _ <- IO(java.util.Arrays.fill(lent, 0.toByte))
              drained <- drain.joinWithNever
              (drainedAt, bytes) = drained
            yield
              assert(timedOut(outcome), s"the write was not cancelled: $outcome")
              assert(ended >= drainedAt, "the cancelled write ended while a worker still read the lent bytes")
              assertEquals(bytes.drop(filled).count(_ == 0x5a.toByte), lent.length, "the pipe received bytes changed after the write ended")
          .absolve
  }

  test("a file released with a read in flight keeps its descriptor until the read returns, and refuses what follows") {
    Threadpool.fifo.use: path =>
      IO(
        Threadpool.onOneWorker(
          OpenFile
            .open(Path.of(path), OpenMode.ReadWrite)
            .absolve
            .allocated
            .flatMap: (file, release) =>
              val fd = OpenFile.descriptor(file)
              for
                read <- file.read(16).absolve.start
                _ <- IO.cede
                _ <- release
                kept <- open(fd)
                refused <- file.size.either.absolve
                _ <- IO.blocking(writeByte(path))
                delivered <- read.joinWithNever
                closed <- Threadpool.eventually(5.seconds)(open(fd))(!_)
              yield
                assert(kept, "the release closed the descriptor under the read")
                assertEquals(refused, Left(EmileError.IO.AlreadyClosed))
                assertEquals(delivered.map(_.size), Some(1), "the read in flight did not return its byte")
                assert(!closed)
        )
      )
  }

  test("a file released while a lent write is in flight closes its descriptor after the write") {
    val lent = Array.fill[Byte](65536)(0x5a)
    Threadpool.fifo.use: path =>
      pipe(path).use: (reader, filled) =>
        IO(
          Threadpool.onOneWorker(
            OpenFile
              .open(Path.of(path), OpenMode.Write)
              .absolve
              .allocated
              .flatMap: (file, release) =>
                val fd = OpenFile.descriptor(file)
                for
                  write <- file.write(Slice.of(lent)).absolve.start
                  _ <- IO.cede
                  _ <- release
                  kept <- open(fd)
                  _ <- drainPipe(reader, filled + lent.length)
                  _ <- write.joinWithNever
                  closed <- Threadpool.eventually(5.seconds)(open(fd))(!_)
                yield
                  assert(kept, "the release closed the descriptor under the lent write")
                  assert(!closed)
          )
        )
  }

  test("a list released with a readdir in flight returns at once and closes its handle after the readdir") {
    Threadpool.directory.use: dir =>
      Threadpool.fifo.use: path =>
        IO.blocking((1 to 100).foreach(i => Files.createFile(dir.resolve(s"entry-$i")): Unit)) *>
          IO(
            Threadpool.onOneWorker(
              for
                before <- Threadpool.descriptors
                // After the first batch, the worker is held, so the next readdir waits queued.
                listing =
                  FS.list(dir).zipWithIndex.evalTap((_, i) => if i == 63L then Threadpool.hold(path) else IO.unit).compile.drain.absolve
                outcome <- listing.timeout(300.millis).attempt.timeout(5.seconds)
                during <- Threadpool.descriptors
                _ <- Threadpool.release(path)
                after <- Threadpool.eventually(5.seconds)(Threadpool.descriptors)(_ <= before)
              yield
                assert(timedOut(outcome), s"the list was not cancelled: $outcome")
                assert(during > before, "the release closed the handle with a readdir in flight")
                assert(after <= before)
            )
          )
  }

  test("a socket released with a sendFile in flight keeps its descriptor until the sendFile returns") {
    val content = Array.fill[Byte](4096)(0x5a)
    Threadpool.directory.use: dir =>
      Threadpool.fifo.use: path =>
        IO.blocking(Files.write(dir.resolve("served"), content)) *>
          IO(
            Threadpool.onOneWorker(
              TCP
                .bind(anyLoopback, TCPOptions.server)
                .use(server =>
                  TCP
                    .connect(server.address)
                    .use(_ =>
                      server.accepted.head.compile.last.absolve.flatMap(accepted =>
                        OpenFile
                          .open(dir.resolve("served"))
                          .use(file =>
                            IO.fromOption(accepted)(new AssertionError("no connection was accepted"))
                              .flatMap(_.absolve.allocated)
                              .flatMap: (socket, release) =>
                                for
                                  _ <- Threadpool.hold(path)
                                  sending <- socket.sendFile(file, 0L, content.length.toLong).either.absolve.start
                                  _ <- IO.cede
                                  before <- Threadpool.sockets
                                  _ <- release
                                  during <- Threadpool.sockets
                                  _ <- Threadpool.release(path)
                                  _ <- sending.joinWithNever
                                  after <- Threadpool.eventually(5.seconds)(Threadpool.sockets)(_ < before)
                                yield
                                  assertEquals(during, before, "the release closed the socket under the sendFile")
                                  assertEquals(after, before - 1)
                          )
                          .absolve
                      )
                    )
                    .absolve
                )
                .absolve
            )
          )
  }

  test("a tempFile acquisition queued behind a busy threadpool returns at its deadline and leaves no file") {
    Threadpool.directory.use: dir =>
      Threadpool.held
        .use(_ => FS.tempFile(dir.resolve("queued-XXXXXX").toString).use(_ => IO.unit).absolve.timeout(300.millis).attempt)
        .timeout(5.seconds)
        .flatMap(outcome =>
          Threadpool
            .eventually(5.seconds)(IO.blocking(dir.toFile.list().length))(_ == 0)
            .map(_ => assert(timedOut(outcome), s"the acquisition was not cancelled: $outcome"))
        )
  }

  test("a list queued behind a busy threadpool returns at its deadline and leaves no handle") {
    Threadpool.directory.use: dir =>
      Threadpool.descriptors.flatMap: before =>
        Threadpool.held
          .use(_ => FS.list(dir).compile.drain.absolve.timeout(300.millis).attempt)
          .timeout(5.seconds)
          .flatMap(outcome =>
            Threadpool
              .eventually(5.seconds)(Threadpool.descriptors)(_ <= before)
              .map(_ => assert(timedOut(outcome), s"the list was not cancelled: $outcome"))
          )
  }

  test("a fill cancelled while queued ends only after its final callback") {
    val lent = new Array[Byte](64)
    Threadpool.fifo.use: path =>
      IO(
        Threadpool.onOneWorker(
          for
            poller <- LibUVPollingSystem.currentPoller
            _ <- Threadpool.hold(path)
            before <- Routing.onOwner(poller)(poller.outstandingReqs.size)
            outcome <- Random.fill(Slice.of(lent)).absolve.timeout(100.millis).attempt
            after <- Routing.onOwner(poller)(poller.outstandingReqs.size)
            _ <- Threadpool.release(path)
          yield
            assert(timedOut(outcome), s"the fill was not cancelled: $outcome")
            assertEquals(after, before, "the cancelled fill ended with its request still in flight")
        )
      )
  }

  test("an open whose fibre is gone before its completion closes the descriptor") {
    Threadpool.directory.use: dir =>
      IO.blocking(Files.createFile(dir.resolve("opened"))) *>
        runningOrder(dir, OpenFile.open(dir.resolve("opened")).use(_ => IO.never[Unit]).absolve.void, entries = 1)((fds, _) => fds >= 2)
  }

  test("a tempFile whose fibre is gone before its completion closes and unlinks the file") {
    Threadpool.directory.use: dir =>
      runningOrder(dir, FS.tempFile(dir.resolve("made-XXXXXX").toString).use(_ => IO.never[Unit]).absolve.void, entries = 0)((fds, made) =>
        fds >= 2 && made > 0
      )
  }

  test("a tempDirectory whose fibre is gone before its completion removes the directory") {
    Threadpool.directory.use: dir =>
      runningOrder(dir, FS.tempDirectory(dir.resolve("made-XXXXXX").toString).absolve.void, entries = 0)((fds, made) => fds >= 1 && made > 0)
  }

  test("a list whose fibre is gone before the opendir's completion closes the handle") {
    Threadpool.directory.use: dir =>
      IO.blocking(Files.createDirectory(dir.resolve("listed"))) *>
        runningOrder(dir, FS.list(dir.resolve("listed")).compile.drain.absolve, entries = 1)((fds, _) => fds >= 2)
  }

  // On one worker: the request queues behind the held threadpool worker; then, with no pass in
  // between, the worker is let go and the case waits until `shows` holds of the descriptors opened
  // since the start (the holding open's among them) and the entries `dir` holds, and cancels the
  // fibre, so the cancel meets a request libuv has finished and whose completion has not run.
  private def runningOrder(dir: Path, request: IO[Unit], entries: Int)(shows: (Int, Int) => Boolean): IO[Unit] =
    Threadpool.fifo.use: path =>
      IO(
        Threadpool.onOneWorker(
          for
            poller <- LibUVPollingSystem.currentPoller
            before <- Threadpool.descriptors
            _ <- Threadpool.hold(path)
            submitted <- Routing.onOwner(poller)(poller.outstandingReqs.size)
            fiber <- request.start
            _ <- Threadpool.eventually(5.seconds)(Routing.onOwner(poller)(poller.outstandingReqs.size))(_ > submitted)
            shown <- IO:
                       new FileOutputStream(path).close()
                       val deadline = System.nanoTime() + 5.seconds.toNanos
                       def show: Boolean = shows(new File("/proc/self/fd").list().length - before, dir.toFile.list().length - entries)
                       // scalafix:off DisableSyntax.while
                       while !show && System.nanoTime() < deadline do Thread.onSpinWait()
                       // scalafix:on DisableSyntax.while
                       show
            _ <- fiber.cancel
            descriptors <- Threadpool.eventually(5.seconds)(Threadpool.descriptors)(_ <= before)
            left <- Threadpool.eventually(5.seconds)(IO.blocking(dir.toFile.list().length))(_ <= entries)
          yield
            assert(shown, "the request's effect never showed")
            assert(descriptors <= before && left <= entries)
        )
      )

  // A FIFO's read end, opened without blocking, and its pipe filled through a second write end, so
  // a blocking write into it waits for a read; the count of bytes the filling took.
  private def pipe(path: String): cats.effect.Resource[IO, (Int, Int)] =
    cats.effect.Resource.make(IO.blocking {
      val reader = Zone(fcntl.open(toCString(path), fcntl.O_RDONLY | fcntl.O_NONBLOCK))
      val filler = Zone(fcntl.open(toCString(path), fcntl.O_WRONLY | fcntl.O_NONBLOCK))
      assert(reader >= 0 && filler >= 0, s"the FIFO's ends did not open: $reader, $filler")
      val block = stackalloc[Byte](4096)
      def fill(total: Int): Int =
        val n = unistd.write(filler, block, 4096.toCSize).toInt
        if n > 0 then fill(total + n) else total
      val filled = fill(0)
      unistd.close(filler): Unit
      (reader, filled)
    })((reader, _) => IO.blocking(unistd.close(reader): Unit))

  // Reads `total` bytes from the non-blocking `reader`, waiting for the writer between reads.
  private def drainPipe(reader: Int, total: Int): IO[Array[Byte]] =
    IO.blocking {
      val out = new Array[Byte](total)
      val deadline = System.nanoTime() + 10.seconds.toNanos
      def read(at: Int): Int =
        if at >= total || System.nanoTime() > deadline then at
        else
          val n = unistd.read(reader, out.atUnsafe(at), (total - at).toCSize).toInt
          if n > 0 then read(at + n)
          else
            Thread.sleep(1)
            read(at)
      assertEquals(read(0), total, "the pipe did not receive every byte")
      out
    }

  private def timedOut[A](outcome: Either[Throwable, A]): Boolean = outcome match
    case Left(_: TimeoutException) => true
    case _ => false

  private def open(fd: Int): IO[Boolean] = IO.blocking(new File(s"/proc/self/fd/$fd").exists())

  private def writeByte(path: String): Unit =
    val writer = Zone(fcntl.open(toCString(path), fcntl.O_WRONLY | fcntl.O_NONBLOCK))
    assert(writer >= 0, s"the FIFO's write end did not open: $writer")
    val one = stackalloc[Byte]()
    !one = 1
    unistd.write(writer, one, 1.toCSize): Unit
    unistd.close(writer): Unit

  private val anyLoopback: SocketAddress[IpAddress] =
    SocketAddress(Ipv4Address.fromString("127.0.0.1").get, Port.fromInt(0).get)

end ThreadpoolCancelSpec
