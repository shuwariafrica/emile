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
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.duration.*
import scala.scalanative.libc.stdlib
import scala.scalanative.posix.fcntl
import scala.scalanative.posix.signal.SIGPIPE
import scala.scalanative.posix.sys.stat
import scala.scalanative.posix.unistd
import scala.scalanative.unsafe.*
import scala.scalanative.unsigned.*

import cats.effect.IO
import cats.effect.Resource
import fs2.Chunk
import fs2.Stream

import emile.unsafe.Callback
import emile.unsafe.LibUV
import emile.unsafe.LibUVPoller
import emile.unsafe.Poller

// SIGPIPE is held off for emile's own writes alone: a write of emile's to a peer that has gone
// reports an error and the program sees no signal, while the program's own code, even inside a
// pass that holds the signal off, keeps whatever disposition the process chose. A counting
// handler stands in for that disposition, so a signal that reaches the program is counted rather
// than ending the test binary.
final class SigPipeSpec extends EmileSuite:

  test("a pass begun with a write in flight holds SIGPIPE off emile's own callbacks") {
    counting {
      val rc = inPass(SigPipeSpec.emileCb)
      assertEquals(rc, -1, "the write to a pipe with no reader succeeded")
      assertEquals(SignalTest.emile_signal_test_handled(), 0, "SIGPIPE reached the program")
      assertEquals(SignalTest.emile_signal_test_pending(SIGPIPE), 0, "the span left SIGPIPE pending")
    }
  }

  test("the program's code in a callback keeps the process's SIGPIPE inside a held pass") {
    counting {
      inPass(SigPipeSpec.userCb): Unit
      assertEquals(SignalTest.emile_signal_test_handled(), 1, "the program's own write raised no SIGPIPE")
    }
  }

  test("a drained thunk keeps the process's SIGPIPE inside a held pass") {
    counting {
      withPoller { poller =>
        val fd = brokenPipe()
        try
          poller.writeTaken()
          assert(poller.submit(() => SigPipeSpec.writeOne(fd): Unit), "the poller refused the thunk")
          assert(poller.dispatch(), "the pass did not complete")
          poller.writeDone()
        finally unistd.close(fd): Unit
      }
      assertEquals(SignalTest.emile_signal_test_handled(), 1, "the thunk's own write raised no SIGPIPE")
    }
  }

  test("a stream write to a peer that has gone fails and raises no SIGPIPE") {
    val payload = Chunk.array("gone".getBytes("UTF-8"))
    countingIO {
      IPC
        .bind(IPCAddress.Abstract(s"emile-sigpipespec-${unistd.getpid()}-${System.nanoTime}"))
        .absolve
        .use(server =>
          for
            accepted <- server.acceptOne.absolve.use(_ => IO.unit).start
            result <- IPC
                        .connect(server.address)
                        .absolve
                        .use(client => accepted.joinWithNever *> client.write(payload).either.absolve)
          yield result
        )
        .map(result => assert(result.isLeft, s"a write to a closed peer reported $result"))
    }.map(handled => assertEquals(handled, 0, "SIGPIPE reached the program")).timeout(10.seconds)
  }

  test("a threadpool write to a pipe with no reader fails and raises no SIGPIPE") {
    countingIO {
      fifo.use(path =>
        for
          reader <- IO(Zone(fcntl.open(toCString(path), fcntl.O_RDONLY | fcntl.O_NONBLOCK)))
          _ <- IO(assert(reader >= 0, s"open of the FIFO's read end failed with $reader"))
          result <- OpenFile
                      .open(java.nio.file.Path.of(path), OpenMode.Write)
                      .absolve
                      .use(file =>
                        IO(unistd.close(reader)) *>
                          Stream.chunk(Chunk.array(Array[Byte](1))).through(file.writes).compile.drain.either.absolve
                      )
          _ <- IO(assert(result.isLeft, s"a write to a pipe with no reader reported $result"))
        yield ()
      )
    }.map(handled => assertEquals(handled, 0, "SIGPIPE reached the program")).timeout(10.seconds)
  }

  // Runs one pass on a fresh poller with a write in flight, in which `cb`'s callback writes a byte
  // to a pipe with no reader; answers the write's result.
  private def inPass(cb: LibUV.AsyncCB): Int =
    withPoller { poller =>
      val fd = brokenPipe()
      try
        val handle = stdlib.calloc(1.toCSize, LibUV.uv_handle_size(LibUV.UV_ASYNC))
        assertEquals(LibUV.uv_async_init(poller.loop, handle, cb), 0)
        val holder = new SigPipeSpec.Writer(fd)
        Poller.store(poller, handle, holder)
        poller.writeTaken()
        LibUV.uv_async_send(handle): Unit
        assert(poller.dispatch(), "the pass did not complete")
        poller.writeDone()
        holder.result.get()
      finally unistd.close(fd): Unit
    }

  private def withPoller[A](body: LibUVPoller => A): A =
    val poller = new LibUVPoller(LoopConfig.default, _ => true)
    try body(poller)
    finally poller.close()

  // The write end of a pipe whose read end is closed.
  private def brokenPipe(): CInt =
    val fds = stackalloc[CInt](2)
    assertEquals(unistd.pipe(fds), 0)
    unistd.close(fds(0)): Unit
    fds(1)

  private def counting[A](body: => A): A =
    assertEquals(SignalTest.emile_signal_test_install(SIGPIPE), 0)
    try body
    finally SignalTest.emile_signal_test_restore(SIGPIPE): Unit

  // Runs `body` under the counting handler and answers how many SIGPIPEs reached the program.
  private def countingIO(body: IO[Unit]): IO[Int] =
    Resource
      .make(IO(assertEquals(SignalTest.emile_signal_test_install(SIGPIPE), 0)))(_ => IO(SignalTest.emile_signal_test_restore(SIGPIPE): Unit))
      .use(_ => body *> IO(SignalTest.emile_signal_test_handled()))

  private def fifo: Resource[IO, String] =
    Resource.make(IO {
      val dir = Files.createTempDirectory("emile-sigpipespec")
      val path = dir.resolve("fifo").toString
      assertEquals(Zone(stat.mkfifo(toCString(path), 384.toUInt)), 0) // 0600
      path
    })(path =>
      IO {
        val file = java.nio.file.Path.of(path)
        Files.deleteIfExists(file): Unit
        Files.deleteIfExists(file.getParent): Unit
      }
    )

end SigPipeSpec

object SigPipeSpec:

  // A callback's operation: writes one byte to `fd` and keeps the write's result.
  final class Writer(fd: CInt) extends Callback:
    val result: AtomicInteger = new AtomicInteger(0)
    def fault(t: Throwable): Unit = ()
    def write(): Unit = result.set(writeOne(fd))

  def writeOne(fd: CInt): Int =
    val byte = stackalloc[Byte](1)
    unistd.write(fd, byte, 1.toCSize).toInt

  private val write: Callback => Unit =
    case writer: Writer => writer.write()
    case _ => ()

  // emile's own code, as a stream's write callback is.
  val emileCb: LibUV.AsyncCB = (handle: Ptr[Byte]) => Poller.enter(handle)(())(write)

  // The program's code, as a consume's function is.
  val userCb: LibUV.AsyncCB = (handle: Ptr[Byte]) => Poller.enterUser(handle)(())(write)

end SigPipeSpec
