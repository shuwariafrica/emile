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
import scala.scalanative.libc.signal as clib
import scala.scalanative.posix.fcntl
import scala.scalanative.posix.signal as posixSignal
import scala.scalanative.posix.stdlib as posixStdlib
import scala.scalanative.posix.sys.ioctl as ioctlLib
import scala.scalanative.posix.unistd
import scala.scalanative.unsafe.*
import scala.scalanative.unsigned.*

import boilerplate.Read
import boilerplate.Slice
import boilerplate.effect.Eff
import cats.effect.IO
import cats.effect.Resource

import emile.unsafe.TtyRawRestore
import emile.unsafe.TtyRestore

// A pseudo-terminal pair (posix_openpt) is the hermetic stand-in for the probe's `script -qec`
// harness. The fatal-signal restore leg has no row: a real fatal signal terminates the test process,
// and its handler runs the same async-signal-safe uv_tty_reset_mode the tested legs use.
final class TtySpec extends EmileSuite:

  test("guess and isTty classify a terminal, a pipe, and a file") {
    ptyResource.use { pty =>
      secondaryResource(pty).use { sec =>
        pipeResource.use { (readFd, _) =>
          fileResource.use { fileFd =>
            IO {
              assertEquals(Tty.guess(sec), FdKind.Tty)
              assert(Tty.isTty(sec))
              assertEquals(Tty.guess(readFd), FdKind.Pipe)
              assert(!Tty.isTty(readFd))
              assertEquals(Tty.guess(fileFd), FdKind.File)
            }
          }
        }
      }
    }
  }

  test("open rejects a non-terminal descriptor with InvalidArgument") {
    fileResource.use { fileFd =>
      Tty
        .open(fileFd)
        .use(_ => Eff.succeed(()))
        .either
        .absolve
        .map {
          case Left(EmileError.IO.InvalidArgument(_)) => ()
          case other => fail(s"expected InvalidArgument, got: $other")
        }
        .timeout(5.seconds)
    }
  }

  test("raw mode round-trips, restoring cooked mode on release") {
    ptyResource.use { pty =>
      secondaryResource(pty).use { sec =>
        inspectResource(pty).use { inspect =>
          Tty
            .open(sec)
            .use { tty =>
              for
                original <- IO(captureTermios(inspect))
                duringRaw <- tty.raw.use(_ => IO(captureTermios(inspect))).absolve
                restored <- IO(captureTermios(inspect))
              yield
                assert(!duringRaw.sameElements(original), "raw mode changes the terminal attributes")
                assert(restored.sameElements(original), "release restores the original attributes")
            }
            .absolve
            .timeout(5.seconds)
        }
      }
    }
  }

  // In the release modes the collector stops each thread through a fault at its safepoint, and a stack
  // overflow is the runtime's own fault: the window's restore takes neither, and the terminal comes
  // back whole after both.
  test("a raw window survives collections across threads and leaves a stack overflow the program's to catch") {
    ptyResource.use { pty =>
      secondaryResource(pty).use { sec =>
        inspectResource(pty).use { inspect =>
          Tty
            .open(sec)
            .use { tty =>
              for
                original <- IO(captureTermios(inspect))
                inWindow <-
                  tty.raw.use(_ => IO.blocking((allocateAcross(4, 200000), overflows(), TtyRestore.taken(posixSignal.SIGSEGV)))).absolve
                (allocated, overflowed, segvTaken) = inWindow
                restored <- IO(captureTermios(inspect))
              yield
                assertEquals(allocated, 4L * 200000L)
                assert(overflowed, "a stack overflow in the window was not the program's StackOverflowError")
                assert(!segvTaken, "the window took the runtime's SIGSEGV")
                assert(restored.sameElements(original), "release restores the original attributes")
            }
            .absolve
            .timeout(60.seconds)
        }
      }
    }
  }

  // `threads` threads each allocating `arrays` arrays, which forces collections while all of them run.
  private def allocateAcross(threads: Int, arrays: Int): Long =
    val counted = new java.util.concurrent.atomic.AtomicLong(0L)
    val workers = List.fill(threads)(
      new Thread(() =>
        (1 to arrays).foreach { i =>
          val array = new Array[Long](16)
          array(i & 15) = i.toLong
          if array(i & 15) == i.toLong then counted.incrementAndGet(): Unit
        }
      )
    )
    workers.foreach(_.start())
    workers.foreach(_.join())
    counted.get()

  // Whether a recursion that outgrows its thread's stack ends in a StackOverflowError the thread catches.
  // Each frame reads its stack buffer after the call, so no compiler turns the recursion into a loop.
  private def overflows(): Boolean =
    val caught = new java.util.concurrent.atomic.AtomicBoolean(false)
    def deep(n: Int): Int =
      val frame = stackalloc[Long](16)
      frame(n & 15) = n.toLong
      deep(n + 1) + frame(n & 15).toInt
    val thread = new Thread(() =>
      try deep(0): Unit
      catch case _: StackOverflowError => caught.set(true)
    )
    thread.start()
    thread.join()
    caught.get()

  test("the shutdown-hook restore returns a held raw terminal to cooked mode") {
    ptyResource.use { pty =>
      secondaryResource(pty).use { sec =>
        inspectResource(pty).use { inspect =>
          Tty
            .open(sec)
            .use { tty =>
              for
                original <- IO(captureTermios(inspect))
                _ <- tty.raw.use { _ =>
                       IO {
                         assert(!captureTermios(inspect).sameElements(original), "raw mode is in force")
                         // The shutdown hook's body, run while the raw window is open, must restore the terminal.
                         TtyRawRestore.restoreOnHardExit()
                         assert(captureTermios(inspect).sameElements(original), "the hard-exit restore returns the original attributes")
                       }
                     }.absolve
              yield ()
            }
            .absolve
            .timeout(5.seconds)
        }
      }
    }
  }

  test("a second concurrent raw mode fails with ConflictingOperation") {
    ptyResource.use { pty =>
      secondaryResource(pty).use { sec =>
        Tty
          .open(sec)
          .use { tty =>
            tty.raw.use { _ =>
              tty.raw
                .use(_ => Eff.succeed(()))
                .either
                .absolve
                .map {
                  case Left(EmileError.IO.ConflictingOperation) => ()
                  case other => fail(s"expected ConflictingOperation, got: $other")
                }

            }
          }
          .absolve
          .timeout(5.seconds)
      }
    }
  }

  test("size reports the window dimensions, and 0x0 on an unsized pseudo-terminal") {
    ptyResource.use { pty =>
      secondaryResource(pty).use { sec =>
        Tty
          .open(sec)
          .use { tty =>
            for
              initial <- tty.size
              _ <- IO(setWinsize(pty.primary, 120, 40))
              updated <- tty.size.absolve
            yield
              assertEquals(initial, WinSize(0, 0))
              assertEquals(updated, WinSize(120, 40))
          }
          .absolve
          .timeout(5.seconds)
      }
    }
  }

  test("resizes emits the current size, then a fresh reading on SIGWINCH") {
    ptyResource.use { pty =>
      IO(setWinsize(pty.primary, 80, 24)) *> secondaryResource(pty).use { sec =>
        Tty
          .open(sec)
          .use { tty =>
            val watch = tty.resizes.take(2).compile.toList.absolve
            // Once the stream has emitted the current size and subscribed for SIGWINCH, resize and raise it.
            val drive = IO.sleep(300.millis) *> IO(setWinsize(pty.primary, 132, 43)) *> IO(
              clib.raise(SignalNumber.unwrap(SignalNumber.SIGWINCH)): Unit
            )
            watch.both(drive).map((sizes, _) => assertEquals(sizes, List(WinSize(80, 24), WinSize(132, 43))))
          }
          .absolve
          .timeout(5.seconds)
      }
    }
  }

  test("write emits bytes to the terminal stream") {
    ptyResource.use { pty =>
      secondaryResource(pty).use { sec =>
        Tty
          .open(sec)
          .use { tty =>
            tty.raw.use { _ =>
              for
                _ <- tty.write(Slice.of("ping".getBytes("UTF-8"), 0, 4))
                received <- IO.blocking(readFrom(pty.primary, 4))
              yield assertEquals(received, "ping")
            }
          }
          .absolve
          .timeout(5.seconds)
      }
    }
  }

  // In raw mode the terminal passes the bytes the primary side writes through unchanged.
  test("read lends the bytes the terminal received, and consume lends each chunk until the function stops it") {
    ptyResource.use { pty =>
      secondaryResource(pty).use { sec =>
        Tty
          .open(sec)
          .use { tty =>
            tty.raw.use { _ =>
              for
                _ <- IO(writeTo(pty.primary, "pong"))
                read <- tty.read((s: Slice[Read]) => Eff.succeed(new String(s.toArray, "UTF-8"))).absolve
                _ <- IO(writeTo(pty.primary, "stop"))
                seen <- IO(new java.lang.StringBuilder)
                stopped <- tty
                             .consume((s: Slice[Read]) =>
                               seen.append(new String(s.toArray, "UTF-8")): Unit
                               if seen.length >= 4 then Left(TtySpec.Stopped) else Right(())
                             )
                             .either
                             .absolve
                consumed = (stopped, seen.toString)
              yield
                assertEquals(read, Some("pong"))
                assertEquals(consumed, (Left(TtySpec.Stopped), "stop"))
            }
          }
          .absolve
          .timeout(5.seconds)
      }
    }
  }

  // Holds the master side of a pseudo-terminal pair and the path of its slave side.
  final private class Pty(val primary: Int, val secondaryPath: String)

  private def ptyResource: Resource[IO, Pty] =
    Resource.make(IO(openPty()))(pty => IO(unistd.close(pty.primary): Unit))

  // A slave-side descriptor for Tty.open; libuv reopens the terminal and duplicates over this number,
  // so the original still needs closing when the resource releases.
  private def secondaryResource(pty: Pty): Resource[IO, Int] =
    Resource.make(IO(openPath(pty.secondaryPath)))(fd => IO(unistd.close(fd): Unit))

  // A second, independent slave-side descriptor for termios inspection - device-level attributes are
  // shared with the descriptor libuv drives, so this observes raw / cooked transitions without racing it.
  private def inspectResource(pty: Pty): Resource[IO, Int] =
    Resource.make(IO(openPath(pty.secondaryPath)))(fd => IO(unistd.close(fd): Unit))

  private def pipeResource: Resource[IO, (Int, Int)] =
    Resource.make(IO(openPipe()))((readFd, writeFd) => IO(closePipe(readFd, writeFd)))

  private def fileResource: Resource[IO, Int] =
    Resource.make(IO(openDevNull()))(fd => IO(unistd.close(fd): Unit))

  // FFI: pseudo-terminal setup, the winsize struct, and raw terminal-attribute and stream reads over
  // native pointers.
  // scalafix:off DisableSyntax

  private def openPty(): Pty =
    val primary = posixStdlib.posix_openpt(fcntl.O_RDWR | fcntl.O_NOCTTY)
    if primary < 0 then throw new RuntimeException("posix_openpt failed")
    if posixStdlib.grantpt(primary) < 0 || posixStdlib.unlockpt(primary) < 0 then throw new RuntimeException("grantpt/unlockpt failed")
    new Pty(primary, fromCString(posixStdlib.ptsname(primary)))

  private def openPath(path: String): Int =
    Zone.acquire(implicit z => fcntl.open(toCString(path), fcntl.O_RDWR | fcntl.O_NOCTTY))

  private def openDevNull(): Int = fcntl.open(c"/dev/null", fcntl.O_RDONLY)

  private def openPipe(): (Int, Int) =
    val fds = stackalloc[CInt](2)
    unistd.pipe(fds): Unit
    (fds(0), fds(1))

  private def closePipe(readFd: Int, writeFd: Int): Unit =
    unistd.close(readFd): Unit
    unistd.close(writeFd): Unit

  // struct winsize { unsigned short ws_row, ws_col, ws_xpixel, ws_ypixel; }.
  private type Winsize = CStruct4[CUnsignedShort, CUnsignedShort, CUnsignedShort, CUnsignedShort]

  private def setWinsize(fd: Int, cols: Int, rows: Int): Unit =
    val ws = stackalloc[Winsize]()
    ws._1 = rows.toUShort
    ws._2 = cols.toUShort
    ws._3 = 0.toUShort
    ws._4 = 0.toUShort
    ioctlLib.ioctl(fd, PlatformFixtures.setWindowSize, ws.asInstanceOf[Ptr[Byte]]): Unit

  // The terminal attributes as an opaque byte snapshot: tcgetattr writes struct termios into an
  // over-allocated, zeroed buffer, so a byte comparison (raw differs from cooked, restore equals the
  // original) needs no struct fields - and pulls in no posixlib termios C shim, whose
  // c_ispeed / c_ospeed accessors do not link under musl.
  private def captureTermios(fd: Int): Array[Byte] =
    val size = 256
    val buf = stackalloc[Byte](size)
    var i = 0
    while i < size do
      buf(i) = 0.toByte
      i += 1
    CTermios.tcgetattr(fd, buf): Unit
    val out = new Array[Byte](size)
    i = 0
    while i < size do
      out(i) = buf(i)
      i += 1
    out

  private def readFrom(fd: Int, count: Int): String =
    val buf = stackalloc[Byte](count)
    var total = 0
    while total < count do
      val n = unistd.read(fd, buf + total, (count - total).toCSize)
      if n <= 0 then total = count
      else total += n
    val bytes = new Array[Byte](count)
    var i = 0
    while i < count do
      bytes(i) = buf(i)
      i += 1
    new String(bytes, "UTF-8")

  private def writeTo(fd: Int, text: String): Unit =
    val bytes = text.getBytes("UTF-8")
    assertEquals(unistd.write(fd, bytes.at(0), bytes.length.toCSize).toInt, bytes.length)

  // scalafix:on DisableSyntax

end TtySpec

// tcgetattr against an opaque, over-allocated buffer - avoids the posixlib termios struct binding,
// whose C shim references musl-absent c_ispeed / c_ospeed and so fails to link the musl test binary.
@extern
private object CTermios:
  def tcgetattr(fd: CInt, buf: Ptr[Byte]): CInt = extern

private object TtySpec:
  // The function's own error, which stops a consume.
  case object Stopped extends Exception("stopped") with scala.util.control.NoStackTrace
