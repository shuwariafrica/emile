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
import scala.concurrent.Await
import scala.concurrent.duration.*
import scala.scalanative.libc.stdlib
import scala.scalanative.posix.sys.stat
import scala.scalanative.posix.unistd
import scala.scalanative.unsafe.*
import scala.scalanative.unsigned.*

import cats.effect.IO
import cats.effect.Resource
import cats.effect.unsafe.IORuntime
import cats.effect.unsafe.IORuntimeConfig

import emile.unsafe.LibUV
import emile.unsafe.LibUVPoller
import emile.unsafe.Poller
import emile.unsafe.RequestCompletion
import emile.unsafe.Routing

// What the threadpool cases share. The emile module's test runtime runs libuv's threadpool with one
// worker (UV_THREADPOOL_SIZE=1), so a request submitted while that worker is held waits queued.
object Threadpool:

  // The worker held by an open of a FIFO no writer has opened, until the resource releases.
  def held: Resource[IO, Unit] =
    fifo.flatMap(path => Resource.make(hold(path))(_ => release(path)))

  // Opens a writer on `path`, which lets the held open return; the completion closes its descriptor.
  def release(path: String): IO[Unit] = IO.blocking(new FileOutputStream(path).close())

  def fifo: Resource[IO, String] =
    Resource.make(IO.blocking(makeFifo()))(path => IO.blocking(new File(path).delete(): Unit))

  // Submits the open on the current loop before it returns, so a request submitted after it queues.
  def hold(path: String): IO[Unit] =
    LibUVPollingSystem.currentPoller.flatMap(poller => Routing.onOwner(poller)(submitHold(poller, path)))

  private def submitHold(poller: LibUVPoller, path: String): Unit =
    val req = stdlib.calloc(1.toCSize, LibUV.uv_req_size(LibUV.UV_FS))
    val holder = RequestCompletion(
      r =>
        val fd = LibUV.uv_fs_get_result(r).toInt
        if fd >= 0 then unistd.close(fd): Unit
      ,
      _ => ()
    )
    Poller.storeWork(poller, req, holder): Unit
    val rc = Zone(LibUV.uv_fs_open(poller.loop, req, toCString(path), LibUV.UV_FS_O_RDONLY, 0, FS.fsDeliveryCb))
    if rc < 0 then throw new IllegalStateException(s"the holding open was refused: $rc") // scalafix:ok DisableSyntax.throw

  private def makeFifo(): String =
    val path = s"/tmp/emile-threadpool-fifo-${System.nanoTime}"
    val rc = Zone(stat.mkfifo(toCString(path), 384.toUInt)) // 0600
    if rc != 0 then throw new IllegalStateException(s"mkfifo failed with $rc") // scalafix:ok DisableSyntax.throw
    path

  // The process's open descriptors, and those that are sockets.
  def descriptors: IO[Int] = IO.blocking(new File("/proc/self/fd").list().length)

  def sockets: IO[Int] =
    IO.blocking(
      new File("/proc/self/fd")
        .listFiles()
        .count(link => scala.util.Try(Files.readSymbolicLink(link.toPath).toString.startsWith("socket:")).getOrElse(false))
    )

  // Polls `observe` until `done` holds, failing at `bound` with what was last seen.
  def eventually[A](bound: FiniteDuration)(observe: IO[A])(done: A => Boolean): IO[A] =
    def loop(deadline: Long): IO[A] =
      observe.flatMap: seen =>
        if done(seen) then IO.pure(seen)
        else if System.nanoTime() > deadline then IO.raiseError(new AssertionError(s"still $seen after $bound"))
        else IO.sleep(10.millis) *> loop(deadline)
    IO(System.nanoTime() + bound.toNanos).flatMap(loop)

  // A temporary directory, removed with what it holds.
  def directory: Resource[IO, Path] =
    Resource.make(IO.blocking(Files.createTempDirectory("emile-threadpool")))(dir =>
      IO.blocking {
        Option(dir.toFile.listFiles()).foreach(_.foreach(entry => entry.delete(): Unit))
        Files.deleteIfExists(dir): Unit
      }
    )

  // Runs `body` on a runtime of one cats-effect worker, whose loop runs a pass only between fibres:
  // what that worker runs without yielding holds every completion back.
  def onOneWorker[A](body: IO[A]): A =
    val (compute, api, computeDown) =
      IORuntime.createWorkStealingComputeThreadPool(threads = 1, pollingSystem = LibUVPollingSystem(LoopConfig.default))
    val (blocking, blockingDown) = IORuntime.createDefaultBlockingExecutionContext()
    val runtime = IORuntime(
      compute,
      blocking,
      compute,
      List(api),
      () =>
        computeDown()
        blockingDown()
      ,
      IORuntimeConfig()
    )
    try Await.result(body.unsafeToFuture()(using runtime), 30.seconds)
    finally runtime.shutdown()
  end onOneWorker

end Threadpool
