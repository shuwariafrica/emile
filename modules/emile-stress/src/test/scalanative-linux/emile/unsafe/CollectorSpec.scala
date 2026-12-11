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
package emile.unsafe

import java.util.concurrent.atomic.AtomicBoolean
import scala.annotation.tailrec
import scala.concurrent.duration.*

import cats.effect.IO
import cats.effect.Ref
import cats.effect.Resource
import cats.syntax.all.*
import fs2.Chunk
import fs2.Stream
import com.comcast.ip4s.IpAddress
import com.comcast.ip4s.Ipv4Address
import com.comcast.ip4s.Port
import com.comcast.ip4s.SocketAddress

import emile.TCP
import emile.TCPOptions
import emile.TCPSocket

// Covers the collector's view of a thread running libuv callbacks. Collections forced from another
// thread every millisecond land while callbacks on every loop box and allocate, so a callback the
// collector does not see as running allocates against a collection in progress and reads back a
// value that is not the one it stored.
final class CollectorSpec extends StressSuite:

  override def munitIOTimeout: Duration = 3.minutes

  private val rounds = 5
  private val connections = 200

  private val anyLoopback: SocketAddress[IpAddress] =
    SocketAddress(Ipv4Address.fromString("127.0.0.1").get, Port.fromInt(0).get)

  private val payload: Chunk[Byte] = Chunk.array("collector-storm".getBytes("UTF-8"))

  test("libuv callbacks stay sound while another thread forces collections") {
    collecting.surround(
      (1 to rounds).toList.traverse_(round =>
        storm.flatMap(counts => IO(assertEquals(counts, (accepted = connections, echoed = connections), s"round $round")))
      )
    )
  }

  // One round: a connection storm against per-worker listeners, each connection echoing the payload
  // both ways.
  private def storm: IO[(accepted: Int, echoed: Int)] =
    TCP
      .bindPerWorker(anyLoopback, TCPOptions.server)
      .use { pool =>
        for
          shutdown <- IO.deferred[Unit]
          accepted <- Ref[IO].of(0)
          serving <- pool.serve(64, shutdown.get)(socket => accepted.update(_ + 1) *> echo(socket))(_ => IO.unit).absolve.start
          echoed <- Stream
                      .emits(0 until connections)
                      .covary[IO]
                      .parEvalMapUnordered(32)(_ => roundTrip(pool.addresses.head))
                      .filter(_ == payload.toList)
                      .compile
                      .count
          _ <- shutdown.complete(())
          _ <- serving.join.timeout(20.seconds)
          total <- accepted.get
        yield (accepted = total, echoed = echoed.toInt)
      }
      .absolve

  private def echo(socket: TCPSocket): IO[Unit] =
    socket
      .read(payload.size)
      .absolve
      .flatMap:
        case Some(chunk) => socket.write(chunk).absolve
        case None => IO.unit

  private def roundTrip(address: SocketAddress[IpAddress]): IO[List[Byte]] =
    TCP
      .connect(address)
      .use(socket => socket.write(payload).absolve *> socket.read(payload.size).absolve.map(_.fold(List.empty[Byte])(_.toList)))
      .absolve

  // A daemon thread that forces a collection, then sleeps a millisecond, until released.
  private val collecting: Resource[IO, Unit] =
    Resource
      .make(IO {
        val running = new AtomicBoolean(true)
        @tailrec def collect(): Unit =
          if running.get() then
            System.gc()
            Thread.sleep(1)
            collect()
        val thread = new Thread(() => collect(), "emile-forced-collections")
        thread.setDaemon(true)
        thread.start()
        (running, thread)
      })((running, thread) => IO.blocking { running.set(false); thread.join() })
      .void

end CollectorSpec
