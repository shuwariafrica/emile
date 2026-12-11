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

import java.nio.file.Path
import java.util.concurrent.TimeoutException
import scala.concurrent.Await
import scala.concurrent.duration.*

import boilerplate.effect.*
import cats.effect.IO
import cats.effect.unsafe.IORuntime
import cats.effect.unsafe.IORuntimeConfig
import fs2.Chunk
import com.comcast.ip4s.IpAddress
import com.comcast.ip4s.Ipv4Address
import com.comcast.ip4s.Port
import com.comcast.ip4s.SocketAddress

import emile.FS
import emile.LibUVPollingSystem
import emile.LoopConfig
import emile.TCP
import emile.TCPOptions

// Covers the hand-over between a loop and the pool on a one-worker runtime, where a fibre a loop
// callback completes has no other worker to be found by: it is resumed only if the worker that
// ran the callback looks at its own queue. Each row builds its own runtime and bounds its run,
// since the failure it guards against is a worker that never comes back.
final class SchedulingSpec extends munit.FunSuite:

  private val anyLoopback: SocketAddress[IpAddress] =
    SocketAddress(Ipv4Address.fromString("127.0.0.1").get, Port.fromInt(0).get)

  private def onOneWorker[A](body: IO[A]): A =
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
    val result =
      try Await.result(body.unsafeToFuture()(using runtime), 30.seconds)
      catch case _: TimeoutException => fail("the one worker did not finish in 30 s")
    runtime.shutdown()
    result
  end onOneWorker

  test("one worker resumes each fibre a threadpool completion wakes") {
    onOneWorker(FS.exists(Path.of("/")).absolve.replicateA(200)).foreach(present => assert(present))
  }

  test("one worker carries both ends of a connection") {
    val payload: Chunk[Byte] = Chunk.array("one-worker".getBytes("UTF-8"))
    val echoed: IO[List[Option[Chunk[Byte]]]] =
      TCP
        .bind(anyLoopback, TCPOptions.server)
        .use(server =>
          val serve: IO[Unit] =
            server.acceptOne
              .use(peer =>
                peer
                  .read(4096)
                  .absolve
                  .flatMap:
                    case Some(chunk) => peer.write(chunk).absolve
                    case None => IO.unit
                  .replicateA_(50)
              )
              .absolve
          val drive: IO[List[Option[Chunk[Byte]]]] =
            TCP
              .connect(server.address)
              .use(socket => (socket.write(payload).absolve *> socket.read(4096).absolve).replicateA(50))
              .absolve
          serve.start.flatMap(serving => drive <* serving.joinWithNever)
        )
        .absolve
    onOneWorker(echoed).foreach(reply => assertEquals(reply, Some(payload)))
  }

end SchedulingSpec
