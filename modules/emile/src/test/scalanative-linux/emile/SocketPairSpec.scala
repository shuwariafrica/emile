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

import scala.compiletime.testing.typeCheckErrors
import scala.concurrent.duration.*
import scala.scalanative.posix.unistd

import boilerplate.effect.Eff
import boilerplate.testkit.fixtures.*
import cats.effect.IO

// The pair's kind is what the platform's own local pair really is, which is what decides whether
// peer identity is available on it. Covariance would make `Socket[Nothing]` an `IPCSocket` on every
// target, so no public member may return one - the compile-time row is that guard.
final class SocketPairSpec extends EmileSuite:

  test("both ends are the kind this platform's local pair really has, and carry peer identity") {
    Socket.pair
      .use((a, b) =>
        for
          left <- a.peerIdentity
          right <- b.peerIdentity
        yield
          assertEquals(left.pid, Pid.ofUnsafe(unistd.getpid()))
          assertEquals(right.euid, Uid.ofUnsafe(unistd.geteuid().toLong))
          assert(left.isCurrentUser && right.isCurrentUser, "both ends are this process")
      )
      .absolve
      .timeout(10.seconds)
  }

  test("both ends of a pair report an unnamed address, since neither was ever bound") {
    Socket.pair
      .use((a, b) =>
        Eff.suspend:
          assertEquals(a.address, IPCAddress.Unnamed)
          assertEquals(a.peerAddress, IPCAddress.Unnamed)
          assertEquals(b.address, IPCAddress.Unnamed)
          assertEquals(b.peerAddress, IPCAddress.Unnamed)
      )
      .absolve
      .timeout(10.seconds)
  }

  test("the pair is not typed at Socket[Nothing], which covariance would make an IPCSocket anywhere") {
    assertEquals(
      typeCheckErrors("val p: boilerplate.effect.EffResource[EmileError.IO, (Socket[PairKind], Socket[PairKind])] = Socket.pair"),
      Nil
    )
    val errors = typeCheckErrors("val p: boilerplate.effect.EffResource[EmileError.IO, (Socket[Nothing], Socket[Nothing])] = Socket.pair")
    assert(errors.exists(_.message.contains("Found:")), s"Socket[Nothing] was not refused as a type mismatch: ${errors.map(_.message)}")
  }

end SocketPairSpec
