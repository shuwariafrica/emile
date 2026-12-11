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
import scala.jdk.CollectionConverters.*
import scala.scalanative.posix.sys.socket as sockets
import scala.scalanative.unsafe.*

import cats.effect.IO
import com.comcast.ip4s.IpAddress
import com.comcast.ip4s.Ipv6Address
import com.comcast.ip4s.Port
import com.comcast.ip4s.SocketAddress

// An IPv6 group's interface reaches the kernel by index, whether the zone gives an index or a name:
// each membership call and the multicast interface land on `lo` (index 1) as the kernel's own
// tables list them, and an interface that names none is refused.
final class MulticastLinuxSpec extends EmileSuite:

  private val group = Ipv6Address.fromString("ff02::4242").get
  private val sourceGroup = Ipv6Address.fromString("ff3e::8000:1234").get
  private val source = Ipv6Address.fromString("::1").get
  private val byIndex = Ipv6Address.fromString("::%1").get
  private val byName = Ipv6Address.fromString("::%lo").get
  private val anyV6: SocketAddress[IpAddress] = SocketAddress(Ipv6Address.fromString("::").get, Port.fromInt(0).get)

  test("an IPv6 group joined by index and left by name is listed on lo, then gone") {
    UDP
      .bind(anyV6)
      .use(socket =>
        for
          _ <- socket.join(group, Some(byIndex)).absolve
          joined <- table("igmp6")
          _ <- socket.leave(group, Some(byName)).absolve
          left <- table("igmp6")
        yield
          assert(joined.exists(listed(_, "ff020000000000000000000000004242")), "the join did not land on lo")
          assert(!left.exists(listed(_, "ff020000000000000000000000004242")), "the leave did not drop the group from lo")
      )
      .absolve
      .timeout(5.seconds)
  }

  test("a source's membership joined and left by index is listed on lo, then gone") {
    val row = "ff3e0000000000000000000080001234 00000000000000000000000000000001"
    UDP
      .bind(anyV6)
      .use(socket =>
        for
          _ <- socket.joinSource(sourceGroup, source, Some(byIndex)).absolve
          joined <- table("mcfilter6")
          _ <- socket.leaveSource(sourceGroup, source, Some(byIndex)).absolve
          left <- table("mcfilter6")
        yield
          assert(joined.exists(listed(_, row)), "the source's join did not land on lo")
          assert(!left.exists(listed(_, row)), "leaveSource did not drop the source's membership")
      )
      .absolve
      .timeout(5.seconds)
  }

  test("the multicast interface given by name is set to its index") {
    val seen = new AtomicInteger(-1)
    UDP
      .bind(anyV6)
      .use(socket =>
        socket.setMulticastInterface(byName) *>
          UDPSocketCore.onDescriptor(UDPSocket.state(socket)) { fd =>
            val value = stackalloc[CInt]()
            val length = stackalloc[sockets.socklen_t]()
            !length = sizeof[CInt].toUInt
            assertEquals(sockets.getsockopt(fd, IPv6, MulticastIf, value.asInstanceOf[Ptr[Byte]], length), 0) // scalafix:ok DisableSyntax.asInstanceOf
            seen.set(!value)
            Right(())
          }
      )
      .absolve
      .map(_ => assertEquals(seen.get(), 1, "the multicast interface is not lo"))
      .timeout(5.seconds)
  }

  test("an interface that names no interface, and an IPv6 interface with no zone, are refused") {
    UDP
      .bind(anyV6)
      .use(socket =>
        for
          unknown <- socket.join(group, Some(Ipv6Address.fromString("::%nosuchif0").get)).either.absolve
          unzoned <- socket.join(group, Some(source)).either.absolve
        yield
          assert(refused(unknown), s"an unknown interface gave $unknown")
          assert(refused(unzoned), s"an interface with no zone gave $unzoned")
      )
      .absolve
      .timeout(5.seconds)
  }

  private def refused(outcome: Either[EmileError.IO, Unit]): Boolean = outcome match
    case Left(_: EmileError.IO.InvalidArgument) => true
    case _ => false

  // IPPROTO_IPV6 and IPV6_MULTICAST_IF.
  private inline val IPv6 = 41
  private inline val MulticastIf = 17

  // A /proc/net table's rows, each as its whitespace-separated fields.
  private def table(name: String): IO[List[List[String]]] =
    IO.blocking(Files.readAllLines(Path.of(s"/proc/net/$name")).asScala.toList.map(_.trim.split("\\s+").toList))

  // Whether a row lists `entry` (one field, or several joined by a space) on lo, index 1.
  private def listed(row: List[String], entry: String): Boolean =
    row.take(2) == List("1", "lo") && row.mkString(" ").contains(entry)

end MulticastLinuxSpec
