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

import scala.annotation.tailrec
import scala.scalanative.libc.stdlib
import scala.scalanative.posix.netdb
import scala.scalanative.posix.netdbOps.addrinfoOps
import scala.scalanative.posix.sys.socket
import scala.scalanative.unsafe.CInt
import scala.scalanative.unsafe.CString
import scala.scalanative.unsafe.Ptr
import scala.scalanative.unsafe.fromCString
import scala.scalanative.unsafe.sizeof
import scala.scalanative.unsigned.*

import boilerplate.CText
import boilerplate.effect.Eff
import cats.data.NonEmptyList
import cats.effect.IO
import com.comcast.ip4s.Host
import com.comcast.ip4s.Hostname
import com.comcast.ip4s.IDN
import com.comcast.ip4s.IpAddress
import com.comcast.ip4s.Ipv6Address
import com.comcast.ip4s.Port
import com.comcast.ip4s.SocketAddress

import emile.unsafe.Callback
import emile.unsafe.LibUV
import emile.unsafe.LibUVPoller
import emile.unsafe.Poller
import emile.unsafe.Routing
import emile.unsafe.SockAddr
import emile.unsafe.ZoneLookup
import emile.unsafe.Zones

/** Forward and reverse name resolution over libuv's asynchronous `getaddrinfo` / `getnameinfo`.
  * Resolution order follows the platform resolver. Lookups run on libuv's process-wide worker
  * threadpool - shared with file I/O across every loop, four threads by default - so set
  * `UV_THREADPOOL_SIZE` in the environment before startup when concurrent resolutions saturate it.
  */
object DNS:

  /** Resolves host text, as a program reads it from configuration, to the socket addresses it
    * serves at `port`; the result is non-empty. The text is an IP literal every reader reads as one
    * address (ASCII, no part with a leading zero; an IPv6 one may carry `%zone`), which resolves to
    * that address with no query, or a resolver name (labels of letters, digits, `-` and `_`, so
    * `_gateway` and service labels resolve). Anything else is refused as
    * [[EmileError.DNS.InvalidName]], saying what the text is: among it every numeric form C's
    * resolvers read as an address other than such a literal (`127.1`, `0x7f000001`, `0177.0.0.1`),
    * and text holding non-ASCII - pass a name's A-labels (its `xn--` form).
    */
  def resolve(name: String, port: Port): Eff[EmileError.DNS, NonEmptyList[SocketAddress[IpAddress]]] =
    checked(name).flatMap {
      case ResolverText.Literal(address, zone) => literal(address, zone, port)
      case ResolverText.Name(text) => lookup(text, port, name)
    }

  /** Resolves host text to its IP addresses, as [[resolve(name:String,port:* resolve]] takes it;
    * the result is non-empty.
    */
  def resolve(name: String): Eff[EmileError.DNS, NonEmptyList[IpAddress]] =
    resolve(name, Port.Wildcard).map(_.map(_.host))

  /** Resolves a host the program holds as an ip4s value. An address resolves to itself with no
    * query. A name's text takes the rule of the text door, so this resolves no name that door
    * refuses. An address ip4s parsed from text carries ip4s's reading of it, which C's readers may
    * not share (ip4s reads `0177.0.0.1` as 177.0.0.1, C as 127.0.0.1): a program holding text
    * passes it to the text door.
    */
  def resolve(host: Host, port: Port): Eff[EmileError.DNS, NonEmptyList[SocketAddress[IpAddress]]] =
    host match
      case address: IpAddress => Eff.succeed(NonEmptyList.one(SocketAddress(address, port)))
      case name: Hostname => resolve(name.toString, port)
      case name: IDN => resolve(name.toString, port)

  /** Resolves a host name the program holds as an ip4s value to its IP addresses, as
    * [[resolve(host:com\.comcast\.ip4s\.Host,port:* resolve]] takes it.
    */
  def resolve(host: Hostname): Eff[EmileError.DNS, NonEmptyList[IpAddress]] =
    resolve(host.toString)

  /** The name the system's resolver gives `addr`, as the resolver gives it and unchecked: a hosts
    * file may hold names a resolver name would not be. Text from outside, to be escaped before a
    * shell or a page takes it.
    */
  def reverse(addr: IpAddress): Eff[EmileError.DNS, String] =
    Eff.attempt(LibUVPollingSystem.currentPoller.flatMap(getNameInfo(_, addr)), EmileError.DNS.Unexpected(_))

  // ip4s's part of the resolver rule.
  private object Ip4sVocabulary extends Vocabulary[IpAddress]:
    def parse(text: String): Option[IpAddress] = IpAddress.fromString(text)
    def zoned(address: IpAddress): Boolean = address.fold(_ => false, _ => true)

  // The rule runs on the offload lane, every text: its cost is bounded, but a literal's check costs
  // about a loop's whole budget.
  private def checked(text: String): Eff[EmileError.DNS, ResolverText[IpAddress]] =
    Eff
      .attempt(
        LibUVPollingSystem.currentOffload.flatMap(lane => IO(ResolverRule.check(text, Ip4sVocabulary)).evalOn(lane)),
        EmileError.DNS.Unexpected(_)
      )
      .flatMap(_.fold(detail => Eff.fail(EmileError.DNS.InvalidName(detail)), Eff.succeed(_)))

  // A literal resolves to the address the rule read, with no query and so no text in C. Its zone is
  // looked up on the lane, as the check was.
  private def literal(
    address: IpAddress,
    zone: Option[String],
    port: Port
  ): Eff[EmileError.DNS, NonEmptyList[SocketAddress[IpAddress]]] =
    zone.fold(Eff.succeed(NonEmptyList.one(SocketAddress(address, port)))) { z =>
      Eff
        .attempt(LibUVPollingSystem.currentOffload.flatMap(lane => IO(scope(z)).evalOn(lane)), EmileError.DNS.Unexpected(_))
        .flatMap(_.fold(Eff.fail(_), _ => Eff.succeed(NonEmptyList.one(SocketAddress(zoned(address, z), port)))))
    }

  private def zoned(address: IpAddress, zone: String): IpAddress =
    address.fold(identity, (v6: Ipv6Address) => v6.withScopeId(zone))

  // A zone of digits is an index, unless an interface has that name, which getaddrinfo reads first:
  // text with two readings, refused. Any other zone names an interface, looked up through C text; one
  // that names none is refused, and a lookup that itself failed is the system's error.
  private def scope(zone: String): Either[EmileError.DNS, Unit] =
    CTexts.of("zone", zone)(EmileError.DNS.InvalidName(_)).flatMap { text =>
      val digits = zone.forall(c => c >= '0' && c <= '9')
      Zones.index(text) match
        case ZoneLookup.Found(_) if digits =>
          Left(EmileError.DNS.InvalidName(s"the zone \"${ResolverRule.shown(zone)}\" names an interface and an index"))
        case ZoneLookup.Found(_) => Right(())
        case ZoneLookup.NoInterface if digits =>
          zone.toIntOption.toRight(EmileError.DNS.InvalidName("a zone index out of range")).map(_ => ())
        case ZoneLookup.NoInterface =>
          Left(EmileError.DNS.InvalidName(s"the zone \"${ResolverRule.shown(zone)}\" names no interface"))
        case ZoneLookup.Failed(code) => Left(EmileError.DNS.System(code))
    }

  private def lookup(name: String, port: Port, label: String): Eff[EmileError.DNS, NonEmptyList[SocketAddress[IpAddress]]] =
    CTexts
      .of("name", name)(EmileError.DNS.InvalidName(_))
      .flatMap(n => CTexts.of("port", port.value.toString)(EmileError.DNS.InvalidName(_)).map((n, _))) match
      case Left(refused) => Eff.fail(refused)
      case Right((node, service)) =>
        Eff.attempt(LibUVPollingSystem.currentPoller.flatMap(getAddrInfo(_, node, service, label)), EmileError.DNS.Unexpected(_))

  // A getaddrinfo's completion: libuv's status and the result list, freed after it runs.
  final private class AddrInfoCompletion(val complete: (Int, Ptr[Byte]) => Unit, fail: Throwable => Unit, @scala.annotation.unused keep: Any)
      extends Callback:
    def fault(t: Throwable): Unit = fail(t)

  // A getnameinfo's completion: libuv's status and the host name, which points into the request.
  final private class NameInfoCompletion(val complete: (Int, CString) => Unit, fail: Throwable => Unit) extends Callback:
    def fault(t: Throwable): Unit = fail(t)

  private def getAddrInfo(
    poller: LibUVPoller,
    node: CText,
    service: CText,
    label: String
  ): IO[NonEmptyList[SocketAddress[IpAddress]]] =
    IO.async[NonEmptyList[SocketAddress[IpAddress]]]: cb =>
      Routing.onOwner(poller):
        val req = allocRequest(LibUV.UV_GETADDRINFO)
        val completion = AddrInfoCompletion(
          (status, res) =>
            cb(
              if status < 0 then Left(DNSMapping.fromCode(ErrorCode(status), label))
              else NonEmptyList.fromList(collectAddresses(res)).toRight(EmileError.DNS.UnknownHost(label))
            ),
          t => cb(Left(EmileError.DNS.Unexpected(t))),
          (node, service)
        )
        Poller.storeReq(poller, req, completion, cancellable = true)
        val rc = startGetAddrInfo(poller, req, node, service)
        if rc < 0 then
          Poller.unstoreReq(poller, req)
          stdlib.free(req)
          cb(Left(DNSMapping.fromCode(ErrorCode(rc), label)))
          None
        else
          // Cancellation cancels the queued getaddrinfo; its callback then fires UV_ECANCELED.
          Some(Routing.onOwner(poller)(LibUV.uv_cancel(req): Unit))

  private def getNameInfo(poller: LibUVPoller, addr: IpAddress): IO[String] =
    IO.async[String]: cb =>
      Routing.onOwner(poller):
        val req = allocRequest(LibUV.UV_GETNAMEINFO)
        val completion = NameInfoCompletion(
          (status, hostname) =>
            cb(if status < 0 then Left(DNSMapping.fromCode(ErrorCode(status), addr.toString)) else Right(fromCString(hostname))),
          t => cb(Left(EmileError.DNS.Unexpected(t)))
        )
        Poller.storeReq(poller, req, completion, cancellable = true)
        startGetNameInfo(poller, req, addr) match
          case Left(refused) =>
            Poller.unstoreReq(poller, req)
            stdlib.free(req)
            cb(Left(refused))
            None
          case Right(rc) if rc < 0 =>
            Poller.unstoreReq(poller, req)
            stdlib.free(req)
            cb(Left(DNSMapping.fromCode(ErrorCode(rc), addr.toString)))
            None
          case Right(_) => Some(Routing.onOwner(poller)(LibUV.uv_cancel(req): Unit))

  // uv_getaddrinfo_cb: the completion reads the list; then the list and the request are freed.
  private val gaiCb: LibUV.GetAddrInfoCB = (req: Ptr[Byte], status: CInt, res: Ptr[Byte]) =>
    Poller.enterFinalReq(req) {
      LibUV.uv_freeaddrinfo(res)
      stdlib.free(req)
    } {
      case completion: AddrInfoCompletion => completion.complete(status, res)
      case _ => ()
    }

  // uv_getnameinfo_cb: the host name points into the request, so the completion runs before it is freed.
  private val niCb: LibUV.GetNameInfoCB = (req: Ptr[Byte], status: CInt, hostname: CString, _: CString) =>
    Poller.enterFinalReq(req)(stdlib.free(req)) {
      case completion: NameInfoCompletion => completion.complete(status, hostname)
      case _ => ()
    }

  // FFI: request allocation (null calloc result is OOM, surfaced by a throw), the addrinfo
  // hints/result struct reinterpretations, and the null-terminated result-list walk.
  // scalafix:off DisableSyntax
  private def allocRequest(reqType: Int): Ptr[Byte] =
    val req = stdlib.calloc(1.toCSize, LibUV.uv_req_size(reqType))
    if req == null then throw new OutOfMemoryError("emile: libuv request allocation failed")
    else req

  private def startGetAddrInfo(poller: LibUVPoller, req: Ptr[Byte], node: CText, service: CText): Int =
    val hints = stdlib.calloc(1.toCSize, sizeof[netdb.addrinfo])
    val ai = hints.asInstanceOf[Ptr[netdb.addrinfo]]
    // AI_ADDRCONFIG: return a family's addresses only when the host has an interface configured for
    // it, so an IPv4-only host is not handed AAAA records it cannot reach.
    ai._1 = netdb.AI_ADDRCONFIG
    ai._3 = socket.SOCK_STREAM
    val rc = LibUV.uv_getaddrinfo(poller.loop, req, gaiCb, node.unsafePtr, service.unsafePtr, hints)
    stdlib.free(hints)
    rc

  // Right: libuv's code; Left: an address whose zone C cannot be handed.
  private def startGetNameInfo(poller: LibUVPoller, req: Ptr[Byte], addr: IpAddress): Either[EmileError.DNS, Int] =
    val storage = stdlib.calloc(1.toCSize, SockAddr.storageSize.toCSize)
    val rc = SockAddr
      .write(SocketAddress(addr, Port.Wildcard), storage)
      .left
      .map(EmileError.DNS.InvalidName(_))
      // NI_NAMEREQD: fail (EAI_NONAME) when the address has no reverse record, rather than returning
      // its numeric text as though it were a host name.
      .map(_ => LibUV.uv_getnameinfo(poller.loop, req, niCb, storage, netdb.NI_NAMEREQD))
    stdlib.free(storage)
    rc

  private def collectAddresses(res: Ptr[Byte]): List[SocketAddress[IpAddress]] =
    walkAddrinfo(res.asInstanceOf[Ptr[netdb.addrinfo]], Nil)

  @tailrec
  private def walkAddrinfo(
    node: Ptr[netdb.addrinfo],
    acc: List[SocketAddress[IpAddress]]
  ): List[SocketAddress[IpAddress]] =
    if node == null then acc.reverse
    else
      // ai_addr and ai_next through posixlib's accessors: the BSD and Windows layouts swap
      // ai_addr with ai_canonname, and the accessors resolve that at link time.
      val entry = SockAddr.read(node.ai_addr.asInstanceOf[Ptr[Byte]])
      walkAddrinfo(node.ai_next, entry.fold(acc)(_ :: acc))
  // scalafix:on DisableSyntax

end DNS
