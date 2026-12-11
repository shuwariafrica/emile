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

import scala.scalanative.unsafe.*

import boilerplate.effect.Eff

/** The protocol an IP socket was opened with, as the kernel reports it: an IANA protocol number for
  * TCP, UDP, UDP-Lite and SCTP, and Linux's own selector for MPTCP (262), whose packets are IP
  * protocol 6.
  */
enum IPProtocol derives CanEqual:
  case TCP, MPTCP, UDP, UDPLite, SCTP

  /** A protocol emile names no case for, carried as the platform's own number. */
  case Unlisted(code: Int)

/** A socket's address family, as the kernel reports it, with the protocol an IP family carries. */
enum SocketFamily derives CanEqual:
  case IPv4(protocol: IPProtocol)
  case IPv6(protocol: IPProtocol)

  /** A Unix-domain socket, whose family has one protocol. */
  case Unix

  /** A family emile names no case for: the platform's own numbers for it and for the protocol
    * within it, which only that family gives a meaning (a netlink socket's 6 is not TCP).
    */
  case Unlisted(code: Int, protocol: Int)

/** A socket's type, as the kernel reports it. */
enum SocketType derives CanEqual:
  case Stream, Datagram, SeqPacket

  /** A type emile names no case for, carried as the platform's own number. */
  case Unlisted(code: Int)

/** What a descriptor number names: an open descriptor, a socket or another, or none. Named through
  * this object, as `DescriptorKind.Socket`, beside the connection type `Socket`.
  */
sealed trait DescriptorKind derives CanEqual

object DescriptorKind:

  /** What an open descriptor is: a socket, or another descriptor. */
  sealed trait Open extends DescriptorKind

  /** A socket: its address family (with an IP socket's protocol), its type, and whether it listens. */
  final case class Socket(family: SocketFamily, socketType: SocketType, listening: Boolean) extends Open

  /** Any other open descriptor: a pipe or FIFO, a file, a device. */
  case object Other extends Open

  /** No open descriptor has the number. */
  case object NotOpen extends DescriptorKind

  /** What `fd` names, read from the kernel without touching it: its flags and state are left as
    * they were. Fails with [[EmileError.IO.System]] where the kernel refuses a read of an open
    * descriptor.
    */
  def read(fd: Int): Eff[EmileError.IO, DescriptorKind] =
    Eff.delay(readNow(fd).left.map(code => EmileError.IO.System(ErrorCode(code))))

  // The kind, or the negated errno of a read the kernel refused (EBADF reads as NotOpen).
  private[emile] def readNow(fd: Int): Either[Int, DescriptorKind] =
    val family = stackalloc[CInt]()
    val socketType = stackalloc[CInt]()
    val protocol = stackalloc[CInt]()
    val listening = stackalloc[CInt]()
    val answer = DescriptorNative.emile_descriptor_kind(fd, family, socketType, protocol, listening)
    fromKernel(answer, !family, !socketType, !protocol, !listening).toRight(answer)

  // emile_descriptor_kind's answer: 1 a socket, 0 any other descriptor, -EBADF not open; any other
  // negated errno is no kind.
  private[emile] def fromKernel(answer: Int, familyCode: Int, typeCode: Int, protocolCode: Int, listening: Int): Option[DescriptorKind] =
    answer match
      case 1 => Some(Socket(familyOf(familyCode, protocolCode), socketTypeOf(typeCode), listening == 1))
      case 0 => Some(Other)
      case rc if rc == -scala.scalanative.posix.errno.EBADF => Some(NotOpen)
      case _ => None

  // Linux's numbers: AF_*, SOCK_* and IP's IPPROTO_*.
  private def ip(code: Int): IPProtocol = code match
    case 6 => IPProtocol.TCP
    case 262 => IPProtocol.MPTCP
    case 17 => IPProtocol.UDP
    case 136 => IPProtocol.UDPLite
    case 132 => IPProtocol.SCTP
    case other => IPProtocol.Unlisted(other)

  private def familyOf(code: Int, protocol: Int): SocketFamily = code match
    case 1 => SocketFamily.Unix
    case 2 => SocketFamily.IPv4(ip(protocol))
    case 10 => SocketFamily.IPv6(ip(protocol))
    case other => SocketFamily.Unlisted(other, protocol)

  private def socketTypeOf(code: Int): SocketType = code match
    case 1 => SocketType.Stream
    case 2 => SocketType.Datagram
    case 5 => SocketType.SeqPacket
    case other => SocketType.Unlisted(other)

end DescriptorKind

// emile_descriptor.c.
@extern private[emile] object DescriptorNative:
  def emile_descriptor_kind(fd: CInt, family: Ptr[CInt], socketType: Ptr[CInt], protocol: Ptr[CInt], listening: Ptr[CInt]): CInt = extern
  def emile_descriptor_takes_tcp(fd: CInt, options: Ptr[CInt], n: CInt): CInt = extern
