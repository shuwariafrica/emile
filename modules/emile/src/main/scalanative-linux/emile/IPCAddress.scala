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

import java.nio.charset.StandardCharsets
import scala.annotation.tailrec
import scala.scalanative.unsafe.*
import scala.scalanative.unsigned.*

import boilerplate.ValueCodec

/** The address of an [[IPC$ IPC]] endpoint on this platform - the kind-indexed address an
  * [[IPCSocket]] / [[IPCServer]] carries.
  */
enum IPCAddress derives CanEqual:

  /** A Unix-domain socket path in the filesystem. */
  case Path(value: String)

  /** A Linux abstract-namespace name - bound and connected with no filesystem entry, so it leaves
    * no residue and needs no path permissions. Its UTF-8 bytes are the name, U+0000 included; a
    * name holding an unpaired surrogate, which has no UTF-8 encoding, is refused.
    */
  case Abstract(name: String)

  /** Bind a kernel-assigned abstract name, reported back as [[Abstract]] once bound. For a private
    * listener whose name need not be agreed in advance; meaningful only for a bind.
    */
  case Autobind

  /** An endpoint with no name of its own: the local end of a client that connected without binding
    * first, the peer of every connection such a client makes - so an accepted socket's
    * `peerAddress` in the common case - and both ends of [[Socket$ Socket]].pair. A bind or a
    * connect naming it is refused, since it names no endpoint.
    */
  case Unnamed
end IPCAddress

/** The text form of an [[IPCAddress]] and its `sockaddr_un` marshalling. */
object IPCAddress:

  /** The configuration and command-line form: `unix:<path>`, `abstract:<name>`, `autobind`, or
    * `unnamed`; a string with no recognised prefix is a path. Encoding always renders the prefixed
    * form, so a value written back out parses the same way on every platform - and a form this
    * platform does not have fails loudly rather than being reinterpreted.
    */
  given valueCodec: ValueCodec.Aux[IPCAddress, ValueCodec.Invalid] =
    ValueCodec(decode, encode)

  // sun_path holds a name of at most 108 bytes on Linux; libuv is asked (UV_PIPE_NO_TRUNCATE) to
  // reject a longer name rather than truncate it to a different socket, and emile rejects it first
  // with a typed error. A validated name is at most this many bytes, so the copy buffer holds it.
  private[emile] inline val SunPathMax = 108
  private[emile] inline val NameMax = 256

  // The reason `address` cannot be bound with `options`, or `None`.
  private[emile] def validateBind(address: IPCAddress, options: IPCOptions): Option[String] =
    // An empty path encodes to a zero-length name, which on Linux is autobind - a silent surprise
    // rather than the requested bind; IPCAddress.Autobind is the explicit way.
    if address == IPCAddress.Unnamed then Some("an unnamed address cannot be bound; use IPCAddress.Autobind for a kernel-assigned name")
    else if address == IPCAddress.Path("") then Some("an IPC bind path must be non-empty; use IPCAddress.Autobind for an unnamed listener")
    else if wireNameLength(address) > SunPathMax then Some(nameTooLong)
    else if options.permissions.isDefined && !isFilesystemPath(address) then
      Some("a socket mode applies only to a filesystem-path server; an abstract or autobind socket has no file to chmod")
    else if options.stale == StalePolicy.Reclaim && !isFilesystemPath(address) then
      Some("StalePolicy.Reclaim applies only to a filesystem-path server; an abstract or autobind socket leaves no file")
    else pathRefusal(address)

  // The reason `address` cannot be connected to, or `None`.
  private[emile] def validateConnect(address: IPCAddress): Option[String] =
    if address == IPCAddress.Unnamed then Some("an unnamed address names no endpoint to connect to")
    else if address == IPCAddress.Autobind then Some("IPCAddress.Autobind is bind-only; use IPC.bind for an unnamed listener")
    else if address == IPCAddress.Path("") then Some("an IPC connect path must be non-empty")
    else if wireNameLength(address) > SunPathMax then Some(nameTooLong)
    else pathRefusal(address)

  // A path is copied into sockaddr_un with its length, and the kernel stops at U+0000, so a path holding
  // one names another file; it is refused, as the one door for text into C refuses it. An abstract
  // name is bytes, passed with its length, and may hold U+0000; an unpaired surrogate has no UTF-8
  // encoding, so a name holding one would bind or connect to another name, and is refused.
  private def pathRefusal(address: IPCAddress): Option[String] = address match
    case IPCAddress.Path(value) => CTexts.of("socket path", value)(identity).left.toOption
    case IPCAddress.Abstract(name) =>
      unpairedSurrogate(name, 0).map(i => s"the abstract name holds an unpaired surrogate at index $i, which has no UTF-8 encoding")
    case _ => None

  @tailrec private def unpairedSurrogate(text: String, i: Int): Option[Int] =
    if i >= text.length then None
    else
      val c = text.charAt(i)
      if Character.isHighSurrogate(c) && i + 1 < text.length && Character.isLowSurrogate(text.charAt(i + 1)) then
        unpairedSurrogate(text, i + 2)
      else if Character.isSurrogate(c) then Some(i)
      else unpairedSurrogate(text, i + 1)

  // Whether `address` names a filesystem entry - the only form with a socket file to chmod, to reclaim, or to
  // unlink.
  private[emile] def isFilesystemPath(address: IPCAddress): Boolean = address match
    case IPCAddress.Path(_) => true
    case _ => false

  // Writes the bind2/connect2 wire form of `address` into `buf` and returns its byte length. Path ->
  // the path bytes (filesystem); Abstract -> a leading NUL then the name (Linux abstract namespace);
  // Autobind -> a leading NUL with zero length (Linux autobind), the form Unnamed shares though
  // validation refuses it before a bind or connect reaches here. The caller has already rejected a
  // name longer than sun_path; the copy stays bounded to the buffer as a backstop.
  private[emile] def writeName(address: IPCAddress, buf: Ptr[Byte]): CSize =
    address match
      case IPCAddress.Path(value) => copyBytes(value.getBytes(StandardCharsets.UTF_8), buf, 0)
      case IPCAddress.Abstract(name) =>
        buf(0) = 0.toByte
        copyBytes(name.getBytes(StandardCharsets.UTF_8), buf, 1)
      case IPCAddress.Autobind | IPCAddress.Unnamed =>
        buf(0) = 0.toByte
        0.toCSize

  // uv_pipe_getsockname/getpeername: a *size of 0 is an unnamed endpoint; a leading NUL is the Linux
  // abstract namespace (the name is not NUL-terminated); otherwise it is a filesystem path. Left is
  // the libuv rc.
  private[emile] def capturePipeName(
    getter: (Ptr[Byte], CString, Ptr[CSize]) => CInt,
    handle: Ptr[Byte]
  ): Either[Int, IPCAddress] =
    val buf = stackalloc[Byte](NameMax)
    val sizeCell = stackalloc[CSize]()
    !sizeCell = NameMax.toCSize
    val rc = getter(handle, buf, sizeCell)
    if rc < 0 then Left(rc)
    else
      val len = (!sizeCell).toInt
      if len == 0 then Right(IPCAddress.Unnamed)
      else if buf(0) == 0.toByte then Right(IPCAddress.Abstract(readString(buf, 1, len - 1)))
      else Right(IPCAddress.Path(readString(buf, 0, len)))

  private val nameTooLong: String = s"an IPC name must be at most $SunPathMax bytes, the sun_path limit"

  // The wire-form byte length writeName will produce, checked against SunPathMax before bind/connect
  // so a name too long for sun_path is rejected rather than truncated to a different socket.
  private def wireNameLength(address: IPCAddress): Int = address match
    case IPCAddress.Path(value) => value.getBytes(StandardCharsets.UTF_8).length
    case IPCAddress.Abstract(name) => 1 + name.getBytes(StandardCharsets.UTF_8).length
    case IPCAddress.Autobind | IPCAddress.Unnamed => 0

  private def decode(text: String): Either[ValueCodec.Invalid, IPCAddress] =
    val address =
      if text == "autobind" then IPCAddress.Autobind
      else if text == "unnamed" then IPCAddress.Unnamed
      else if text.startsWith("unix:") then IPCAddress.Path(text.substring(5))
      else if text.startsWith("abstract:") then IPCAddress.Abstract(text.substring(9))
      else IPCAddress.Path(text)
    if address == IPCAddress.Path("") then Left(ValueCodec.Invalid("an IPC path must be non-empty"))
    else if wireNameLength(address) > SunPathMax then Left(ValueCodec.Invalid(nameTooLong))
    else Right(address)

  private def encode(address: IPCAddress): String = address match
    case IPCAddress.Path(value) => s"unix:$value"
    case IPCAddress.Abstract(name) => s"abstract:$name"
    case IPCAddress.Autobind => "autobind"
    case IPCAddress.Unnamed => "unnamed"

  private def copyBytes(bytes: Array[Byte], buf: Ptr[Byte], offset: Int): CSize =
    val n = math.min(bytes.length, NameMax - offset)
    (0 until n).foreach(i => buf(offset + i) = bytes(i))
    (offset + n).toCSize

  private def readString(buf: Ptr[Byte], offset: Int, length: Int): String =
    val bytes = new Array[Byte](length)
    (0 until length).foreach(i => bytes(i) = buf(offset + i))
    new String(bytes, StandardCharsets.UTF_8)

end IPCAddress
