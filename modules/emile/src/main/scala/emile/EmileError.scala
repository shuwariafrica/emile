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

import boilerplate.TypedError
import cats.data.NonEmptyList

/** Sealed root of every typed error emile surfaces. The whole hierarchy - a sub-trait per failure
  * domain, each with its named cases - lives in [[EmileError$ EmileError]].
  *
  * It extends `boilerplate.TypedError`, so the value `absolve` carries into cats-effect's
  * `Throwable` channel is the error itself, still recoverable and matchable, and carries no stack
  * trace. `getMessage` is overridden per case for lazy derivation; the base constructor receives an
  * empty-string placeholder.
  */
sealed abstract class EmileError(message: String, cause: Option[Throwable]) extends TypedError(message, cause)

/** The [[EmileError]] hierarchy - one sealed sub-trait per failure domain (`Bind`, `Connect`,
  * `HostConnect`, `IO`, `DNS`, `Runtime`). Each domain offers named cases for the common failures,
  * a `System(code)` catch-all for any other libuv code, and an idempotent `Unexpected(cause)`
  * wrapping a raw `Throwable` - an already-typed cause is returned unchanged.
  *
  * Every case is a type as well as a value, so a `boilerplate.effect.Eff` channel narrows to the
  * failures an operation can actually produce - `Eff[IO.EndOfStream | IO.ConnectionReset, A]`.
  */
object EmileError:

  // Payload-free cases are a sealed abstract class with the case object as its sole inhabitant, so
  // a type position names the case without `.type`, and a consumer's own TypeTest over a union of
  // them is sound: over singleton arms it casts its payload to one arm's class and fails every
  // other (scala/scala3#22950). emile's own channels observe through ErrorTest, which tests a
  // singleton by identity.

  /** Failures establishing a listener: `TCP.bind`, `IPC.bind` and their adopts. */
  sealed trait Bind extends EmileError

  object Bind:
    sealed abstract class AddressInUse private () extends EmileError("Address in use", None) with Bind
    case object AddressInUse extends AddressInUse

    sealed abstract class AddressNotAvailable private () extends EmileError("Address not available", None) with Bind
    case object AddressNotAvailable extends AddressNotAvailable

    sealed abstract class PermissionDenied private () extends EmileError("Permission denied", None) with Bind
    case object PermissionDenied extends PermissionDenied

    /** A bind address emile rejected before libuv - an over-long or empty IPC path, or a filesystem
      * mode requested on an abstract or autobind socket.
      */
    final case class InvalidAddress(detail: String) extends EmileError(s"Invalid address: $detail", None) with Bind

    /** A descriptor an adopt does not take, named by what it is; it is left as it was, the
      * caller's.
      */
    final case class InvalidDescriptor(found: DescriptorKind) extends EmileError(s"Invalid descriptor: $found", None) with Bind

    /** An option the adopt sets on every connection that the listener's protocol does not take. */
    final case class InvalidOption(detail: String) extends EmileError(s"Invalid option: $detail", None) with Bind

    final case class System(code: ErrorCode) extends EmileError("", None) with Bind:
      override def getMessage: String = ErrorCode.describe(code)

    final class Unexpected private (val cause: Throwable) extends EmileError("", Some(cause)) with Bind:
      override def getMessage: String = s"Unexpected bind failure: ${cause.getMessage}"

    object Unexpected:
      def apply(cause: Throwable): Bind =
        TypedError.idempotent[Bind, Unexpected](cause)(new Unexpected(_))

      def unapply(u: Unexpected): Some[Throwable] = Some(u.cause)
  end Bind

  /** Failures from `TCP.connect` and `IPC.connect`; through [[HostConnect]] the
    * `TCP.connect(host, port)` overload unifies these with [[DNS]].
    */
  sealed trait Connect extends HostConnect

  object Connect:
    sealed abstract class ConnectionRefused private () extends EmileError("Connection refused", None) with Connect
    case object ConnectionRefused extends ConnectionRefused

    sealed abstract class NetworkUnreachable private () extends EmileError("Network unreachable", None) with Connect
    case object NetworkUnreachable extends NetworkUnreachable

    sealed abstract class HostUnreachable private () extends EmileError("Host unreachable", None) with Connect
    case object HostUnreachable extends HostUnreachable

    sealed abstract class AddressNotAvailable private () extends EmileError("Address not available", None) with Connect
    case object AddressNotAvailable extends AddressNotAvailable

    sealed abstract class TimedOut private () extends EmileError("Connection timed out", None) with Connect
    case object TimedOut extends TimedOut

    sealed abstract class PermissionDenied private () extends EmileError("Permission denied", None) with Connect
    case object PermissionDenied extends PermissionDenied

    sealed abstract class NotFound private () extends EmileError("No such file or directory", None) with Connect
    case object NotFound extends NotFound

    sealed abstract class TooManyOpenFiles private () extends EmileError("Too many open files", None) with Connect
    case object TooManyOpenFiles extends TooManyOpenFiles

    /** A connect argument emile rejected before reaching libuv - for example an address form that
      * only a bind accepts.
      */
    final case class InvalidAddress(detail: String) extends EmileError(s"Invalid address: $detail", None) with Connect

    /** Every address a hostname resolved to failed to connect; `failures` carries the per-address
      * [[Connect]] errors in resolver order.
      */
    final case class AllAddressesFailed(failures: NonEmptyList[Connect]) extends EmileError("", None) with Connect:
      override def getMessage: String =
        s"All ${failures.size} resolved addresses failed to connect (last: ${failures.last.getMessage})"

    final case class System(code: ErrorCode) extends EmileError("", None) with Connect:
      override def getMessage: String = ErrorCode.describe(code)

    final class Unexpected private (val cause: Throwable) extends EmileError("", Some(cause)) with Connect:
      override def getMessage: String = s"Unexpected connect failure: ${cause.getMessage}"

    object Unexpected:
      def apply(cause: Throwable): Connect =
        TypedError.idempotent[Connect, Unexpected](cause)(new Unexpected(_))

      def unapply(u: Unexpected): Some[Throwable] = Some(u.cause)
  end Connect

  /** Common parent of [[Connect]] and [[DNS]] - the error type of `TCP.connect(host, port)`. */
  sealed trait HostConnect extends EmileError

  /** Failures from I/O on a live handle - socket reads / writes / half-closes, file open and reads,
    * filesystem-change watching, and fd-readiness.
    */
  sealed trait IO extends EmileError

  object IO:
    sealed abstract class EndOfStream private () extends EmileError("End of stream", None) with IO
    case object EndOfStream extends EndOfStream

    sealed abstract class ConnectionReset private () extends EmileError("Connection reset", None) with IO
    case object ConnectionReset extends ConnectionReset

    sealed abstract class BrokenPipe private () extends EmileError("Broken pipe", None) with IO
    case object BrokenPipe extends BrokenPipe

    sealed abstract class TimedOut private () extends EmileError("Connection timed out", None) with IO
    case object TimedOut extends TimedOut

    sealed abstract class NotFound private () extends EmileError("No such file or directory", None) with IO
    case object NotFound extends NotFound

    sealed abstract class PermissionDenied private () extends EmileError("Permission denied", None) with IO
    case object PermissionDenied extends PermissionDenied

    sealed abstract class TooManyOpenFiles private () extends EmileError("Too many open files", None) with IO
    case object TooManyOpenFiles extends TooManyOpenFiles

    /** A path already exists where a create-exclusive open, a no-overwrite copy, or a `mkdir`
      * required it to be absent (`EEXIST`).
      */
    sealed abstract class AlreadyExists private () extends EmileError("File already exists", None) with IO
    case object AlreadyExists extends AlreadyExists

    /** A directory to be removed still holds entries (`ENOTEMPTY`). */
    sealed abstract class DirectoryNotEmpty private () extends EmileError("Directory not empty", None) with IO
    case object DirectoryNotEmpty extends DirectoryNotEmpty

    /** A path component expected to be a directory is not one (`ENOTDIR`). */
    sealed abstract class NotADirectory private () extends EmileError("Not a directory", None) with IO
    case object NotADirectory extends NotADirectory

    /** A directory was given where a non-directory was required (`EISDIR`). */
    sealed abstract class IsADirectory private () extends EmileError("Is a directory", None) with IO
    case object IsADirectory extends IsADirectory

    /** A datagram exceeded the path MTU with fragmentation forbidden (`EMSGSIZE`) - the send would
      * fragment or exceed the link, and the Don't-Fragment policy rejected it locally before
      * transmission. On a batched datagram channel probing the path MTU, this is the signal a
      * DPLPMTUD probe loop branches on (RFC 9000 s14.2, RFC 8899 s3).
      */
    sealed abstract class MessageTooLarge private () extends EmileError("Message too large", None) with IO
    case object MessageTooLarge extends MessageTooLarge

    /** The resource the operation names is gone - its `Resource` has released, or an abortive
      * `closeReset` tore the connection down.
      *
      * It is equally how an operation ALREADY parked on a resource ends when that resource releases
      * under it: a release completes every waiter with this, rather than leaving a fibre that
      * outlived its scope waiting for an event that can no longer arrive.
      */
    sealed abstract class AlreadyClosed private () extends EmileError("Resource already closed", None) with IO
    case object AlreadyClosed extends AlreadyClosed

    /** An operation started while another holds what it needs: a second reader on a resource whose
      * readers share one buffer or one waiter (a socket's or a pipe's reads, a poll, a watch, a C
      * inbox); a write, half-close or reset while a socket's `sendFile` bypasses its write queue;
      * or a reset after a half-close. Writes alone are never refused: concurrent writes queue in
      * order.
      */
    sealed abstract class ConflictingOperation private ()
        extends EmileError("A concurrent operation conflicts with one already in flight on this resource", None)
        with IO
    case object ConflictingOperation extends ConflictingOperation

    /** An operation argument emile rejected before reaching libuv - for example a keep-alive window
      * below one second.
      */
    final case class InvalidArgument(detail: String) extends EmileError(s"Invalid argument: $detail", None) with IO

    final case class System(code: ErrorCode) extends EmileError("", None) with IO:
      override def getMessage: String = ErrorCode.describe(code)

    final class Unexpected private (val cause: Throwable) extends EmileError("", Some(cause)) with IO:
      override def getMessage: String = s"Unexpected I/O failure: ${cause.getMessage}"

    object Unexpected:
      def apply(cause: Throwable): IO =
        TypedError.idempotent[IO, Unexpected](cause)(new Unexpected(_))

      def unapply(u: Unexpected): Some[Throwable] = Some(u.cause)
  end IO

  /** Failures from `Process.spawn` / `Process.spawnDetached`: the child's set-up or exec failed, or
    * it could not be created. It is the acquisition's error, never a value on the running process.
    */
  sealed trait Spawn extends EmileError

  object Spawn:
    sealed abstract class NotFound private () extends EmileError("No such file or directory", None) with Spawn
    case object NotFound extends NotFound

    sealed abstract class PermissionDenied private () extends EmileError("Permission denied", None) with Spawn
    case object PermissionDenied extends PermissionDenied

    /** A spawn argument emile rejected before reaching libuv - for example an empty executable
      * path, or a piped standard stream on a detached process whose pipe ends nothing would own.
      */
    final case class InvalidArgument(detail: String) extends EmileError(s"Invalid argument: $detail", None) with Spawn

    final case class System(code: ErrorCode) extends EmileError("", None) with Spawn:
      override def getMessage: String = ErrorCode.describe(code)

    /** A step of the child's creation before its program failed with `code`: the program itself is
      * named by [[NotFound]], [[PermissionDenied]] and [[System]], so a missing working directory
      * or a refused change of credentials is never read as a missing or forbidden program.
      */
    final case class Setup(step: SpawnStep, code: ErrorCode) extends EmileError("", None) with Spawn:
      override def getMessage: String = s"${SpawnStep.label(step)}: ${ErrorCode.describe(code)}"

    final class Unexpected private (val cause: Throwable) extends EmileError("", Some(cause)) with Spawn:
      override def getMessage: String = s"Unexpected spawn failure: ${cause.getMessage}"

    object Unexpected:
      def apply(cause: Throwable): Spawn =
        TypedError.idempotent[Spawn, Unexpected](cause)(new Unexpected(_))

      def unapply(u: Unexpected): Some[Throwable] = Some(u.cause)
  end Spawn

  /** Failures from `DNS.resolve` / `DNS.reverse`. */
  sealed trait DNS extends HostConnect

  object DNS:
    final case class UnknownHost(host: String) extends EmileError(s"Unknown host: $host", None) with DNS

    /** A retryable resolver failure (`EAI_AGAIN`); unlike [[UnknownHost]] the query may succeed if
      * retried.
      */
    final case class TemporaryFailure(host: String) extends EmileError(s"Temporary name-resolution failure: $host", None) with DNS

    /** Host text the resolver door refuses before any resolution: neither an IP literal every
      * reader reads alike nor a resolver name. `detail` says what the text is and what to pass
      * instead.
      */
    final case class InvalidName(detail: String) extends EmileError(s"Invalid host name: $detail", None) with DNS

    final case class System(code: ErrorCode) extends EmileError("", None) with DNS:
      override def getMessage: String = ErrorCode.describe(code)

    final class Unexpected private (val cause: Throwable) extends EmileError("", Some(cause)) with DNS:
      override def getMessage: String = s"Unexpected DNS failure: ${cause.getMessage}"

    object Unexpected:
      def apply(cause: Throwable): DNS =
        TypedError.idempotent[DNS, Unexpected](cause)(new Unexpected(_))

      def unapply(u: Unexpected): Some[Throwable] = Some(u.cause)
  end DNS

  /** Programmer errors and runtime invariants - surfaced through cats-effect's `Throwable` channel
    * by `absolve`, not through the per-operation typed channels.
    */
  sealed trait Runtime extends EmileError

  object Runtime:
    sealed abstract class MissingLibUVPollingSystem private ()
        extends EmileError(
          "LibUVPollingSystem is not installed in this IORuntime. Use EmileIOApp or Emile.runtime.",
          None
        )
        with Runtime
    case object MissingLibUVPollingSystem extends MissingLibUVPollingSystem

    final case class System(code: ErrorCode) extends EmileError("", None) with Runtime:
      override def getMessage: String = ErrorCode.describe(code)

    final class Unexpected private (val cause: Throwable) extends EmileError("", Some(cause)) with Runtime:
      override def getMessage: String = s"Unexpected runtime failure: ${cause.getMessage}"

    object Unexpected:
      def apply(cause: Throwable): Runtime =
        TypedError.idempotent[Runtime, Unexpected](cause)(new Unexpected(_))

      def unapply(u: Unexpected): Some[Throwable] = Some(u.cause)
  end Runtime

  /** Whether a fresh connect attempt might succeed with no operator action - the failure is an
    * ephemeral network or resource condition (a busy peer, an unreachable network, ephemeral-port
    * exhaustion, fd pressure, a resolver's temporary failure), not a durable misconfiguration.
    *
    * Connect-scoped: it composes as `Eff.retry(connect, policy, retryOn = _.transient)`, and a
    * connect retry is safe by construction - a fresh attempt has no side effect beyond the attempt.
    * Mid-stream [[EmileError.IO IO]] failures deliberately carry no such predicate: whether an
    * in-flight request may be retried turns on idempotency a boolean cannot express, so
    * stream-level retry belongs at the request or pool layer, not here.
    */
  extension (error: HostConnect)
    def transient: Boolean = error match
      case _: Connect.ConnectionRefused => true
      case _: Connect.NetworkUnreachable => true
      case _: Connect.HostUnreachable => true
      case _: Connect.AddressNotAvailable => true
      case _: Connect.TimedOut => true
      case _: Connect.NotFound => true
      case _: Connect.TooManyOpenFiles => true
      case _: Connect.PermissionDenied => false
      case _: Connect.InvalidAddress => false
      case _: Connect.Unexpected => false
      case Connect.AllAddressesFailed(failures) => failures.exists(_.transient)
      case Connect.System(code) => transientConnectCode(code)
      case _: DNS.TemporaryFailure => true
      case _: DNS.UnknownHost => false
      // The same text is refused again: a fresh attempt changes nothing.
      case _: DNS.InvalidName => false
      case _: DNS.System => false
      case _: DNS.Unexpected => false
  end extension

  // A System-wrapped connect code is transient when it names an ephemeral network or resource
  // condition that clears on a fresh attempt, not a durable one.
  private def transientConnectCode(code: ErrorCode): Boolean = code match
    case ErrorCode.EAGAIN | ErrorCode.ECONNABORTED | ErrorCode.EINTR | ErrorCode.ENOBUFS | ErrorCode.ENOMEM | ErrorCode.ENETDOWN =>
      true
    case _ => false
end EmileError

private[emile] object BindMapping:
  def fromCode(code: ErrorCode): EmileError.Bind = code match
    case ErrorCode.EADDRINUSE => EmileError.Bind.AddressInUse
    case ErrorCode.EADDRNOTAVAIL => EmileError.Bind.AddressNotAvailable
    case ErrorCode.EACCES | ErrorCode.EPERM => EmileError.Bind.PermissionDenied
    case other => EmileError.Bind.System(other)

private[emile] object ConnectMapping:
  def fromCode(code: ErrorCode): EmileError.Connect = code match
    case ErrorCode.ECONNREFUSED => EmileError.Connect.ConnectionRefused
    case ErrorCode.ENETUNREACH => EmileError.Connect.NetworkUnreachable
    case ErrorCode.EHOSTUNREACH => EmileError.Connect.HostUnreachable
    case ErrorCode.EADDRNOTAVAIL => EmileError.Connect.AddressNotAvailable
    case ErrorCode.ETIMEDOUT => EmileError.Connect.TimedOut
    case ErrorCode.EACCES | ErrorCode.EPERM => EmileError.Connect.PermissionDenied
    case ErrorCode.ENOENT => EmileError.Connect.NotFound
    case ErrorCode.EMFILE | ErrorCode.ENFILE => EmileError.Connect.TooManyOpenFiles
    case other => EmileError.Connect.System(other)

private[emile] object IOMapping:
  def fromCode(code: ErrorCode): EmileError.IO = code match
    case ErrorCode.EOF => EmileError.IO.EndOfStream
    case ErrorCode.ECONNRESET => EmileError.IO.ConnectionReset
    case ErrorCode.EPIPE => EmileError.IO.BrokenPipe
    case ErrorCode.ETIMEDOUT => EmileError.IO.TimedOut
    case ErrorCode.EACCES | ErrorCode.EPERM => EmileError.IO.PermissionDenied
    case ErrorCode.ENOENT => EmileError.IO.NotFound
    case ErrorCode.EMFILE | ErrorCode.ENFILE => EmileError.IO.TooManyOpenFiles
    case ErrorCode.EEXIST => EmileError.IO.AlreadyExists
    case ErrorCode.ENOTEMPTY => EmileError.IO.DirectoryNotEmpty
    case ErrorCode.ENOTDIR => EmileError.IO.NotADirectory
    case ErrorCode.EISDIR => EmileError.IO.IsADirectory
    case ErrorCode.EMSGSIZE => EmileError.IO.MessageTooLarge
    case other => EmileError.IO.System(other)

// Maps a spawn's errno - the child's, from its set-up or exec, or the creation's - to a typed
// `EmileError.Spawn`, falling through to `EmileError.Spawn.System` for codes with no dedicated case.
// `ENOENT` (no such executable) and `EACCES` / `EPERM` (not executable) are the two exec failures
// with named cases.
private[emile] object SpawnMapping:
  def fromCode(code: ErrorCode): EmileError.Spawn = code match
    case ErrorCode.ENOENT => EmileError.Spawn.NotFound
    case ErrorCode.EACCES | ErrorCode.EPERM => EmileError.Spawn.PermissionDenied
    case other => EmileError.Spawn.System(other)

// Maps a libuv resolver code, with the host being resolved, to a typed `EmileError.DNS`. The `getaddrinfo`
// name-resolution codes become `UnknownHost` (which carries the host); all others become `System`.
private[emile] object DNSMapping:
  def fromCode(code: ErrorCode, host: String): EmileError.DNS = code match
    case ErrorCode.EAI_NONAME | ErrorCode.EAI_NODATA => EmileError.DNS.UnknownHost(host)
    case ErrorCode.EAI_AGAIN => EmileError.DNS.TemporaryFailure(host)
    case other => EmileError.DNS.System(other)

/** A step of a child's creation, in the order they are taken, before its program runs. */
enum SpawnStep derives CanEqual:
  /** Creating the process itself, which a process limit or a sandbox may refuse. */
  case Create

  /** Leading a session of its own. */
  case Session

  /** Leading a process group of its own. */
  case Group

  /** Creating the process that keeps the group's number its own. */
  case Anchor

  /** Placing the child's descriptors, `/dev/null` among them. */
  case Descriptors

  /** Changing to the working directory. */
  case WorkingDirectory

  /** Changing the group and user identities. */
  case Credentials

  /** Setting the signal the child takes when this process dies. */
  case ParentDeath

  /** Returning every signal to its default and clearing the mask. */
  case SignalMask
end SpawnStep

/** Names for [[SpawnStep]]. */
object SpawnStep:
  /** The step as a failure's message names it. */
  def label(step: SpawnStep): String = step match
    case Create => "creating the process"
    case Session => "new session"
    case Group => "new process group"
    case Anchor => "process group anchor"
    case Descriptors => "descriptors"
    case WorkingDirectory => "working directory"
    case Credentials => "credentials"
    case ParentDeath => "parent-death signal"
    case SignalMask => "signal mask"
