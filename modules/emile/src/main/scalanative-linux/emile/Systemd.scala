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

import java.util.concurrent.atomic.AtomicBoolean
import scala.annotation.tailrec
import scala.concurrent.duration.FiniteDuration
import scala.concurrent.duration.MICROSECONDS
import scala.scalanative.libc.errno as libcErrno
import scala.scalanative.libc.stdlib as libcStdlib
import scala.scalanative.libc.string
import scala.scalanative.posix.fcntl
import scala.scalanative.posix.sys.socket as posixSocket
import scala.scalanative.posix.sys.un
import scala.scalanative.posix.time
import scala.scalanative.posix.unistd
import scala.scalanative.unsafe.*
import scala.scalanative.unsigned.*

import boilerplate.CText
import boilerplate.ValueCodec
import boilerplate.codec.ASCII
import boilerplate.effect.Eff
import boilerplate.effect.UEff
import cats.effect.IO

/** The systemd service-manager protocol: readiness and lifecycle notification over
  * `$NOTIFY_SOCKET`, the watchdog interval, and the descriptors of a socket-activated service.
  *
  * Whether this process is supervised at all is a startup fact, read once from [[socket]]. Where it
  * is not, [[notify]] is a no-op rather than a failure, so a service runs unchanged outside
  * systemd.
  */
object Systemd:

  /** One assignment in a notification. The service manager ignores assignments it does not know, so
    * an unrecognised one is harmless; [[NotifyMessage.Custom]] carries a private extension.
    */
  enum NotifyMessage derives CanEqual:

    /** Startup - or a reload - is complete. The manager holds a `Type=notify` unit in `activating`
      * until it arrives.
      */
    case Ready

    /** Configuration reloading has begun. Rendered with the `CLOCK_MONOTONIC` timestamp the manager
      * needs to synchronise the reload cycle, taken when the datagram is assembled. A [[Ready]]
      * must follow when the reload completes.
      */
    case Reloading

    /** Shutdown has begun, so the manager can show the service as `deactivating`. */
    case Stopping

    /** A free-form single-line status the manager shows beside the unit. Construct through
      * [[NotifyMessage.Status.of]].
      */
    case Status private[Systemd] (text: String)

    /** The watchdog keep-alive ping. Send one every half of [[watchdog]]. */
    case Watchdog

    /** Report an internal error to the watchdog, triggering its configured action at once - whether
      * or not `WatchdogSec=` is set.
      */
    case WatchdogTrigger

    /** Extend the current start, runtime, or stop timeout by `duration`; another must arrive within
      * it, or the timeout applies.
      */
    case ExtendTimeout(duration: FiniteDuration)

    /** Tell the manager that the service's main process is `pid` - for a service whose real main
      * process the manager did not fork.
      */
    case MainPid(pid: Pid)

    /** The errno-style code a failing service exited on. */
    case Errno(code: Int)

    /** The D-Bus error name a failing service exited on. Construct through
      * [[NotifyMessage.BusError.of]].
      */
    case BusError private[Systemd] (name: String)

    /** A private extension. Construct through [[NotifyMessage.Custom.of]], which enforces the `X_`
      * prefix the protocol reserves for them.
      */
    case Custom private[Systemd] (key: String, value: String)
  end NotifyMessage

  /** Construction for the assignments that constrain their content. */
  object NotifyMessage:

    object Status:
      /** `Right` unless `text` carries a newline, which would inject a further protocol line. */
      def of(text: String): Either[ValueCodec.Invalid, NotifyMessage] =
        if text.contains('\n') then Left(ValueCodec.Invalid("a status must be a single line"))
        else Right(NotifyMessage.Status(text))

    object BusError:
      /** `Right` unless `name` carries a newline, which would inject a further protocol line. */
      def of(name: String): Either[ValueCodec.Invalid, NotifyMessage] =
        if name.contains('\n') then Left(ValueCodec.Invalid("a D-Bus error name must be a single line"))
        else Right(NotifyMessage.BusError(name))

    object Custom:
      /** `Right` for a key in the reserved private namespace - `X_` followed by a namespace of the
        * caller's own - carrying no `=` or newline, and a single-line value.
        */
      def of(key: String, value: String): Either[ValueCodec.Invalid, NotifyMessage] =
        if !key.startsWith("X_") then Left(ValueCodec.Invalid("a private assignment's key must begin with X_"))
        else if !validKey(key) then Left(ValueCodec.Invalid("an assignment key may not carry = or a newline"))
        else if value.contains('\n') then Left(ValueCodec.Invalid("an assignment value must be a single line"))
        else Right(NotifyMessage.Custom(key, value))
  end NotifyMessage

  /** Where the service manager listens for this process's notifications, or `None` when the manager
    * set nothing - the process is not supervised. A form this capability cannot reach reads as
    * [[NotifyTarget.Unsupported]] rather than as no target, so [[notify]] says so instead of
    * silently doing nothing.
    */
  val socket: Option[NotifyTarget] =
    sys.env.get("NOTIFY_SOCKET").flatMap(parseTarget)

  /** Whether the service manager socket-activated this process - a startup fact, and still true
    * after [[listenFds]] has claimed the descriptors. A layer that finds `listenFds` answering
    * `Nil` reads this to tell "another layer claimed them already" from "never activated at all".
    */
  val activated: Boolean =
    environment("LISTEN_PID").exists(pid => ASCII.uint(pid).contains(unistd.getpid()))

  /** The interval within which the manager expects a [[NotifyMessage.Watchdog]], or `None` when no
    * watchdog is configured for this process. Send a ping every HALF of it: the manager measures
    * from the previous ping, so half the interval leaves room for one to be late.
    */
  val watchdog: Option[FiniteDuration] =
    for
      usec <- sys.env.get("WATCHDOG_USEC")
      micros <- ASCII.ulong(usec)
      if sys.env.get("WATCHDOG_PID").forall(pid => ASCII.uint(pid).contains(unistd.getpid()))
    yield FiniteDuration(micros, MICROSECONDS)

  /** The listening descriptors a socket-activated service was handed, in the order the manager
    * passed them, or `Nil` when the process was not socket-activated. Wrap one into a server with
    * `TCP.adopt` or `IPC.adopt`.
    *
    * The descriptors are CLAIMED here, once per process: a second call answers `Nil`. Each is
    * marked `FD_CLOEXEC`, so a child this process spawns does not inherit the listeners. The
    * environment is left as it is; a child emile spawns inherits it without the `LISTEN_*`
    * variables.
    */
  def listenFds: Eff[EmileError.IO, List[ActivatedFd]] = listenFdsFrom(FirstListenFd, claimed)

  // Set by the first claim that succeeds. Atomic: two layers may claim at once from two threads.
  private val claimed: AtomicBoolean = new AtomicBoolean(false)

  // As `listenFds`, from a first descriptor named outright rather than the protocol's own, against a
  // claim of its own - the seam a suite drives against descriptors it opened itself, since 3 upwards
  // are already held in a live process.
  private[emile] def listenFdsFrom(first: Int, claim: AtomicBoolean): Eff[EmileError.IO, List[ActivatedFd]] =
    Eff.lift(IO(if claim.get() then Right(Nil) else claimListenFds(first, claim)))

  /** Send one notification datagram carrying every message given, in order.
    *
    * Returns without sending when the process is not supervised ([[socket]] is `None`). A message
    * whose content would break the protocol - a newline in a value, an `=` or newline in a key -
    * fails with [[EmileError.IO.InvalidArgument]] rather than being sent. Every arm carrying free
    * text is constructed through an `of` that refuses the same content, so the assembly check is
    * the invariant's single enforcement point rather than the place a caller first learns of it.
    */
  def notify(message: NotifyMessage, more: NotifyMessage*): Eff[EmileError.IO, Unit] =
    socket match
      case None => Eff.unit
      case Some(target) => notifyTo(target, message, more*)

  // As `notify`, to a target named outright rather than read from the environment - the operation the
  // public form supplies this process's own target to.
  private[emile] def notifyTo(target: NotifyTarget, message: NotifyMessage, more: NotifyMessage*): Eff[EmileError.IO, Unit] =
    Eff
      .from(wireName(target))
      .flatMap((name, offset) => Eff.from(assemble(message :: more.toList)).flatMap(payload => Eff.lift(IO(send(name, offset, payload)))))

  /** Ping the watchdog every half of [[watchdog]] for as long as `healthy` answers true, completing
    * the first time it answers false - at which point the manager's interval elapses and its
    * configured action runs. Returns at once where no watchdog is configured.
    *
    * The ping attests the application's own health, which is why it takes `healthy` rather than
    * pinging on a timer regardless: a process whose loop is alive but whose service is not must
    * stop pinging. Run it under `.background` or race it with the application body. A failed send
    * surfaces on the channel.
    */
  def heartbeat(healthy: UEff[Boolean]): Eff[EmileError.IO, Unit] =
    watchdog.fold(Eff.unit)(interval => beat(interval, healthy)(notify(NotifyMessage.Watchdog)))

  // As `heartbeat`, to a target and interval named outright rather than read from the environment - the
  // seam a suite drives against a receiver it hosts itself.
  private[emile] def heartbeatTo(target: NotifyTarget, interval: FiniteDuration, healthy: UEff[Boolean]): Eff[EmileError.IO, Unit] =
    beat(interval, healthy)(notifyTo(target, NotifyMessage.Watchdog))

  // Half the interval, because the manager measures from the previous ping and half leaves room for
  // one to be late.
  private def beat(interval: FiniteDuration, healthy: UEff[Boolean])(ping: Eff[EmileError.IO, Unit]): Eff[EmileError.IO, Unit] =
    healthy.flatMap(ok => if ok then ping.flatMap(_ => IO.sleep(interval / 2)).flatMap(_ => beat(interval, healthy)(ping)) else Eff.unit)

  /** Where a supervising service manager listens - a filesystem path, or a Linux abstract name. */
  enum NotifyTarget derives CanEqual:
    case Path(value: String)
    case Abstract(name: String)

    /** A target this capability cannot reach, carried verbatim so [[notify]] can say which form it
      * was: a `vsock:` address, which is a hypervisor-side transport, or a name too long for
      * `sun_path`.
      */
    case Unsupported(value: String)

  /** One descriptor a socket-activated service was handed: the name its socket unit gave it, and
    * what it is, which a service matches to choose `TCP.adopt` or `IPC.adopt`. A claimed descriptor
    * is open, so its kind is a socket or another descriptor, never [[DescriptorKind.NotOpen]].
    */
  final case class ActivatedFd(fd: Int, name: Option[String], kind: DescriptorKind.Open) derives CanEqual

  // sd_listen_fds: the first passed descriptor is 3, the rest follow.
  private inline val FirstListenFd = 3

  // Linux SOCK_NONBLOCK / SOCK_CLOEXEC: the send must not block a service's startup path, and the
  // transient socket must not survive into a child.
  private inline val SockNonblock = 0x800
  private inline val SockCloexec = 0x80000

  // The `$NOTIFY_SOCKET` grammar: a filesystem path or an abstract name, either within `sun_path`. A value
  // under two characters names nothing; every other form this platform cannot reach is
  // `NotifyTarget.Unsupported`, so a send reports it rather than doing nothing.
  private[emile] def parseTarget(env: String): Option[NotifyTarget] =
    if env.length < 2 then None
    else if VsockPrefixes.exists(env.startsWith) then Some(NotifyTarget.Unsupported(env))
    else if env.charAt(0) == '/' then Some(bounded(NotifyTarget.Path(env), env, env))
    else if env.charAt(0) == '@' then Some(bounded(NotifyTarget.Abstract(env.substring(1)), env.substring(1), env))
    else None

  // A path is written NUL-terminated and an abstract name after a leading NUL, so either way the
  // name itself must leave one byte of sun_path spare.
  private inline val TargetNameMax = IPCAddress.SunPathMax - 1

  private val VsockPrefixes: List[String] = List("vsock:", "vsock-stream:", "vsock-seqpacket:")

  private def bounded(target: NotifyTarget, name: String, env: String): NotifyTarget =
    if name.getBytes("UTF-8").length > TargetNameMax then NotifyTarget.Unsupported(env) else target

  private def validKey(key: String): Boolean = !key.contains('=') && !key.contains('\n')

  // FFI: the live environment (getenv answers NULL for a variable that is not set) and the
  // descriptor-flag calls the claim is made of.
  // scalafix:off DisableSyntax

  private def claimListenFds(first: Int, claimOnce: AtomicBoolean): Either[EmileError.IO, List[ActivatedFd]] =
    val passed =
      for
        pid <- environment("LISTEN_PID")
        if ASCII.uint(pid).contains(unistd.getpid())
        count <- environment("LISTEN_FDS").flatMap(ASCII.uint)
      yield count
    passed match
      case None => Right(Nil)
      case Some(count) =>
        val names = environment("LISTEN_FDNAMES").fold(List.empty[String])(_.split(":", -1).toList)
        claim(first, first + count, first, names, Nil) match
          case Left(error) => Left(error)
          // Only the claim that sets the flag hands the descriptors on.
          case Right(descriptors) => Right(if claimOnce.compareAndSet(false, true) then descriptors else Nil)
  end claimListenFds

  // In order and stopping at the first failure, so a caller never receives a list whose later
  // entries were never checked.
  @tailrec
  private def claim(
    fd: Int,
    limit: Int,
    first: Int,
    names: List[String],
    claimed: List[ActivatedFd]
  ): Either[EmileError.IO, List[ActivatedFd]] =
    if fd >= limit then Right(claimed.reverse)
    else
      setCloexec(fd).flatMap(_ => kindOf(fd)) match
        case Left(error) => Left(error)
        case Right(kind) =>
          // "unknown" is what the manager passes for a descriptor its unit gave no name.
          val name = names.lift(fd - first).filter(_ != "unknown")
          claim(fd + 1, limit, first, names, ActivatedFd(fd, name, kind) :: claimed)

  // A descriptor that cannot be read fails the claim, as one that cannot be marked does.
  private def kindOf(fd: Int): Either[EmileError.IO, DescriptorKind.Open] =
    DescriptorKind.readNow(fd) match
      case Right(open: DescriptorKind.Open) => Right(open)
      case Right(DescriptorKind.NotOpen) => Left(IOMapping.fromCode(ErrorCode.EBADF))
      case Left(code) => Left(IOMapping.fromCode(ErrorCode(code)))

  private def setCloexec(fd: Int): Either[EmileError.IO, Unit] =
    val flags = fcntl.fcntl(fd, fcntl.F_GETFD, 0)
    if flags < 0 then Left(IOMapping.fromCode(ErrorCode(-libcErrno.errno)))
    else if fcntl.fcntl(fd, fcntl.F_SETFD, flags | fcntl.FD_CLOEXEC) < 0 then Left(IOMapping.fromCode(ErrorCode(-libcErrno.errno)))
    else Right(())

  // getenv rather than sys.env: Scala Native snapshots the environment once at startup, and a claim
  // must see what the manager set.
  private def environment(name: String): Option[String] =
    CText.of(name).toOption.flatMap { text =>
      val value = libcStdlib.getenv(text.unsafePtr)
      if value == null then None else Some(fromCString(value))
    }

  // scalafix:on DisableSyntax

  // The one place the wire invariant is enforced, for every field of every message: no newline in a
  // value and no `=` or newline in a key, or a value could inject a protocol line of its own.
  private def assemble(messages: List[NotifyMessage]): Either[EmileError.IO, String] =
    val assignments = messages.map(render)
    if assignments.exists((key, value) => !validKey(key) || carriesInjectedLine(key, value)) then
      Left(EmileError.IO.InvalidArgument("a notification key may not carry = or a newline, and a value may not carry a newline"))
    else Right(assignments.map((key, value) => s"$key=$value").mkString("\n"))

  // RELOADING renders its own second assignment, so its value legitimately carries one newline; for
  // every other key a newline in the value is the injection this check exists to stop.
  private def carriesInjectedLine(key: String, value: String): Boolean =
    if key == "RELOADING" then value.count(_ == '\n') != 1 else value.contains('\n')

  private def render(message: NotifyMessage): (String, String) = message match
    case NotifyMessage.Ready => ("READY", "1")
    case NotifyMessage.Reloading => ("RELOADING", s"1\nMONOTONIC_USEC=${monotonicMicros()}")
    case NotifyMessage.Stopping => ("STOPPING", "1")
    case NotifyMessage.Status(text) => ("STATUS", text)
    case NotifyMessage.Watchdog => ("WATCHDOG", "1")
    case NotifyMessage.WatchdogTrigger => ("WATCHDOG", "trigger")
    case NotifyMessage.ExtendTimeout(duration) => ("EXTEND_TIMEOUT_USEC", duration.toMicros.toString)
    case NotifyMessage.MainPid(pid) => ("MAINPID", Pid.unwrap(pid).toString)
    case NotifyMessage.Errno(code) => ("ERRNO", code.toString)
    case NotifyMessage.BusError(name) => ("BUSERROR", name)
    case NotifyMessage.Custom(key, value) => (key, value)

  // RELOADING carries the manager's synchronisation timestamp inline: it is a second assignment on
  // the same datagram, and assembling it here is what makes it the time the datagram was built.
  // scalafix:off DisableSyntax

  private def monotonicMicros(): Long =
    val ts = stackalloc[time.timespec]()
    time.clock_gettime(time.CLOCK_MONOTONIC, ts): Unit
    ts._1.toLong * 1000000L + ts._2.toLong / 1000L

  // The bytes of the target's name and the offset they are written at - an abstract name follows a
  // leading NUL. The single point an unreachable target is refused, before anything is assembled.
  private def wireName(target: NotifyTarget): Either[EmileError.IO, (Array[Byte], Int)] = target match
    case NotifyTarget.Path(value) => Right((value.getBytes("UTF-8"), 0))
    case NotifyTarget.Abstract(name) => Right((name.getBytes("UTF-8"), 1))
    case NotifyTarget.Unsupported(value) =>
      val form = if VsockPrefixes.exists(value.startsWith) then "vsock" else s"a name longer than sun_path's $TargetNameMax bytes"
      Left(EmileError.IO.InvalidArgument(s"$$NOTIFY_SOCKET names a target this process cannot reach: $form"))

  // One unbound, non-blocking SOCK_DGRAM sendto and close - the protocol's whole transport. It runs
  // below the loop: a one-shot non-blocking send gains nothing from a worker and would pin one.
  private def send(name: Array[Byte], offset: Int, payload: String): Either[EmileError.IO, Unit] =
    val fd = posixSocket.socket(posixSocket.AF_UNIX, posixSocket.SOCK_DGRAM | SockNonblock | SockCloexec, 0)
    if fd < 0 then Left(IOMapping.fromCode(ErrorCode(-libcErrno.errno)))
    else
      val addr = stackalloc[un.sockaddr_un]()
      val addrLen = writeTarget(name, offset, addr)
      // Every assignment renders as `KEY=value`, so the payload is never empty and the interior
      // pointer is always in bounds; sendto reads it within the call, under a non-moving GC.
      val bytes = payload.getBytes("UTF-8")
      val sent =
        posixSocket.sendto(
          fd,
          bytes.atUnsafe(0),
          bytes.length.toCSize,
          posixSocket.MSG_NOSIGNAL,
          addr.asInstanceOf[Ptr[posixSocket.sockaddr]],
          addrLen
        )
      val err = libcErrno.errno
      unistd.close(fd): Unit
      if sent.toInt == bytes.length then Right(()) else Left(IOMapping.fromCode(ErrorCode(-err)))
    end if
  end send

  // systemd's own sockaddr_un_set_path layout: an abstract name is a leading NUL then the bytes,
  // with addrlen EXCLUDING the trailing NUL; a path is the bytes NUL-terminated, with addrlen
  // INCLUDING it. Getting the path form's length wrong makes the manager see a different socket.
  private def writeTarget(bytes: Array[Byte], offset: Int, addr: Ptr[un.sockaddr_un]): posixSocket.socklen_t =
    addr._1 = posixSocket.AF_UNIX.toUShort
    val sunPath = addr.at2.asInstanceOf[Ptr[Byte]]
    string.memset(sunPath, 0, IPCAddress.SunPathMax.toCSize): Unit
    var i = 0
    while i < bytes.length do
      sunPath(offset + i) = bytes(i)
      i += 1
    (SunPathOffset + offset + bytes.length + (if offset == 0 then 1 else 0)).toUInt

  // offsetof(struct sockaddr_un, sun_path) - sa_family_t is two bytes.
  private inline val SunPathOffset = 2

  // scalafix:on DisableSyntax

end Systemd
