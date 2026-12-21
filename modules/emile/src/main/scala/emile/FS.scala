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

import java.nio.file.Path
import scala.concurrent.duration.FiniteDuration
import scala.scalanative.libc.stdlib
import scala.scalanative.unsafe.CInt
import scala.scalanative.unsafe.CString
import scala.scalanative.unsafe.CUnsignedInt
import scala.scalanative.unsafe.Ptr
import scala.scalanative.unsafe.fromCString
import scala.scalanative.unsafe.sizeof
import scala.scalanative.unsigned.*

import boilerplate.CText
import boilerplate.Callbacks
import boilerplate.EnumSet
import boilerplate.effect.Eff
import boilerplate.effect.EffResource
import boilerplate.nullable.*
import boilerplate.stream.EffStream
import cats.effect.IO
import cats.effect.Poll
import cats.effect.std.unsafe.UnboundedQueue
import fs2.Stream

import emile.unsafe.Callback
import emile.unsafe.HandOver
import emile.unsafe.LibUV
import emile.unsafe.LibUVPoller
import emile.unsafe.Poller
import emile.unsafe.RequestCompletion
import emile.unsafe.Routing

/** The kind of change reported on a watched path: `Renamed` for an entry created, deleted, moved,
  * or renamed; `Changed` for an entry's contents or attributes (the platform reports nothing
  * finer).
  */
enum FSChange derives CanEqual, EnumSet.Cases:
  case Renamed, Changed

/** libuv's change bits for [[FSChange]]. */
object FSChange:
  given mask: EnumSet.Mask[FSChange] = EnumSet.Mask {
    case Renamed => LibUV.UV_RENAME.toLong
    case Changed => LibUV.UV_CHANGE.toLong
  }

/** A filesystem change: the kinds of change in one notification, and the affected entry's name
  * relative to the watched path when the platform supplies one (absent when it does not, e.g. for a
  * watched file reported without a name, or from [[FS$ FS]].poll).
  */
final case class FSEvent(changes: EnumSet[FSChange], filename: Option[String]) derives CanEqual

final private class FSState(
  val handle: Ptr[Byte],
  val poller: LibUVPoller,
  val eventsQueue: UnboundedQueue[IO, Either[EmileError.IO, FSEvent]],
  val changesQueue: UnboundedQueue[IO, Either[EmileError.IO, Unit]],
  val watchCaps: WatchCaps
) extends Callback:
  // Single-consumer guards: events and changes each drain one queue, so two concurrent consumers would
  // split the stream between them. Owner-confined - set and cleared only inside Routing.onOwner.
  // A watch callback whose body threw ends both views with the defect, as a watch error does.
  def fault(t: Throwable): Unit =
    eventsQueue.unsafeOffer(Left(EmileError.IO.Unexpected(t)))
    changesQueue.unsafeOffer(Left(EmileError.IO.Unexpected(t)))

  var eventsActive: Boolean = false // scalafix:ok DisableSyntax.var
  var changesActive: Boolean = false // scalafix:ok DisableSyntax.var
  // Coalescing latch for changes: the callback offers a pulse only when none is outstanding, and the
  // changes stream clears it on take - so the queue holds at most one pending pulse. A latch over an
  // unbounded queue rather than a bounded one because the smallest bounded queue is capacity two and a
  // full one drops the terminal error; the latch coalesces to exactly one and the error always gets
  // through. Loop-thread-confined: the callback and the clear (via Routing.onOwner) both run there.
  var changePending: Boolean = false // scalafix:ok DisableSyntax.var
  // Set by release, in the same owner step that hands both queues their terminal item, so a stream
  // opened afterwards is refused rather than parked on a watcher that no longer exists.
  var closed: Boolean = false // scalafix:ok DisableSyntax.var
end FSState

/** A filesystem-change watcher over a path, acquired through [[FS$ FS]].watch (inotify, via
  * `uv_fs_event_t`) or [[FS$ FS]].poll (stat-polling, via `uv_fs_poll_t`). The same changes surface
  * two ways: `events` reports every change, `changes` is a coalesced re-scan pulse for high churn.
  * Each is drained by a single subscriber.
  */
opaque type FS = FSState

/** Watch construction, the change streams, and equality for [[FS]], and the path operations. A path
  * operation runs on libuv's worker threadpool, and one cancelled after a worker has begun it runs
  * to its end: a cancelled `rename`, `unlink`, `mkdir` or `chmod` may have taken effect.
  */
object FS:

  export FSPlatform.*

  /** Watches `path` for changes via inotify (`uv_fs_event_t`) for the resource's lifetime. The
    * watcher is created on - and closed back on - the loop of the worker the resource is acquired
    * on. Prefer watching a directory over a single file: a rename that replaces a watched file
    * detaches the underlying inotify watch, after which it stops reporting, whereas a directory
    * watch keeps reporting its entries' changes. For a path inotify cannot serve (some network or
    * container filesystems) use [[poll]].
    *
    * Read `caps` before relying on the event feed. Where `caps.overflow` is [[Overflow.Silent]] -
    * as it is here - a burst that outruns the kernel queue loses changes with no signal at all, so
    * a consumer that must not miss one drives its re-scan from `changes` or [[poll]] rather than
    * from `events`.
    */
  def watch(path: Path): EffResource[EmileError.IO, FS] =
    EffResource.make[EmileError.IO, FS](
      acquire(path)(LibUV.UV_FS_EVENT)((poller, handle) => LibUV.uv_fs_event_init(poller.loop, handle))((handle, text) =>
        LibUV.uv_fs_event_start(handle, fsEventCb, text, 0.toUInt)
      )(FSPlatform.watchCaps)
    )(release)

  /** Watches `path` by polling its stat every `interval` (`uv_fs_poll_t`), for backends inotify
    * cannot serve - network filesystems, some container mounts. A change surfaces only on a stat
    * transition: the path appearing or its size or mtime changing is a [[FSChange.Changed]], it
    * becoming inaccessible is a [[FSChange.Renamed]]; no entry name is reported. Polling a
    * directory reflects only the directory's own stat (its entries added or removed), not changes
    * within its files, so it is coarser than [[watch]] - prefer `watch` where inotify works. Each
    * interval costs a `stat`, so choose a period of seconds; a zero or sub-millisecond interval
    * polls every millisecond.
    */
  def poll(path: Path, interval: FiniteDuration): EffResource[EmileError.IO, FS] =
    EffResource.make[EmileError.IO, FS](
      acquire(path)(LibUV.UV_FS_POLL)((poller, handle) => LibUV.uv_fs_poll_init(poller.loop, handle))((handle, text) =>
        LibUV.uv_fs_poll_start(handle, fsPollCb, text, intervalMillis(interval))
      )(_ => pollCaps)
    )(release)

  // Stat-polling has no event queue of its own: each interval compares the path's stat with the
  // previous one, which is what Overflow.Coalesced describes, and reports the given path.
  private[emile] val pollCaps: WatchCaps = WatchCaps(Recursion.None, Overflow.Coalesced, PathIdentity.GivenPath)

  given canEqual: CanEqual[FS, FS] = CanEqual.derived

  extension (fs: FS)
    /** What this platform's change-notification backend can and cannot tell this watcher - read
      * from the acquired watcher rather than assumed, because it varies with the platform and, on
      * some, with the mount.
      */
    def caps: WatchCaps = fs.watchCaps

    /** Every change observed on the watched path, in arrival order, until the resource releases -
      * the lossless view. A libuv watch error ends the stream on the [[EmileError.IO]] channel. The
      * platform coalesces rapid changes and may report a change with no entry name, so debouncing
      * is the consumer's concern. For sustained high churn prefer [[changes]], which cannot grow
      * unbounded. Drained by one subscriber: a second concurrent `events` fails fast with
      * [[EmileError.IO.ConflictingOperation]].
      */
    def events: EffStream[EmileError.IO, FSEvent] =
      Stream
        .resource(consumer(fs, () => fs.eventsActive, active => fs.eventsActive = active).absolve)
        .flatMap(_ => Stream.repeatEval[Eff.Of[EmileError.IO], FSEvent](Eff.lift(fs.eventsQueue.take)))

    /** A coalesced re-scan pulse - one `()` per burst of changes - for the reload-on-change
      * workflow (re-read the path and reconcile, where the individual events do not matter). At
      * most one pulse is outstanding, so it cannot grow unbounded and survives a kernel-queue
      * overflow: the right view for high churn. A watch error ends the stream on the
      * [[EmileError.IO]] channel. Drained by one subscriber.
      */
    def changes: EffStream[EmileError.IO, Unit] =
      Stream
        .resource(consumer(fs, () => fs.changesActive, active => fs.changesActive = active).absolve)
        .flatMap(_ => Stream.repeatEval[Eff.Of[EmileError.IO], Unit](changesPull(fs)))
  end extension

  /** The full [[FileStatus]] of `path`, following a final symbolic link (`stat`). */
  def stat(path: Path): Eff[EmileError.IO, FileStatus] =
    pathOp(statusResult)(path)((poller, req, text) => LibUV.uv_fs_stat(poller.loop, req, text, fsDeliveryCb))

  /** The full [[FileStatus]] of `path` itself, not following a final symbolic link (`lstat`). */
  def lstat(path: Path): Eff[EmileError.IO, FileStatus] =
    pathOp(statusResult)(path)((poller, req, text) => LibUV.uv_fs_lstat(poller.loop, req, text, fsDeliveryCb))

  /** The [[FileSystemInfo]] of the filesystem holding `path` (`statfs`). */
  def statfs(path: Path): Eff[EmileError.IO, FileSystemInfo] = FSPlatform.statfsOf(path)

  /** The canonical absolute form of `path`, resolving every symbolic link (`realpath`). */
  def realpath(path: Path): Eff[EmileError.IO, Path] =
    pathOp(pathResult)(path)((poller, req, text) => LibUV.uv_fs_realpath(poller.loop, req, text, fsDeliveryCb))

  /** Whether `path` is accessible to the calling process for `mode` - `false` also for a path that
    * does not exist or is not permitted, so the everyday question answers without an exception; any
    * other failure stays typed.
    */
  def access(path: Path, mode: FileAccess): Eff[EmileError.IO, Boolean] =
    pathOp(accessResult)(path)((poller, req, text) => LibUV.uv_fs_access(poller.loop, req, text, FileAccess.mode(mode), fsDeliveryCb))

  /** Whether `path` exists - the [[access]] existence check. */
  def exists(path: Path): Eff[EmileError.IO, Boolean] = access(path, FileAccess.Exists)

  /** Sets the access and modification times of `path`, each to the nanosecond, so [[stat]] reads
    * back the time set; each [[SetTime]] is set explicitly, to now, or left unchanged
    * independently. What a filesystem keeps of a time is its own (FAT keeps two seconds).
    */
  def setTimes(path: Path, atime: SetTime, mtime: SetTime): Eff[EmileError.IO, Unit] =
    CTexts.path(path).fold(Eff.fail(_), text => FSPlatform.setTimesOf(LibUVPollingSystem.currentPoller, Left(text), atime, mtime))

  /** Removes the file or symbolic link `path` (`unlink`); a directory fails with
    * [[EmileError.IO.IsADirectory]] - use [[rmdir]].
    */
  def unlink(path: Path): Eff[EmileError.IO, Unit] =
    pathOp(unitResult)(path)((poller, req, text) => LibUV.uv_fs_unlink(poller.loop, req, text, fsDeliveryCb))

  /** Renames `from` to `to` (`rename`), replacing an existing `to` atomically. */
  def rename(from: Path, to: Path): Eff[EmileError.IO, Unit] =
    pathsOp(unitResult)(from, to)((poller, req, a, b) => LibUV.uv_fs_rename(poller.loop, req, a, b, fsDeliveryCb))

  /** Copies `from` to `to`, overwriting an existing `to` with a plain byte copy. */
  def copy(from: Path, to: Path): Eff[EmileError.IO, Unit] = copyWith(from, to, 0)

  /** Creates a hard link `to` referring to the same inode as `from` (`link`). */
  def link(from: Path, to: Path): Eff[EmileError.IO, Unit] =
    pathsOp(unitResult)(from, to)((poller, req, a, b) => LibUV.uv_fs_link(poller.loop, req, a, b, fsDeliveryCb))

  /** Creates a symbolic link at `linkPath` pointing to `target` (`symlink`); `target` is stored
    * verbatim, so a relative target resolves against `linkPath`'s directory.
    */
  def symlink(target: Path, linkPath: Path): Eff[EmileError.IO, Unit] =
    pathsOp(unitResult)(target, linkPath)((poller, req, a, b) => LibUV.uv_fs_symlink(poller.loop, req, a, b, 0, fsDeliveryCb))

  /** The target a symbolic link `path` points to, verbatim as stored (`readlink`). */
  def readlink(path: Path): Eff[EmileError.IO, Path] =
    pathOp(pathResult)(path)((poller, req, text) => LibUV.uv_fs_readlink(poller.loop, req, text, fsDeliveryCb))

  /** Creates directory `path` with permission `0777` (masked by the process umask). */
  def mkdir(path: Path): Eff[EmileError.IO, Unit] =
    pathOp(unitResult)(path)((poller, req, text) => LibUV.uv_fs_mkdir(poller.loop, req, text, DefaultDirPermissions, fsDeliveryCb))

  /** Removes the empty directory `path` (`rmdir`); a non-empty one fails with
    * [[EmileError.IO.DirectoryNotEmpty]].
    */
  def rmdir(path: Path): Eff[EmileError.IO, Unit] =
    pathOp(unitResult)(path)((poller, req, text) => LibUV.uv_fs_rmdir(poller.loop, req, text, fsDeliveryCb))

  /** Streams the entries of directory `path` - the entry name relative to `path` and its
    * [[DirEntryKind]] - over `opendir`/`readdir`/`closedir`, one bounded batch at a time, so a
    * large directory is traversed in constant memory and with backpressure. `.` and `..` are not
    * emitted.
    */
  def list(path: Path): EffStream[EmileError.IO, DirEntry] =
    Stream
      .resource(listResource(path).absolve)
      .flatMap(state =>
        Stream.repeatEval[Eff.Of[EmileError.IO], Option[List[DirEntry]]](readBatch(state)).unNoneTerminate.flatMap(Stream.emits)
      )

  /** Creates a uniquely named temporary directory from `template` - a path whose final component
    * ends in six `X`s, replaced with random characters (`mkdtemp`) - and yields its path. The
    * directory is not removed on any schedule; deleting it is the caller's, so it survives a
    * write-temp-then-rename beyond the effect's scope.
    */
  def tempDirectory(template: String): Eff[EmileError.IO, Path] =
    withText("template", template): text =>
      Eff.attempt(
        LibUVPollingSystem.currentPoller.flatMap(poller =>
          handOver(poller, text)(req => LibUV.uv_fs_mkdtemp(poller.loop, req, text.unsafePtr, fsDeliveryCb))(pathAtResult)(
            removeOrphan(poller, _)
          )
        ),
        EmileError.IO.Unexpected(_)
      )

  /** Creates a uniquely named temporary file from `template` (as [[tempDirectory]], via `mkstemp`)
    * and yields a [[TempFile]] - its path and an [[OpenFile]] on the descriptor. The descriptor is
    * closed on release; the file itself persists, for the caller to move into place or delete.
    */
  def tempFile(template: String): EffResource[EmileError.IO, TempFile] =
    EffResource.makeFull[EmileError.IO, TempFile](poll => acquireTempFile(poll, template))(temp => OpenFile.close(temp.file))

  // FFI for the path operations: request alloc / cleanup null-checks, req->ptr reinterpretation, and
  // the caller-owned dirents block for the readdir protocol.
  // scalafix:off DisableSyntax

  // The permission a one-argument mkdir uses (0777 octal), before the process umask is applied.
  private inline val DefaultDirPermissions = 0x1ff

  // Number of dirents read per uv_fs_readdir batch - the streaming granularity for FS.list.
  private inline val ListBatchSize = 64

  // Runs a path operation: acquire the current poller, submit on its loop, and deliver the typed
  // result. The path crosses into C through CTexts, refused before any call if C would read other
  // text than it holds; the request keeps it reachable, though libuv copies it at submission.
  private def pathOp[A](interpret: Ptr[Byte] => Either[EmileError.IO, A])(path: Path)(
    submit: (LibUVPoller, Ptr[Byte], CString) => Int): Eff[EmileError.IO, A] =
    CTexts.path(path) match
      case Left(refused) => Eff.fail(refused)
      case Right(text) =>
        Eff.attempt(
          LibUVPollingSystem.currentPoller.flatMap(poller => fsRequest(poller, text)(req => submit(poller, req, text.unsafePtr))(interpret)),
          EmileError.IO.Unexpected(_)
        )

  // As pathOp, for an operation that takes two paths; each refusal names its argument.
  private def pathsOp[A](interpret: Ptr[Byte] => Either[EmileError.IO, A])(first: Path, second: Path)(
    submit: (LibUVPoller, Ptr[Byte], CString, CString) => Int): Eff[EmileError.IO, A] =
    CTexts.path("first path", first).flatMap(a => CTexts.path("second path", second).map(b => (a, b))) match
      case Left(refused) => Eff.fail(refused)
      case Right((a, b)) =>
        Eff.attempt(
          LibUVPollingSystem.currentPoller.flatMap(poller =>
            fsRequest(poller, (a, b))(req => submit(poller, req, a.unsafePtr, b.unsafePtr))(interpret)
          ),
          EmileError.IO.Unexpected(_)
        )

  // Runs `f` on `text` as C text, or fails with the refusal, naming it `what`.
  private def withText[A](what: String, text: String)(f: CText => Eff[EmileError.IO, A]): Eff[EmileError.IO, A] =
    CTexts.of(what, text)(EmileError.IO.InvalidArgument(_)).fold(Eff.fail(_), f)

  // Submit a path operation whose only outcome is success or a typed failure - the shape every mode-bits and
  // ownership call takes, which the platform object reaches.
  private[emile] def pathUnitOp(path: Path)(submit: (LibUVPoller, Ptr[Byte], CString) => Int): Eff[EmileError.IO, Unit] =
    pathOp(unitResult)(path)(submit)

  private[emile] def copyWith(from: Path, to: Path, flags: Int): Eff[EmileError.IO, Unit] =
    pathsOp(unitResult)(from, to)((poller, req, a, b) => LibUV.uv_fs_copyfile(poller.loop, req, a, b, flags, fsDeliveryCb))

  // Submit an fs op on `poller`'s loop and deliver its typed result. `submit(req)` issues the uv_fs_*
  // call; `interpret(req)` reads the outcome from the completed request, before the cleanup that frees
  // it. `keepAlive` is held reachable until the callback fires. A cancelled request a worker has begun
  // runs to its end; the effect ends at once.
  private def fsRequest[A](poller: LibUVPoller, keepAlive: Any)(submit: Ptr[Byte] => Int)(
    interpret: Ptr[Byte] => Either[EmileError.IO, A]): IO[A] =
    IO.async[A]: cb =>
      Routing.onOwner(poller):
        val req = allocRequest()
        val completion = RequestCompletion(r => cb(interpret(r)), t => cb(Left(EmileError.IO.Unexpected(t))), keepAlive)
        val token = Poller.storeWork(poller, req, completion)
        val rc = submit(req)
        if rc < 0 then
          failRequest(poller, req, cb, rc)
          None
        else Poller.cancelling(poller, req, token, completion)

  // As fsRequest, for a request whose result holds something: the result is handed to the fibre once,
  // or `discard`ed by whichever of the completion and the cancel finds the fibre gone.
  private def handOver[A](poller: LibUVPoller, keepAlive: Any)(submit: Ptr[Byte] => Int)(interpret: Ptr[Byte] => Either[EmileError.IO, A])(
    discard: A => Unit): IO[A] =
    IO.async[A]: cb =>
      Routing.onOwner(poller):
        val req = allocRequest()
        val cell = HandOver[A](cb, discard)
        val completion = RequestCompletion(r => cell.completed(interpret(r)), t => cb(Left(EmileError.IO.Unexpected(t))), keepAlive)
        val token = Poller.storeWork(poller, req, completion)
        val rc = submit(req)
        if rc < 0 then
          failRequest(poller, req, cb, rc)
          None
        else Some(Routing.onOwner(poller)(cell.cancelled(Poller.cancelWork(poller, req, token, completion))))

  // Every filesystem request's callback: its completion reads the result, and the request is then
  // cleaned up and freed exactly once.
  private[emile] val fsDeliveryCb: LibUV.FSCB = (req: Ptr[Byte]) =>
    Poller.enterFinalReq(req)(cleanupRequest(req)) {
      case completion: RequestCompletion => completion.complete(req)
      case _ => ()
    }

  private def unitResult(req: Ptr[Byte]): Either[EmileError.IO, Unit] =
    val result = LibUV.uv_fs_get_result(req).toInt
    if result < 0 then Left(IOMapping.fromCode(ErrorCode(result))) else Right(())

  private def statusResult(req: Ptr[Byte]): Either[EmileError.IO, FileStatus] =
    val result = LibUV.uv_fs_get_result(req).toInt
    if result < 0 then Left(IOMapping.fromCode(ErrorCode(result))) else Right(FileStatus.fromStat(LibUV.uv_fs_get_statbuf(req)))

  // realpath / readlink deliver a malloc'd string at req->ptr, freed by the cleanup that follows this
  // read; copy it into an owned Path first.
  private def pathResult(req: Ptr[Byte]): Either[EmileError.IO, Path] =
    val result = LibUV.uv_fs_get_result(req).toInt
    if result < 0 then Left(IOMapping.fromCode(ErrorCode(result))) else Right(Path.of(fromCString(LibUV.uv_fs_get_ptr(req))))

  // access answers a question: 0 is yes, and a denied or missing path is a plain "no"; any other code
  // is a genuine typed failure.
  private def accessResult(req: Ptr[Byte]): Either[EmileError.IO, Boolean] =
    val result = LibUV.uv_fs_get_result(req).toInt
    if result == 0 then Right(true)
    else if result == ErrorCode.EACCES.value || result == ErrorCode.ENOENT.value then Right(false)
    else Left(IOMapping.fromCode(ErrorCode(result)))

  // mkdtemp / mkstemp deliver the created path at req->path (always allocated, freed by the following
  // cleanup); copy it out first. mkstemp additionally returns the fd at req->result (see acquireTempFile).
  private def pathAtResult(req: Ptr[Byte]): Either[EmileError.IO, Path] =
    val result = LibUV.uv_fs_get_result(req).toInt
    if result < 0 then Left(IOMapping.fromCode(ErrorCode(result))) else Right(Path.of(fromCString(LibUV.uv_fs_get_path(req))))

  // poll wraps only the mkstemp's async, and nothing but error handling stands between it and the
  // resource, so a file the fibre never receives is closed and unlinked by the hand-over.
  private def acquireTempFile(poll: Poll[IO], template: String): Eff[EmileError.IO, TempFile] =
    withText("template", template): text =>
      LibUVPollingSystem.currentPoller.flatMap(poller =>
        poll(
          Eff
            .attempt(
              handOver(poller, text)(req => LibUV.uv_fs_mkstemp(poller.loop, req, text.unsafePtr, fsDeliveryCb))(req =>
                mkstempResult(poller, req)
              ) { temp =>
                OpenFile.closeOrphan(poller, OpenFile.descriptor(temp.file))
                unlinkOrphan(poller, temp.path)
              },
              EmileError.IO.Unexpected(_)
            )
            .absolve
        )
      )

  // mkstemp: fd at req->result, path at req->path - both read before the cleanup that frees the path.
  private def mkstempResult(poller: LibUVPoller, req: Ptr[Byte]): Either[EmileError.IO, TempFile] =
    val result = LibUV.uv_fs_get_result(req).toInt
    if result < 0 then Left(IOMapping.fromCode(ErrorCode(result)))
    else Right(TempFile(Path.of(fromCString(LibUV.uv_fs_get_path(req))), OpenFile.fromDescriptor(poller, result)))

  // The streaming-list state: the loop, the opendir'd uv_dir_t (C-owned, freed by closedir), and the
  // caller-owned dirents block reused across batches (freed after closedir). A readdir writes the
  // block and the handle until its completion, cancelled or not, so the release's closedir waits for
  // it, and a readdir issued meanwhile starts from it. Owner-confined: the directory's requests all
  // run on its loop.
  final private class DirState(val poller: LibUVPoller, val dir: Ptr[Byte], val dirents: Ptr[LibUV.Dirent]):
    var reading: Boolean = false // scalafix:ok DisableSyntax.var
    var released: Boolean = false // scalafix:ok DisableSyntax.var
    // A readdir waiting for a cancelled one's completion.
    var next: DirRead | Null = null // scalafix:ok DisableSyntax.var, DisableSyntax.null

  // poll wraps only the opendir's async, and nothing but error handling stands between it and the
  // resource, so a handle the fibre never receives is closed by the hand-over.
  private def listResource(path: Path): EffResource[EmileError.IO, DirState] =
    EffResource.makeFull[EmileError.IO, DirState](poll => openDir(poll, path))(closeDir)

  private def openDir(poll: Poll[IO], path: Path): Eff[EmileError.IO, DirState] =
    CTexts.path(path) match
      case Left(refused) => Eff.fail(refused)
      case Right(text) =>
        LibUVPollingSystem.currentPoller.flatMap { poller =>
          IO(allocDirents()).flatMap { dirents =>
            poll(
              Eff
                .attempt(
                  handOver(poller, text)(req => LibUV.uv_fs_opendir(poller.loop, req, text.unsafePtr, fsDeliveryCb))(openDirResult)(
                    closedirOrphan(poller, _)
                  ),
                  EmileError.IO.Unexpected(_)
                )
                .absolve
            ).map(dir => new DirState(poller, dir, dirents))
              // No opendir: the block was never lent to libuv.
              .onError(_ => IO(stdlib.free(dirents)))
              .onCancel(IO(stdlib.free(dirents)))
          }
        }

  // opendir delivers the uv_dir_t at req->ptr, which the cleanup deliberately does NOT free (closedir
  // does), so it survives past the request.
  private def openDirResult(req: Ptr[Byte]): Either[EmileError.IO, Ptr[Byte]] =
    val result = LibUV.uv_fs_get_result(req).toInt
    if result < 0 then Left(IOMapping.fromCode(ErrorCode(result))) else Right(LibUV.uv_fs_get_ptr(req))

  // One readdir batch: point the dir at the reusable dirents block, read up to ListBatchSize entries,
  // then interpret. result 0 ends the stream; the strdup'd names are copied into owned Strings before
  // the following cleanup frees them.
  private def readBatch(state: DirState): Eff[EmileError.IO, Option[List[DirEntry]]] =
    Eff.attempt(
      IO.async[Option[List[DirEntry]]]: cb =>
        Routing.onOwner(state.poller):
          if state.released then
            cb(Left(EmileError.IO.AlreadyClosed))
            None
          else
            val read = new DirRead(state, cb)
            if state.reading then state.next = read else read.start()
            Some(Routing.onOwner(state.poller)(read.cancel()))
      ,
      EmileError.IO.Unexpected(_)
    )

  // One readdir into the directory's block. Owner-confined, as its DirState is.
  final private class DirRead(state: DirState, cb: Either[Throwable, Option[List[DirEntry]]] => Unit):
    private var request: Ptr[Byte] | Null = null // scalafix:ok DisableSyntax.var, DisableSyntax.null
    private var token: Callbacks.Token = Callbacks.Token.of(null) // scalafix:ok DisableSyntax.var, DisableSyntax.null
    private val completion = RequestCompletion(
      req =>
        val outcome = readBatchResult(state, req)
        cb(outcome)
        readDone(state)
      ,
      t =>
        cb(Left(EmileError.IO.Unexpected(t)))
        readDone(state)
    )

    def start(): Unit =
      val req = allocRequest()
      val dir = state.dir.asInstanceOf[Ptr[LibUV.Dir]]
      dir._1 = state.dirents
      dir._2 = ListBatchSize.toCSize
      token = Poller.storeWork(state.poller, req, completion)
      val rc = LibUV.uv_fs_readdir(state.poller.loop, req, state.dir, fsDeliveryCb)
      if rc < 0 then failRequest(state.poller, req, cb, rc)
      else
        request = req
        state.reading = true

    // A waiting readdir the release found.
    def refuse(): Unit = cb(Left(EmileError.IO.AlreadyClosed))

    // A waiting readdir leaves the queue; a started one is cancelled while it is in flight.
    def cancel(): Unit =
      if state.next.fold(false)(_ eq this) then state.next = null
      else request.fold(())(req => Poller.cancelWork(state.poller, req, token, completion))
  end DirRead

  // A readdir's completion, after its result: the released handle's closedir, or the waiting readdir.
  private def readDone(state: DirState): Unit =
    state.reading = false
    if state.released then closedir(state.poller, state.dir, state.dirents)(())
    else
      state.next.fold(()): waiting =>
        state.next = null
        waiting.start()

  private def readBatchResult(state: DirState, req: Ptr[Byte]): Either[EmileError.IO, Option[List[DirEntry]]] =
    val result = LibUV.uv_fs_get_result(req).toInt
    if result < 0 then Left(IOMapping.fromCode(ErrorCode(result)))
    else if result == 0 then Right(None)
    else Right(Some(readEntries(state.dirents, result)))

  private def readEntries(dirents: Ptr[LibUV.Dirent], count: Int): List[DirEntry] =
    (0 until count).iterator.map { i =>
      val entry = dirents + i
      DirEntry(fromCString(entry._1), DirEntry.kindOf(entry._2))
    }.toList

  // The release: every later readdir is refused, a waiting one answered AlreadyClosed. closedir frees
  // the uv_dir_t, and runs now where no readdir is in flight, the release waiting for it; else from
  // that readdir's completion. Any failure counts as released (nothing left to retry), as a file's
  // close does.
  private def closeDir(state: DirState): IO[Unit] =
    IO.async[Unit]: cb =>
      Routing.onOwner(state.poller):
        state.released = true
        state.next.fold(()): waiting =>
          state.next = null
          waiting.refuse()
        if state.reading then cb(Right(()))
        else closedir(state.poller, state.dir, state.dirents)(cb(Right(())))
        None

  // closedir as a threadpool request, the dirents block freed from its completion.
  private def closedir(poller: LibUVPoller, dir: Ptr[Byte], dirents: Ptr[LibUV.Dirent])(done: => Unit): Unit =
    val req = allocRequest()
    val finished = () =>
      stdlib.free(dirents)
      done
    Poller.storeWork(poller, req, RequestCompletion(_ => finished(), _ => finished())): Unit
    if LibUV.uv_fs_closedir(poller.loop, req, dir, fsDeliveryCb) < 0 then
      Poller.unstoreReq(poller, req)
      cleanupRequest(req)
      finished()

  // The closedir of a handle opened for a fibre that was gone, which no fibre awaits.
  private def closedirOrphan(poller: LibUVPoller, dir: Ptr[Byte]): Unit =
    val req = allocRequest()
    if LibUV.uv_fs_closedir(poller.loop, req, dir, orphanCb) < 0 then cleanupRequest(req)

  // The unlink and rmdir no fibre awaits, of a file or directory made for a fibre that was gone, as
  // threadpool requests; libuv copies the path at submission.
  private def unlinkOrphan(poller: LibUVPoller, path: Path): Unit =
    orphanPath(path)((req, text) => LibUV.uv_fs_unlink(poller.loop, req, text, orphanCb))

  private def removeOrphan(poller: LibUVPoller, path: Path): Unit =
    orphanPath(path)((req, text) => LibUV.uv_fs_rmdir(poller.loop, req, text, orphanCb))

  private def orphanPath(path: Path)(submit: (Ptr[Byte], CString) => Int): Unit =
    CTexts
      .path(path)
      .foreach: text =>
        val req = allocRequest()
        if submit(req, text.unsafePtr) < 0 then cleanupRequest(req)

  private val orphanCb: LibUV.FSCB = (req: Ptr[Byte]) => cleanupRequest(req)

  private def allocDirents(): Ptr[LibUV.Dirent] =
    val block = stdlib.calloc(ListBatchSize.toCSize, sizeof[LibUV.Dirent])
    if block == null then throw new OutOfMemoryError("emile: dirent block allocation failed")
    else block.asInstanceOf[Ptr[LibUV.Dirent]]

  private def allocRequest(): Ptr[Byte] =
    val req = stdlib.calloc(1.toCSize, LibUV.uv_req_size(LibUV.UV_FS))
    if req == null then throw new OutOfMemoryError("emile: uv_fs_t allocation failed")
    else req

  // Synchronous uv_fs_* failure: libuv will not call back, so the holder is released here.
  private def failRequest[A](poller: LibUVPoller, req: Ptr[Byte], cb: Either[Throwable, A] => Unit, rc: Int): Unit =
    Poller.unstoreReq(poller, req)
    cleanupRequest(req)
    cb(Left(IOMapping.fromCode(ErrorCode(rc))))

  private def cleanupRequest(req: Ptr[Byte]): Unit =
    LibUV.uv_fs_req_cleanup(req)
    stdlib.free(req)

  // scalafix:on DisableSyntax

  // The outcome of install, distinguishing the two failure modes by how the handle must be reclaimed: an
  // init failure has already freed the un-init'd handle (uv_close cannot run on it), a start failure
  // leaves the handle init'd and anchored, so acquire closes it through closeHandle.
  private enum Installed:
    case Ready(fs: FS)
    case InitFailed(error: EmileError.IO)
    case StartFailed(error: EmileError.IO)

  // The init-then-start sequence shared by watch and poll; only the libuv backend differs. The path
  // crosses into C through CTexts, refused before anything is allocated.
  private def acquire(path: Path)(ordinal: Int)(init: (LibUVPoller, Ptr[Byte]) => Int)(start: (Ptr[Byte], CString) => Int)(
    capsOf: Ptr[Byte] => WatchCaps
  ): Eff[EmileError.IO, FS] =
    CTexts.path(path) match
      case Left(refused) => Eff.fail(refused)
      case Right(text) =>
        Eff.lift:
          for
            poller <- LibUVPollingSystem.currentPoller
            eventsQueue <- UnboundedQueue[IO, Either[EmileError.IO, FSEvent]]
            changesQueue <- UnboundedQueue[IO, Either[EmileError.IO, Unit]]
            handle <- IO(allocHandle(ordinal))
            installed <- Routing.onOwner(poller)(
                           install(poller, handle, eventsQueue, changesQueue, init, h => start(h, text.unsafePtr), capsOf)
                         )
            result <- installed match
                        case Installed.Ready(fs) => IO.pure(Right(fs))
                        case Installed.InitFailed(error) => IO.pure(Left(error)) // install already freed the un-init'd handle
                        case Installed.StartFailed(error) => Routing.closeHandle(poller, handle).as(Left(error))
          yield result

  private def install(
    poller: LibUVPoller,
    handle: Ptr[Byte],
    eventsQueue: UnboundedQueue[IO, Either[EmileError.IO, FSEvent]],
    changesQueue: UnboundedQueue[IO, Either[EmileError.IO, Unit]],
    init: (LibUVPoller, Ptr[Byte]) => Int,
    start: Ptr[Byte] => Int,
    capsOf: Ptr[Byte] => WatchCaps
  ): Installed =
    val initRc = init(poller, handle)
    if initRc != 0 then
      stdlib.free(handle)
      Installed.InitFailed(IOMapping.fromCode(ErrorCode(initRc)))
    else
      val startRc = start(handle)
      if startRc != 0 then Installed.StartFailed(IOMapping.fromCode(ErrorCode(startRc)))
      else
        // The state is built after the start because the caps belong to the STARTED watcher - where
        // the backend is chosen per path, only the start settles it. Nothing can observe the handle
        // in between: this whole step runs on the loop thread, where no callback interleaves.
        val state = new FSState(handle, poller, eventsQueue, changesQueue, capsOf(handle))
        Poller.store(poller, handle, state)
        Installed.Ready(state)
  end install

  private def release(fs: FS): IO[Unit] =
    Routing
      .onOwner(fs.poller) {
        // Both queues take their terminal item before the close: nothing signals a released watcher,
        // so a stream parked on either would wait for an event that can no longer come.
        fs.closed = true
        fs.eventsQueue.unsafeOffer(closedEvent)
        fs.changesQueue.unsafeOffer(closedChange)
      }
      .flatMap(_ => Routing.closeHandle(fs.poller, fs.handle))

  private val closedEvent: Either[EmileError.IO, FSEvent] = Left(EmileError.IO.AlreadyClosed)
  private val closedChange: Either[EmileError.IO, Unit] = Left(EmileError.IO.AlreadyClosed)

  // Claims a stream's single-consumer slot on the owner thread for its scope, failing fast if taken.
  private def consumer(fs: FSState, taken: () => Boolean, set: Boolean => Unit): EffResource[EmileError.IO, Unit] =
    EffResource.make[EmileError.IO, Unit](
      Eff.lift(
        Routing.onOwner(fs.poller)(
          if fs.closed then Left(EmileError.IO.AlreadyClosed)
          else if taken() then Left(EmileError.IO.ConflictingOperation)
          else claim(set)
        )
      )
    )(_ => Routing.onOwner(fs.poller)(set(false)))

  private def claim(set: Boolean => Unit): Either[EmileError.IO, Unit] =
    set(true)
    Right(())

  // One changes pull: take a pulse, then clear the coalescing latch on the loop thread so the next
  // burst offers again. A Left ends the stream on the typed channel.
  private def changesPull(fs: FSState): Eff[EmileError.IO, Unit] =
    Eff.lift(fs.changesQueue.take.flatMap(item => Routing.onOwner(fs.poller)(fs.changePending = false).as(item)))

  private def intervalMillis(interval: FiniteDuration): CUnsignedInt = interval.toMillis.toInt.toUInt

  // uv_fs_event_t / uv_fs_poll_t allocation: a null calloc result is OOM, surfaced by a throw.
  // scalafix:off DisableSyntax
  private def allocHandle(ordinal: Int): Ptr[Byte] =
    val handle = stdlib.calloc(1.toCSize, LibUV.uv_handle_size(ordinal))
    if handle == null then throw new OutOfMemoryError("emile: fs watch handle allocation failed")
    else handle
  // scalafix:on DisableSyntax

  // libuv passes a NULL filename when the backend supplies no entry name (e.g. a watched file itself).
  // scalafix:off DisableSyntax
  private def decodeFilename(filename: CString): Option[String] =
    if filename == null then None else Some(fromCString(filename))
  // scalafix:on DisableSyntax

  // Offers a change to both subscriber views from the loop thread: events losslessly; changes coalesced
  // to one outstanding pulse by the changePending latch, with a terminal error always delivered through.
  private def offer(state: FSState, event: Either[EmileError.IO, FSEvent]): Unit =
    state.eventsQueue.unsafeOffer(event)
    event match
      // A watch error is terminal: deliver it through, so it ends the changes stream too.
      case Left(error) => state.changesQueue.unsafeOffer(Left(error))
      // Coalesce: offer a pulse only when none is outstanding; the consumer clears the latch on take.
      case Right(_) =>
        if !state.changePending then
          state.changePending = true
          state.changesQueue.unsafeOffer(Right(()))

  // uv_fs_event_cb: build the change event and offer it; a negative status is a typed watch error.
  private val fsEventCb: LibUV.FSEventCB = (handle: Ptr[Byte], filename: CString, events: CInt, status: CInt) =>
    Poller.enter(handle)(()) {
      case state: FSState =>
        if status < 0 then offer(state, Left(IOMapping.fromCode(ErrorCode(status))))
        else offer(state, Right(FSEvent(EnumSet[FSChange](events.toLong), decodeFilename(filename))))
      case _ => ()
    }

  // uv_fs_poll_cb: fires only on a stat transition - status < 0 means the path became inaccessible
  // (Renamed), status == 0 means it appeared or its stat changed (Changed). No entry name is available.
  private val fsPollCb: LibUV.FSPollCB = (handle: Ptr[Byte], status: CInt, _: Ptr[Byte], _: Ptr[Byte]) =>
    Poller.enter(handle)(()) {
      case state: FSState =>
        val change = if status < 0 then FSChange.Renamed else FSChange.Changed
        offer(state, Right(FSEvent(EnumSet(change), None)))
      case _ => ()
    }

end FS
