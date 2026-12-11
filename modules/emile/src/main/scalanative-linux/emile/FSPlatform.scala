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
import scala.annotation.targetName
import scala.scalanative.unsafe.*
import scala.scalanative.unsigned.*

import boilerplate.effect.Eff

import emile.unsafe.LibUV

// The filesystem operations and watch facts this platform serves, exported into `FS`. The POSIX
// mode-bits and ownership family lives here because its absence elsewhere is static, not a runtime failure:
// `chown` is a no-op on Windows and `chmod` there reads a single bit.
private[emile] object FSPlatform:

  // What inotify tells the watcher on `handle`, which FS.watch stores in the watcher it hands back.
  // Recursion.None: UV_FS_EVENT_RECURSIVE is never read on this platform, so a subtree needs a watch
  // per directory. Overflow.Silent: libuv drops IN_Q_OVERFLOW without reporting it, which is why
  // FS.changes and FS.poll are the loss-tolerant paths. inotify answers the same for every watcher;
  // the handle is what an arm that chooses its backend per path reads.
  private[emile] def watchCaps(@annotation.unused handle: Ptr[Byte]): WatchCaps =
    WatchCaps(Recursion.None, Overflow.Silent, PathIdentity.GivenPath)

  /** Sets the permission bits of `path` via `chmod`. */
  def chmod(path: Path, permissions: Permissions): Eff[EmileError.IO, Unit] =
    FS.pathUnitOp((poller, req) =>
      Zone(LibUV.uv_fs_chmod(poller.loop, req, toCString(path.toString), Permissions.unwrap(permissions), FS.fsDeliveryCb))
    )

  /** Sets the owner and group of `path` via `chown`, following a final symbolic link. */
  def chown(path: Path, owner: Uid, group: Gid): Eff[EmileError.IO, Unit] =
    chownRaw(path, Uid.unwrap(owner), Gid.unwrap(group))

  /** Sets the owner of `path` via `chown`, leaving its group unchanged. */
  def chown(path: Path, owner: Uid): Eff[EmileError.IO, Unit] =
    chownRaw(path, Uid.unwrap(owner), Unchanged)

  /** Sets the group of `path` via `chown`, leaving its owner unchanged. */
  @targetName("chownGroup")
  def chown(path: Path, group: Gid): Eff[EmileError.IO, Unit] =
    chownRaw(path, Unchanged, Gid.unwrap(group))

  /** Sets the owner and group of `path` itself via `lchown`, not following a final symbolic link. */
  def lchown(path: Path, owner: Uid, group: Gid): Eff[EmileError.IO, Unit] =
    lchownRaw(path, Uid.unwrap(owner), Gid.unwrap(group))

  /** Sets the owner of `path` itself via `lchown`, leaving its group unchanged. */
  def lchown(path: Path, owner: Uid): Eff[EmileError.IO, Unit] =
    lchownRaw(path, Uid.unwrap(owner), Unchanged)

  /** Sets the group of `path` itself via `lchown`, leaving its owner unchanged. */
  @targetName("lchownGroup")
  def lchown(path: Path, group: Gid): Eff[EmileError.IO, Unit] =
    lchownRaw(path, Unchanged, Gid.unwrap(group))

  /** Creates directory `path` with `permissions`, masked by the process umask. */
  def mkdir(path: Path, permissions: Permissions): Eff[EmileError.IO, Unit] =
    FS.pathUnitOp((poller, req) =>
      Zone(LibUV.uv_fs_mkdir(poller.loop, req, toCString(path.toString), Permissions.unwrap(permissions), FS.fsDeliveryCb))
    )

  /** Copies `from` to `to` per `options` - whether to overwrite, and the [[ReflinkMode]]. On a
    * mid-copy failure the partial destination is removed, so it briefly exists then vanishes.
    */
  def copy(from: Path, to: Path, options: CopyOptions): Eff[EmileError.IO, Unit] =
    FS.copyWith(from, to, CopyOptions.flags(options))

  // `(uid_t)-1` is chown's "leave unchanged" sentinel and never a valid identity, which is why Uid
  // and Gid refuse it and the single-argument overloads pass it themselves.
  private inline val Unchanged = -1L

  private def chownRaw(path: Path, owner: Long, group: Long): Eff[EmileError.IO, Unit] =
    FS.pathUnitOp((poller, req) =>
      Zone(LibUV.uv_fs_chown(poller.loop, req, toCString(path.toString), owner.toUInt, group.toUInt, FS.fsDeliveryCb))
    )

  private def lchownRaw(path: Path, owner: Long, group: Long): Eff[EmileError.IO, Unit] =
    FS.pathUnitOp((poller, req) =>
      Zone(LibUV.uv_fs_lchown(poller.loop, req, toCString(path.toString), owner.toUInt, group.toUInt, FS.fsDeliveryCb))
    )

end FSPlatform
