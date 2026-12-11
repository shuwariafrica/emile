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
import scala.scalanative.unsigned.*

import boilerplate.effect.Eff
import boilerplate.effect.EffResource

import emile.unsafe.LibUV

// The `OpenFile` operations this platform serves, exported into it: the POSIX mode-bits and
// ownership family, whose absence elsewhere is static rather than a runtime failure.
private[emile] object OpenFilePlatform:

  /** Opens `path` per `mode`, creating it with `permissions` where the mode creates the file. */
  def open(path: Path, mode: OpenMode, permissions: Permissions): EffResource[EmileError.IO, OpenFile] =
    OpenFile.openWith(path, OpenMode.flags(mode), Permissions.unwrap(permissions))

  extension (file: OpenFile)

    /** Sets the file's permission bits via `fchmod`. */
    def chmod(permissions: Permissions): Eff[EmileError.IO, Unit] =
      OpenFile.fileUnitOp(file)(req =>
        LibUV.uv_fs_fchmod(OpenFile.loopOf(file), req, OpenFile.descriptor(file), Permissions.unwrap(permissions), OpenFile.fsDeliveryCb)
      )

    /** Sets the file's owner and group via `fchown`. */
    def chown(owner: Uid, group: Gid): Eff[EmileError.IO, Unit] =
      chownRaw(file, Uid.unwrap(owner), Gid.unwrap(group))

    /** Sets the file's owner via `fchown`, leaving its group unchanged. */
    def chown(owner: Uid): Eff[EmileError.IO, Unit] =
      chownRaw(file, Uid.unwrap(owner), Unchanged)

    /** Sets the file's group via `fchown`, leaving its owner unchanged. */
    @targetName("chownGroup")
    def chown(group: Gid): Eff[EmileError.IO, Unit] =
      chownRaw(file, Unchanged, Gid.unwrap(group))

  end extension

  // `(uid_t)-1` is fchown's "leave unchanged" sentinel and never a valid identity, which is why Uid
  // and Gid refuse it and the single-argument overloads pass it themselves.
  private inline val Unchanged = -1L

  private def chownRaw(file: OpenFile, owner: Long, group: Long): Eff[EmileError.IO, Unit] =
    OpenFile.fileUnitOp(file)(req =>
      LibUV.uv_fs_fchown(OpenFile.loopOf(file), req, OpenFile.descriptor(file), owner.toUInt, group.toUInt, OpenFile.fsDeliveryCb)
    )

end OpenFilePlatform
