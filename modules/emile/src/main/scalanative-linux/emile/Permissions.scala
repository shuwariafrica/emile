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

import scala.annotation.targetName

import boilerplate.OpaqueType
import boilerplate.ValueCodec

/** One position of a POSIX mode - the read, write, and execute bits belonging to the owner, to the
  * group, or to other, in `chmod`'s own `rwx` notation. Combined with `|` and assembled into a
  * whole mode by [[Permissions$ Permissions]].apply.
  */
opaque type RWX = Int

/** The bit combinations of a single mode position, and their union. */
object RWX extends OpaqueType[RWX, Int]:

  type Error = ValueCodec.Invalid

  protected inline def wrap(value: Int): RWX = value

  def unwrap(value: RWX): Int = value

  extension (a: RWX) def value: Int = a

  protected inline def validate(value: Int): Either[Error, Int] =
    if value >= 0 && value <= 7 then Right(value)
    else Left(ValueCodec.Invalid("a mode position must be in 0..7"))

  inline def apply(inline value: Int): RWX =
    inline if value < 0 || value > 7 then compiletime.error("a mode position must be in 0..7")
    else wrap(value)

  given canEqual: CanEqual[RWX, RWX] = CanEqual.derived

  val none: RWX = apply(0)

  /** Read. On a directory, the right to list it. */
  val r: RWX = apply(4)

  /** Write. On a directory, the right to create and remove entries; on a socket file, what a
    * connecting peer needs.
    */
  val w: RWX = apply(2)

  /** Execute. On a directory, the right to traverse into it rather than to list it. */
  val x: RWX = apply(1)

  val rw: RWX = apply(6)

  /** Read and traverse - what a directory needs to be usable without being writable. */
  val rx: RWX = apply(5)

  val wx: RWX = apply(3)

  val rwx: RWX = apply(7)

  extension (a: RWX)
    @targetName("union")
    infix def |(b: RWX): RWX = wrap(unwrap(a) | unwrap(b))

end RWX

/** POSIX mode bits - the permission word of `chmod(2)`, `mkdir(2)`, and `open(2)`: the nine
  * owner/group/other bits plus setuid, setgid, and the sticky bit, so 0 to 4095.
  *
  * Scala has no octal literal, so a mode reaches this type by one of three spellings rather than by
  * writing `0644`. The [[RWX]] triple is the literal form and mirrors what `chmod` prints -
  * `Permissions(RWX.rw, RWX.r, RWX.r)` is `0644`. A preset names an everyday mode outright
  * ([[Permissions.ownerWrite ownerWrite]], [[Permissions.ownerWriteTraverse ownerWriteTraverse]],
  * [[Permissions.ownerOnly ownerOnly]], [[Permissions.groupShared groupShared]]). The codec parses
  * octal TEXT (`"0644"`) for a mode that comes from configuration. The triple reaches the nine
  * ordinary bits only; setuid, setgid, and the sticky bit sit above them, so a mode carrying one is
  * built from its `Int` word instead.
  */
opaque type Permissions = Int

/** Construction, the octal text codec, and the common presets for [[Permissions]]. */
object Permissions extends OpaqueType[Permissions, Int], OpaqueType.Eq[Permissions]:

  type Error = ValueCodec.Invalid

  /** The largest permission word: every mode bit set. */
  inline val MaxValue = 4095

  protected inline def wrap(value: Int): Permissions = value

  def unwrap(value: Permissions): Int = value

  extension (a: Permissions) def value: Int = a

  protected inline def validate(value: Int): Either[Error, Int] =
    if value >= 0 && value <= MaxValue then Right(value)
    else Left(ValueCodec.Invalid("permissions must be an octal mode in 0..7777"))

  inline def apply(inline value: Int): Permissions =
    inline if value < 0 || value > MaxValue then compiletime.error("permissions must be an octal mode in 0..7777")
    else wrap(value)

  /** The mode `chmod` would print as the three [[RWX]] positions given, in its own order. */
  def apply(owner: RWX, group: RWX, other: RWX): Permissions =
    wrap(RWX.unwrap(owner) << 6 | RWX.unwrap(group) << 3 | RWX.unwrap(other))

  // The author-scoped seam over the protected `wrap`, for a mode the kernel itself reported.
  private[emile] def trusted(value: Int): Permissions = value

  /** Octal text, with or without a leading zero (`0644`, `644`); encoding renders four digits. */
  given valueCodec: ValueCodec.Aux[Permissions, Error] =
    ValueCodec(text => parseOctal(text).flatMap(of), permissions => f"${unwrap(permissions)}%04o")

  /** `0644` - owner read and write, everyone else read. The default for a created file. */
  val ownerWrite: Permissions = apply(RWX.rw, RWX.r, RWX.r)

  /** `0755` - owner read, write, and traverse; everyone else read and traverse. The default for a
    * created directory.
    */
  val ownerWriteTraverse: Permissions = apply(RWX.rwx, RWX.rx, RWX.rx)

  /** `0600` - owner read and write, no access for anyone else. */
  val ownerOnly: Permissions = apply(RWX.rw, RWX.none, RWX.none)

  /** `0660` - owner and group read and write, nothing for other. The socket a daemon shares with
    * one group: connecting needs write access, so this is what opens a server to that group and
    * nobody else.
    */
  val groupShared: Permissions = apply(RWX.rw, RWX.rw, RWX.none)

  private def parseOctal(text: String): Either[Error, Int] =
    val digits = if text.length > 1 && text.charAt(0) == '0' then text.substring(1) else text
    if digits.nonEmpty && digits.length <= 4 && digits.forall(c => c >= '0' && c <= '7') then
      Right(digits.foldLeft(0)((acc, c) => acc * 8 + (c - '0')))
    else Left(ValueCodec.Invalid("permissions must be an octal mode in 0..7777"))

end Permissions
