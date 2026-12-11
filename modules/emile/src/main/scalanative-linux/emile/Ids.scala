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

import scala.scalanative.posix.unistd

import boilerplate.OpaqueType
import boilerplate.ValueCodec
import boilerplate.codec.ASCII

/** A Unix user identifier. `uid_t` is unsigned 32-bit, so the representation is `Long`: `Int` would
  * alias the top half, and `(uid_t)-1` is the "leave unchanged" sentinel of the `chown` family
  * rather than an identity, so it is not constructible.
  */
opaque type Uid = Long

/** Construction, the decimal text codec, and the calling process's own identity for [[Uid]]. */
object Uid extends OpaqueType[Uid, Long], OpaqueType.Eq[Uid]:

  type Error = ValueCodec.Invalid

  /** The largest constructible identifier: one below `(uid_t)-1`. */
  inline val MaxValue = 4294967294L

  protected inline def wrap(value: Long): Uid = value

  def unwrap(value: Uid): Long = value

  extension (a: Uid) def value: Long = a

  protected inline def validate(value: Long): Either[Error, Long] =
    if value >= 0L && value <= MaxValue then Right(value)
    else Left(ValueCodec.Invalid(s"user identifier must be in 0..$MaxValue"))

  inline def apply(inline value: Long): Uid =
    inline if value < 0L || value > MaxValue then compiletime.error("user identifier must be in 0..4294967294")
    else wrap(value)

  /** The decimal wire and configuration form. */
  given valueCodec: ValueCodec.Aux[Uid, Error] =
    ValueCodec(
      text => ASCII.ulong(text).toRight(ValueCodec.Invalid("not a decimal user identifier")).flatMap(of),
      uid => unwrap(uid).toString
    )

  /** The calling process's effective user identifier. */
  def current: Uid = unistd.geteuid().toLong

  // The author-scoped seam over the protected `wrap`, for an identifier the kernel itself reported.
  private[emile] def trusted(value: Long): Uid = value

end Uid

/** A Unix group identifier. `gid_t` is unsigned 32-bit; see [[Uid]] for why the representation is
  * `Long` and why `(gid_t)-1` is not constructible.
  */
opaque type Gid = Long

/** Construction, the decimal text codec, and the calling process's own identity for [[Gid]]. */
object Gid extends OpaqueType[Gid, Long], OpaqueType.Eq[Gid]:

  type Error = ValueCodec.Invalid

  /** The largest constructible identifier: one below `(gid_t)-1`. */
  inline val MaxValue = 4294967294L

  protected inline def wrap(value: Long): Gid = value

  def unwrap(value: Gid): Long = value

  extension (a: Gid) def value: Long = a

  protected inline def validate(value: Long): Either[Error, Long] =
    if value >= 0L && value <= MaxValue then Right(value)
    else Left(ValueCodec.Invalid(s"group identifier must be in 0..$MaxValue"))

  inline def apply(inline value: Long): Gid =
    inline if value < 0L || value > MaxValue then compiletime.error("group identifier must be in 0..4294967294")
    else wrap(value)

  /** The decimal wire and configuration form. */
  given valueCodec: ValueCodec.Aux[Gid, Error] =
    ValueCodec(
      text => ASCII.ulong(text).toRight(ValueCodec.Invalid("not a decimal group identifier")).flatMap(of),
      gid => unwrap(gid).toString
    )

  /** The calling process's effective group identifier. */
  def current: Gid = unistd.getegid().toLong

  // The author-scoped seam over the protected `wrap`, for an identifier the kernel itself reported.
  private[emile] def trusted(value: Long): Gid = value

end Gid
