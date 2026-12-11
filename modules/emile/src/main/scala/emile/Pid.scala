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

import boilerplate.OpaqueType
import boilerplate.ValueCodec
import boilerplate.codec.ASCII

/** A process identifier. `pid_t` and libuv's `uv_pid_t` are both `int`, so the representation is
  * `Int`; construction refuses a negative value, which names a process group in `kill(2)` rather
  * than a process.
  */
opaque type Pid = Int

/** Construction and the decimal text codec for [[Pid]]. */
object Pid extends OpaqueType[Pid, Int], OpaqueType.Eq[Pid]:

  type Error = ValueCodec.Invalid

  protected inline def wrap(value: Int): Pid = value

  def unwrap(value: Pid): Int = value

  extension (a: Pid) def value: Int = a

  protected inline def validate(value: Int): Either[Error, Int] =
    if value >= 0 then Right(value) else Left(ValueCodec.Invalid("process identifier must not be negative"))

  inline def apply(inline value: Int): Pid =
    inline if value < 0 then compiletime.error("process identifier must not be negative")
    else wrap(value)

  /** The decimal wire and configuration form. */
  given valueCodec: ValueCodec.Aux[Pid, Error] =
    ValueCodec(
      text => ASCII.uint(text).toRight(ValueCodec.Invalid("not a decimal process identifier")).flatMap(of),
      pid => unwrap(pid).toString
    )

  // The author-scoped seam over the protected `wrap`, for an identifier the kernel itself reported.
  private[emile] def trusted(value: Int): Pid = value

end Pid
