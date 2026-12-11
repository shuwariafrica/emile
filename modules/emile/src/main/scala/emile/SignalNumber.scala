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

/** A validated signal number, constrained to `1..`[[SignalNumber.MaxValue]]. Constructed through
  * [[SignalNumber$ SignalNumber]], whose constants are the signals the target platform defines.
  */
opaque type SignalNumber = Int

/** A signal that can be watched as well as sent. Every [[CatchableSignal]] is a [[SignalNumber]],
  * so it flows into `Process.signal` unchanged; the reverse needs
  * [[CatchableSignal$ CatchableSignal]].of.
  */
opaque type CatchableSignal <: SignalNumber = Int

/** Narrows a runtime signal number to the watchable subset.
  *
  * It sits beside [[SignalNumber]] rather than inside its companion because that companion exports
  * the platform's constants, and a constant typed by a MEMBER of the object exporting it is a
  * completion cycle the compiler cannot break.
  */
object CatchableSignal:

  /** `Right` unless `n` is out of range or names `SIGKILL` or `SIGSTOP`, neither of which the
    * kernel ever routes to a handler.
    */
  def of(n: Int): Either[ValueCodec.Invalid, CatchableSignal] =
    SignalNumber.of(n) match
      case Left(error) => Left(error)
      case Right(_) =>
        if n == UncatchableKill || n == UncatchableStop then Left(ValueCodec.Invalid(s"signal $n cannot be caught"))
        else Right(n)

  // The author-scoped seam over the representation: a constant read from the target's own headers
  // has already answered the range question `of` would ask.
  private[emile] def trusted(n: Int): CatchableSignal = n

// POSIX fixes these two numbers on every platform emile targets, so CatchableSignal.of can name
// them without reaching for a platform constant that a Windows arm would not define.
private inline val UncatchableKill = 9
private inline val UncatchableStop = 19

/** Construction, validation, and the platform's signal constants for [[SignalNumber]].
  *
  * A signal that can be SENT and a signal that can be WATCHED are different capabilities in one
  * numbering: `SIGKILL` and `SIGSTOP` reach a process but never a handler. [[CatchableSignal]]
  * carries that distinction in the type, so `Signal.watch(SignalNumber.SIGKILL)` is a compile error
  * rather than a subscription that can never fire.
  */
object SignalNumber extends OpaqueType[SignalNumber, Int], OpaqueType.Eq[SignalNumber]:

  /** A number outside `1..`[[MaxValue]], an unknown signal name, or an uncatchable signal narrowed
    * to [[CatchableSignal]] - the same invalid-value refusal every value type in this package
    * carries.
    */
  type Error = ValueCodec.Invalid

  /** Upper bound on a valid signal number - the POSIX `SIGRTMAX` ceiling. */
  inline val MaxValue = 64

  protected inline def wrap(value: Int): SignalNumber = value

  def unwrap(value: SignalNumber): Int = value

  extension (a: SignalNumber) def value: Int = a

  protected inline def validate(value: Int): Either[Error, Int] =
    if value > 0 && value <= MaxValue then Right(value)
    else Left(ValueCodec.Invalid(s"signal number must be in 1..$MaxValue"))

  inline def apply(inline value: Int): SignalNumber =
    inline if value <= 0 || value > MaxValue then compiletime.error("signal number must be in 1..64")
    else wrap(value)

  // The author-scoped seam over the protected `wrap`, for a number whose range the platform itself
  // already answered: a constant read from the target's headers, or a signum the kernel reported.
  private[emile] def trusted(n: Int): SignalNumber = n

  export Signals.*
  export Signals.given

end SignalNumber
