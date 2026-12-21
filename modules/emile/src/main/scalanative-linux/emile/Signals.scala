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

import scala.scalanative.posix.signal as posix

import boilerplate.ValueCodec
import boilerplate.codec.ASCII

// Linux's signal constants, typed by what each one can do, and the text codec over them. Exported into
// `SignalNumber`, which is where callers reach them.
private[emile] object Signals:

  val SIGINT: CatchableSignal = CatchableSignal.trusted(posix.SIGINT)
  val SIGTERM: CatchableSignal = CatchableSignal.trusted(posix.SIGTERM)
  val SIGQUIT: CatchableSignal = CatchableSignal.trusted(posix.SIGQUIT)
  val SIGHUP: CatchableSignal = CatchableSignal.trusted(posix.SIGHUP)
  val SIGUSR1: CatchableSignal = CatchableSignal.trusted(posix.SIGUSR1)
  val SIGUSR2: CatchableSignal = CatchableSignal.trusted(posix.SIGUSR2)
  val SIGCHLD: CatchableSignal = CatchableSignal.trusted(posix.SIGCHLD)
  val SIGPROF: CatchableSignal = CatchableSignal.trusted(posix.SIGPROF)
  val SIGCONT: CatchableSignal = CatchableSignal.trusted(posix.SIGCONT)
  val SIGTSTP: CatchableSignal = CatchableSignal.trusted(posix.SIGTSTP)
  val SIGALRM: CatchableSignal = CatchableSignal.trusted(posix.SIGALRM)
  val SIGPIPE: CatchableSignal = CatchableSignal.trusted(posix.SIGPIPE)

  // posixlib binds no SIGWINCH - it is not in POSIX.1 - so the value comes from the platform's own
  // <signal.h> through the shim rather than being transcribed into Scala.
  val SIGWINCH: CatchableSignal = CatchableSignal.trusted(SignalShim.emile_sig_SIGWINCH())

  /** `SIGKILL` - forced, uncatchable termination. Not a [[CatchableSignal]]: the kernel never
    * routes it to a handler, so it can be sent and never watched.
    */
  val SIGKILL: SignalNumber = SignalNumber.trusted(posix.SIGKILL)

  /** `SIGSTOP` - forced, uncatchable suspension. As with [[SIGKILL]] it can be sent and never
    * watched; resume a stopped process with [[SIGCONT]].
    */
  val SIGSTOP: SignalNumber = SignalNumber.trusted(posix.SIGSTOP)

  /** The signals a Unix service is expected to shut down on. */
  val termination: List[CatchableSignal] = List(SIGINT, SIGTERM)

  /** Text form for configuration and command-line values: a name with or without the `SIG` prefix
    * in any case, or a decimal in `1..`[[SignalNumber.MaxValue]]. Encoding renders the prefixed
    * upper-case name, or the decimal for a valid number Linux does not name.
    */
  given signalNumber: ValueCodec.Aux[SignalNumber, ValueCodec.Invalid] =
    ValueCodec(
      text =>
        val key = ASCII.upper(text)
        byName.get(if key.startsWith("SIG") then key else s"SIG$key") match
          case Some(signum) => Right(signum)
          case None =>
            ASCII.uint(text) match
              case Some(value) => SignalNumber.of(value)
              case None => Left(ValueCodec.Invalid(s"not a signal name or a decimal in 1..${SignalNumber.MaxValue}"))
      ,
      signum => byNumber.getOrElse(SignalNumber.unwrap(signum), SignalNumber.unwrap(signum).toString)
    )

  private val named: List[(String, SignalNumber)] =
    List(
      "SIGINT" -> SIGINT,
      "SIGTERM" -> SIGTERM,
      "SIGQUIT" -> SIGQUIT,
      "SIGHUP" -> SIGHUP,
      "SIGUSR1" -> SIGUSR1,
      "SIGUSR2" -> SIGUSR2,
      "SIGCHLD" -> SIGCHLD,
      "SIGPROF" -> SIGPROF,
      "SIGCONT" -> SIGCONT,
      "SIGTSTP" -> SIGTSTP,
      "SIGALRM" -> SIGALRM,
      "SIGPIPE" -> SIGPIPE,
      "SIGWINCH" -> SIGWINCH,
      "SIGKILL" -> SIGKILL,
      "SIGSTOP" -> SIGSTOP
    )

  private val byName: Map[String, SignalNumber] = named.toMap

  private val byNumber: Map[Int, String] = named.map((name, signum) => SignalNumber.unwrap(signum) -> name).toMap

end Signals

// The range of Linux's signal numbering, as compile-time constants the shared validation reads: the
// numbers no handler is ever given (SIGKILL, SIGSTOP), and the highest number, SIGRTMAX.
private[emile] object SignalRange:
  inline val Kill = 9
  inline val Stop = 19
  inline val Max = 64
