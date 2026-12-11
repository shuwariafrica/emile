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
import scala.language.experimental.captureChecking

import boilerplate.Read
import boilerplate.Slice
import boilerplate.effect.Eff

/** The operations of [[CInbox]] that lend its posted messages, reached as `inbox.consume(f)`, with
  * the lending rules of [[SocketSeams]].
  */
object CInboxSeams:

  extension (inbox: CInbox)

    /** Drains posted messages in post order on the inbox's loop thread, lending `f` a read view of
      * each for the length of the call, until the effect is cancelled. The view points into the
      * ring and is released when `f` returns. `f` must not block, nor wait on work its own loop
      * must do. A `Left` ends the drain with the message still in the inbox, so a later `consume`
      * receives it first; a consumer that judges a message unprocessable reports it and answers
      * `Right(())`, which skips it. A second concurrent `consume` or `chunks` fails with
      * [[EmileError.IO.ConflictingOperation]].
      */
    def consume[E <: Throwable](f: Slice[Read]^ => Either[E, Unit]): Eff[EmileError.IO | E, Unit] =
      CInboxCore.consumeOn(CInbox.state(inbox), f)

    /** As the refusing `consume`, for a drain that takes every message: it ends only when the
      * effect is cancelled or the inbox releases.
      */
    @targetName("consumeAll")
    def consume(f: Slice[Read]^ => Unit): Eff[EmileError.IO, Unit] =
      CInboxCore.consumeOn[Nothing](CInbox.state(inbox), view => Right(f(view)))

  end extension

end CInboxSeams
