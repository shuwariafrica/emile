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

import boilerplate.TypedError
import boilerplate.effect.Eff
import boilerplate.effect.UEff
import cats.effect.IO

// Covers `Emile.runtime` and the standalone runners: the resource builds a fresh libuv
// `IORuntime` and shuts it down on release, `runEff` returns the effect's typed result at whatever
// channel it carries, and `run` returns the value of one that cannot fail.
final class EmileSpec extends EmileSuite:

  // A caller's own error root, to prove a channel that is not emile's reifies arm by arm.
  final case class HostError(detail: String) extends TypedError(detail, None)

  test("runtime resource acquires a live libuv IORuntime and releases it") {
    Emile.runtime.use(rt => IO.cede.evalOn(rt.compute)).void
  }

  test("runEff returns a success as Right") {
    IO.blocking(Emile.runEff(Eff.succeed(42): Eff[EmileError, Int]))
      .assertEquals(Right(42): Either[EmileError, Int])
  }

  test("runEff returns a typed failure as Left rather than raising it") {
    IO.blocking(Emile.runEff(Eff.fail(EmileError.IO.EndOfStream): Eff[EmileError, Unit]))
      .assertEquals(Left(EmileError.IO.EndOfStream): Either[EmileError, Unit])
  }

  test("runEff reifies a union of emile's errors and the caller's own, arm by arm") {
    type Channel = EmileError | HostError
    val mine: Eff[Channel, Int] = Eff.fail(HostError("mine"))
    val emiles: Eff[Channel, Int] = Eff.fail(EmileError.IO.EndOfStream)
    IO.blocking((Emile.runEff(mine), Emile.runEff(emiles))).map { (fromHost, fromEmile) =>
      assertEquals(fromHost, Left(HostError("mine")): Either[Channel, Int])
      assertEquals(fromEmile, Left(EmileError.IO.EndOfStream): Either[Channel, Int])
    }
  }

  test("runEff returns the value of an effect that cannot fail, with no Either to unwrap") {
    IO.blocking(Emile.runEff(Eff.succeed(42))).assertEquals(42)
  }

  // An infallible channel resolved through the general runner's ErrorTest would widen E to Throwable,
  // whose test is the identity: every defect would come back as a Left instead of raising. The pinned
  // overload is what stops that, and this row is what keeps it.
  test("an infallible effect handed to runEff is run rather than reified, so a defect still raises") {
    val defective: UEff[Int] = IO.raiseError(new RuntimeException("boom"))
    IO.blocking(scala.util.Try(Emile.runEff(defective)))
      .map(outcome => assert(outcome.isFailure, s"the defect was captured as a value: $outcome"))
  }
end EmileSpec
