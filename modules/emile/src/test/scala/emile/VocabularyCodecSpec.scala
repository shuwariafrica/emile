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

import boilerplate.ValueCodec
import boilerplate.testkit.ValueCodecLaws
import boilerplate.testkit.fixtures.*

import munit.ScalaCheckSuite
import org.scalacheck.Arbitrary
import org.scalacheck.Gen

// The codec laws for the vocabulary types every platform carries, plus the refusals their
// construction contracts promise. Generators build through the companions' own constructors, so
// every generated value is canonical by construction.
final class VocabularyCodecSpec extends ScalaCheckSuite, ValueCodecLaws:

  private given Arbitrary[Pid] = Arbitrary(Gen.choose(0, Int.MaxValue).map(Pid.ofUnsafe))

  private given Arbitrary[SignalNumber] =
    Arbitrary(Gen.choose(1, SignalNumber.MaxValue).map(SignalNumber.ofUnsafe))

  valueCodecLaws[Pid]("Pid")
  valueCodecRenderWithin[Pid]("Pid")(c => c >= '0' && c <= '9')
  valueCodecLaws[SignalNumber]("SignalNumber")

  valueCodecRefuses[Pid](
    "Pid",
    Gen.oneOf(
      Gen.const("-1"),
      Gen.const("seven"),
      Gen.choose(Int.MinValue, -1).map(_.toString),
      Gen.nonEmptyListOf(Gen.alphaChar).map(_.mkString)
    )
  )

  test("Pid refuses a negative identifier and admits zero") {
    assert(Pid.of(-1).isLeft)
    assertEquals(Pid.of(0), Right(Pid(0)))
  }

  test("SignalNumber refuses a number outside 1..MaxValue") {
    assert(SignalNumber.of(0).isLeft)
    assert(SignalNumber.of(SignalNumber.MaxValue + 1).isLeft)
    assert(SignalNumber.of(1).isRight)
    assert(SignalNumber.of(SignalNumber.MaxValue).isRight)
  }

  test("Catchable admits every watchable signal and refuses SIGKILL and SIGSTOP") {
    PlatformFixtures.uncatchable.foreach(signal => assert(CatchableSignal.of(SignalNumber.unwrap(signal)).isLeft, s"$signal was admitted"))
    assert(CatchableSignal.of(SignalNumber.unwrap(PlatformFixtures.termination)).isRight)
  }

  test("an unnamed but valid signal number renders as its decimal") {
    val unnamed = SignalNumber.ofUnsafe(SignalNumber.MaxValue)
    val codec = summon[ValueCodec[SignalNumber]]
    assertEquals(codec.encode(unnamed), SignalNumber.MaxValue.toString)
    assertEquals(codec.decode(codec.encode(unnamed)), Right(unnamed))
  }

end VocabularyCodecSpec
