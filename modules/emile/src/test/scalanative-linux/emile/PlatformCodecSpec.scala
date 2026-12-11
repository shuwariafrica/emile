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

// The codec laws for this platform's own vocabulary, and the refusals each construction contract
// promises. A form this platform does not have must fail loudly rather than be reinterpreted, which
// is the whole point of the text contract.
final class PlatformCodecSpec extends ScalaCheckSuite, ValueCodecLaws:

  private val names: Gen[String] = Gen.chooseNum(1, 40).flatMap(n => Gen.stringOfN(n, Gen.alphaNumChar))

  private given Arbitrary[Uid] = Arbitrary(Gen.choose(0L, Uid.MaxValue).map(Uid.ofUnsafe))
  private given Arbitrary[Gid] = Arbitrary(Gen.choose(0L, Gid.MaxValue).map(Gid.ofUnsafe))
  private given Arbitrary[Permissions] = Arbitrary(Gen.choose(0, Permissions.MaxValue).map(Permissions.ofUnsafe))

  private given Arbitrary[IPCAddress] = Arbitrary(
    Gen.oneOf(
      names.map(n => IPCAddress.Path(s"/run/$n.sock")),
      names.map(IPCAddress.Abstract(_)),
      Gen.const(IPCAddress.Autobind),
      Gen.const(IPCAddress.Unnamed)
    )
  )

  valueCodecLaws[Uid]("Uid")
  valueCodecRenderWithin[Uid]("Uid")(c => c >= '0' && c <= '9')
  valueCodecLaws[Gid]("Gid")
  valueCodecRenderWithin[Gid]("Gid")(c => c >= '0' && c <= '9')
  valueCodecLaws[Permissions]("Permissions")
  valueCodecRenderWithin[Permissions]("Permissions")(c => c >= '0' && c <= '7')
  valueCodecLaws[IPCAddress]("IPCAddress")

  private val octal: Gen[Char] = Gen.choose('0', '7')

  valueCodecRefuses[Permissions](
    "Permissions",
    Gen.oneOf(
      Gen.const("0888"),
      Gen.const("rwxr-xr-x"),
      Gen.choose(0, 3).flatMap(n => Gen.listOfN(n, octal)).flatMap(digits => Gen.oneOf('8', '9').map(d => (digits :+ d).mkString)),
      Gen.listOfN(9, Gen.oneOf('r', 'w', 'x', '-')).map(_.mkString),
      Gen.choose(4, 7).flatMap(n => Gen.listOfN(n, octal)).flatMap(digits => Gen.choose('1', '7').map(d => (d :: digits).mkString))
    )
  )

  valueCodecRefuses[SignalNumber](
    "SignalNumber",
    Gen.oneOf(
      Gen.const("SIGNOTAREALSIGNAL"),
      Gen.const("0"),
      Gen.choose(SignalNumber.MaxValue + 1, Int.MaxValue).map(_.toString),
      Gen.chooseNum(1, 20).flatMap(n => Gen.stringOfN(n, Gen.alphaUpperChar)).map(name => s"SIGNOTA$name")
    )
  )

  valueCodecRefuses[IPCAddress](
    "IPCAddress",
    Gen.oneOf(
      Gen.const(""),
      Gen.const("unix:"),
      Gen.choose(IPCAddress.SunPathMax + 1, IPCAddress.SunPathMax + 64).map(n => "unix:" + "x" * n),
      Gen.choose(IPCAddress.SunPathMax, IPCAddress.SunPathMax + 64).map(n => "abstract:" + "x" * n)
    )
  )

  test("Uid and Gid refuse the -1 sentinel and everything above it") {
    assert(Uid.of(-1L).isLeft)
    assert(Uid.of(Uid.MaxValue + 1).isLeft)
    assert(Gid.of(-1L).isLeft)
    assert(Gid.of(Gid.MaxValue + 1).isLeft)
    assertEquals(Uid.of(0L), Right(Uid(0L)))
  }

  test("Permissions admits an octal mode within 0..7777, with or without the leading zero") {
    assert(Permissions.of(-1).isLeft)
    assert(Permissions.of(Permissions.MaxValue + 1).isLeft)
    val codec = summon[ValueCodec[Permissions]]
    assertEquals(codec.decode("0644"), Right(Permissions(0x1a4)))
    assertEquals(codec.decode("644"), Right(Permissions(0x1a4)))
    assertEquals(codec.encode(Permissions(0x1a4)), "0644")
  }

  test("the permission triple builds the mode word each preset names") {
    assertEquals(Permissions(RWX.rw, RWX.r, RWX.r), Permissions(0x1a4))
    assertEquals(Permissions(RWX.rwx, RWX.rx, RWX.rx), Permissions(0x1ed))
    assertEquals(Permissions(RWX.rw, RWX.none, RWX.none), Permissions(0x180))
    assertEquals(Permissions(RWX.rw, RWX.rw, RWX.none), Permissions(0x1b0))
  }

  test("RWX unions its bits and refuses a position outside 0..7") {
    assertEquals(RWX.r | RWX.w, RWX.rw)
    assertEquals(RWX.r | RWX.w | RWX.x, RWX.rwx)
    assertEquals(RWX.rw | RWX.rw, RWX.rw)
    assert(RWX.of(8).isLeft)
    assert(RWX.of(-1).isLeft)
    assertEquals(RWX.of(7), Right(RWX.rwx))
  }

  test("the IPCAddress codec reads every form this platform has and renders the prefixed one") {
    val codec = summon[ValueCodec[IPCAddress]]
    assertEquals(codec.decode("unix:/run/x.sock"), Right(IPCAddress.Path("/run/x.sock")))
    assertEquals(codec.decode("/run/x.sock"), Right(IPCAddress.Path("/run/x.sock")))
    assertEquals(codec.decode("abstract:emile"), Right(IPCAddress.Abstract("emile")))
    assertEquals(codec.decode("autobind"), Right(IPCAddress.Autobind))
    assertEquals(codec.decode("unnamed"), Right(IPCAddress.Unnamed))
    assertEquals(codec.encode(IPCAddress.Path("/run/x.sock")), "unix:/run/x.sock")
    assertEquals(codec.encode(IPCAddress.Abstract("emile")), "abstract:emile")
    assertEquals(codec.encode(IPCAddress.Autobind), "autobind")
    assertEquals(codec.encode(IPCAddress.Unnamed), "unnamed")
  }

  test("the SignalNumber codec reads a name with or without the prefix, in any case, or a decimal") {
    val codec = summon[ValueCodec[SignalNumber]]
    assertEquals(codec.decode("SIGTERM"), Right(SignalNumber.SIGTERM: SignalNumber))
    assertEquals(codec.decode("term"), Right(SignalNumber.SIGTERM: SignalNumber))
    assertEquals(codec.decode("SigTerm"), Right(SignalNumber.SIGTERM: SignalNumber))
    assertEquals(codec.decode(SignalNumber.unwrap(SignalNumber.SIGTERM).toString), Right(SignalNumber.SIGTERM: SignalNumber))
    assertEquals(codec.encode(SignalNumber.SIGTERM), "SIGTERM")
  }

  test("an IPCAddress refusal names the constraint and never echoes the input") {
    val codec = summon[ValueCodec[IPCAddress]]
    codec.decode("") match
      case Left(ValueCodec.Invalid(detail)) => assert(detail.contains("non-empty"))
      case other => fail(s"expected a typed Invalid, got: $other")
    val marker = "echo-marker-"
    codec.decode("unix:" + marker * (IPCAddress.SunPathMax / marker.length + 1)) match
      case Left(ValueCodec.Invalid(detail)) => assert(!detail.contains(marker), detail)
      case other => fail(s"expected a typed Invalid, got: $other")
  }

end PlatformCodecSpec
