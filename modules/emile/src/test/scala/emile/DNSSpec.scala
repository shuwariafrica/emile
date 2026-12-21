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

import cats.syntax.all.*
import com.comcast.ip4s.Hostname
import com.comcast.ip4s.IDN
import com.comcast.ip4s.IpAddress
import com.comcast.ip4s.Port

// Covers `DNS`: forward and reverse resolution of the loopback host, which the platform resolver
// answers locally without a network.
final class DNSSpec extends EmileSuite:

  private val localhost: Hostname = Hostname.fromString("localhost").get
  private val loopback: IpAddress = IpAddress.fromString("127.0.0.1").get

  test("resolve(host, port) returns the loopback address") {
    DNS
      .resolve(localhost, Port.fromInt(0).get)
      .absolve
      .map(addresses => assert(addresses.toList.exists(_.host.isLoopback)))
  }

  test("resolve(host) returns the loopback address") {
    DNS.resolve(localhost).absolve.map(addresses => assert(addresses.toList.exists(_.isLoopback)))
  }

  // The resolver's text is returned as it answered, whatever grammar it follows; a name it gives for
  // the loopback resolves back to the loopback.
  test("reverse gives the resolver's own name for the loopback, which resolves back to it") {
    DNS
      .reverse(loopback)
      .flatMap(name => DNS.resolve(name).map(addresses => (name, addresses)))
      .absolve
      .map((name, addresses) => assert(addresses.toList.exists(_.isLoopback), s"$name resolved to $addresses"))
  }

  test("resolve of a nonexistent host fails with UnknownHost") {
    val invalid = Hostname.fromString("nonexistent.invalid").get
    DNS.resolve(invalid, Port.fromInt(0).get).either.absolve.map {
      case Left(EmileError.DNS.UnknownHost(host)) => assertEquals(host, "nonexistent.invalid")
      case other => fail(s"expected UnknownHost, got: $other")
    }
  }

  test("a label holding an underscore reaches the resolver") {
    DNS.resolve("_emile-no-such-host.invalid").either.absolve.map {
      case Left(EmileError.DNS.UnknownHost(_)) => ()
      case other => fail(s"expected the resolver's UnknownHost, got: $other")
    }
  }

  test("an IP literal resolves to itself, and one with a leading zero is refused for its two readings") {
    for
      literal <- DNS.resolve("127.0.0.1").absolve
      octal <- DNS.resolve("0177.0.0.1").either.absolve
    yield
      assertEquals(literal.toList, List(loopback))
      assert(refusedWith(octal, "leading zeros"), s"0177.0.0.1: $octal")
  }

  // A text longer than any address is no literal, so the rule parses it as none: without that bound, 127
  // one-digit labels cost a parse per part, past the loop's budget.
  test("the rule parses no text longer than a literal as an address") {
    var parses = 0 // scalafix:ok DisableSyntax.var
    val counting = new Vocabulary[IpAddress]:
      def parse(text: String): Option[IpAddress] =
        parses += 1
        IpAddress.fromString(text)
      def zoned(address: IpAddress): Boolean = address.fold(_ => false, _ => true)
    ResolverRule.check(List.fill(127)("1").mkString("."), counting): Unit
    assertEquals(parses, 0, "a 253-character text was parsed as an address")
    ResolverRule.check("2001:db8::1", counting): Unit
    assertEquals(parses, 1)
  }

  // The rule runs on the calling loop worker, so its costliest admitted texts and a zone's lookup each stay
  // within the loop's 100 us budget at the 90th percentile, linked as a release build links it.
  test("the rule's costliest texts and a zone's lookup stay within the loop's budget") {
    val vocabulary = new Vocabulary[IpAddress]:
      def parse(text: String): Option[IpAddress] = IpAddress.fromString(text)
      def zoned(address: IpAddress): Boolean = address.fold(_ => false, _ => true)
    val label = "a" * 62
    val classes: List[(String, () => Unit)] = List(
      "127 one-digit labels" -> (() => ResolverRule.check(List.fill(127)("1").mkString("."), vocabulary): Unit),
      "a zoned IPv6 literal" -> (() => ResolverRule.check("fe80::1%lo", vocabulary): Unit),
      "a 253-character name" -> (() => ResolverRule.check(List.fill(4)(label).mkString(".") + ".com", vocabulary): Unit),
      "a refused non-ASCII name" -> (() => ResolverRule.check("b\u00fccher.example", vocabulary): Unit),
      "a zone's lookup" -> (() => unsafe.ZoneScope.of("lo"): Unit)
    )
    classes.foreach { (name, run) =>
      (1 to 200).foreach(_ => run())
      val nanos = Array
        .tabulate(1000) { _ =>
          val start = System.nanoTime()
          run()
          System.nanoTime() - start
        }
        .sorted
      val p90 = nanos(900)
      assert(p90 < 100000L, s"$name took $p90 ns at the 90th percentile")
    }
  }

  test("text past a name's length is refused before it is read") {
    for
      long <- DNS.resolve("a" * 600).either.absolve
      supplementary <- DNS.resolve("\ud835\udc1a" * 255).either.absolve
    yield
      assert(refusedWith(long, "longer than a name"), s"600 characters: $long")
      assert(refusedWith(supplementary, "longer than a name"), s"255 code points: $supplementary")
  }

  test("text outside ASCII is refused with what to pass instead") {
    val cases = List(
      "b\u00fccher.example" -> "pass the name's A-labels",
      "\uff11\uff12\uff17.\uff10.\uff10.\uff11" -> "write it with ASCII digits",
      "printer.loc\u00e1l" -> "pass the name's A-labels",
      "dr\u00fccker.local" -> "multicast DNS",
      "fe80::1%\u00e9th0" -> "a zone is an interface's name or index"
    )
    cases
      .traverse((text, detail) => DNS.resolve(text).either.absolve.map(result => (text, detail, result)))
      .map(_.foreach((text, detail, result) => assert(refusedWith(result, detail), s"$text: $result")))
  }

  test("a refusal shows a control character in peer text as an escape") {
    DNS.resolve("b\u00fccher\u0007.example").either.absolve.map { result =>
      assert(refusedWith(result, "\\u{0007}"), s"$result")
    }
  }

  // An IDN's own Punycode is not the name's A-labels, so the typed door refuses its U-labels as the
  // text door does.
  test("the typed door refuses an IDN holding U-labels as the text door does") {
    val idn = IDN.fromString("b\u00fccher.example").getOrElse(fail("ip4s reads the IDN"))
    DNS.resolve(idn, Port.fromInt(0).get).either.absolve.map(result => assert(refusedWith(result, "pass the name's A-labels"), s"$result"))
  }

  private def refusedWith[A](result: Either[EmileError.DNS, A], detail: String): Boolean =
    result match
      case Left(EmileError.DNS.InvalidName(text)) => text.contains(detail)
      case _ => false

end DNSSpec
