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

import scala.annotation.tailrec
import scala.collection.mutable

// What `DNS.resolve(name: String, ...)` resolves host text to: an IP literal's address as the
// vocabulary read it, with its zone, which resolves to itself and never reaches C as text; or a
// name, which goes to the resolver.
private[emile] enum ResolverText[+A] derives CanEqual:
  case Literal(address: A, zone: Option[String])
  case Name(text: String)

// The vocabulary's part of the rule, in either variant: its address parser, and whether an address
// takes a zone (an IPv6 one).
private[emile] trait Vocabulary[A]:
  def parse(text: String): Option[A]
  def zoned(address: A): Boolean

// The host text a resolver door takes, in both variants: an IP literal whose text every reader
// reads as the same address (the vocabulary's parse, with no IPv4 part that a C reader takes as
// octal), an IPv6 one with an optional `%zone`; or a name whose labels a resolver takes, so Linux's
// `_gateway` and service labels resolve where a URL host grammar refuses them, and a name's A-labels
// resolve as the name. Every text is bounded first. Text holding non-ASCII is refused, the refusal
// saying what the text is (a name's label, an address, a zone, a multicast DNS name, a separator):
// emile maps no U-label, since a partial mapping can resolve another host than its writer meant.
// Everything else is refused, among it every inet_aton numeric form that is not such a literal.
private[emile] object ResolverRule:
  // A name's 253 characters and a final dot: no longer text is a name or a literal.
  val MaxText = 254

  // Linux's dev_valid_name: 1 to 15 bytes (IFNAMSIZ less its NUL), not "." or "..", no '/', ':' or
  // whitespace.
  private def zone(z: String): Boolean =
    z.nonEmpty && z.length < 16 && z != "." && z != ".." && !z.exists(c => c == '/' || c == ':' || c.isWhitespace || c > 127)

  // The longest text of an address: eight groups of four hex digits with an IPv4 tail.
  val MaxAddress = 45

  // A literal's text is at most MaxAddress characters, so a longer text is no literal and costs no pattern
  // or parse per part, which for 127 one-digit labels is a hundred times a name's walk; it holds only hex
  // digits, ':' and '.', and each dotted-decimal part has no leading zero: inet_aton, and so the C
  // resolver, reads "010" as 8 where a vocabulary may read 10.
  // 0, or one to three decimal digits not beginning with 0.
  private def decimalPart(p: String): Boolean =
    p == "0" || (p.nonEmpty && p.length <= 3 && p(0) >= '1' && p(0) <= '9' && p.forall(c => c >= '0' && c <= '9'))
  private def unambiguous(address: String): Boolean =
    address.nonEmpty && address.length <= MaxAddress && address.forall(c =>
      (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F') || c == ':' || c == '.'
    ) && {
      val dotted = address.split(":", -1).last
      !dotted.contains('.') || dotted.split("\\.", -1).forall(decimalPart)
    }

  private def literal[A](text: String, v: Vocabulary[A]): Option[ResolverText[A]] =
    val at = text.lastIndexOf('%')
    val (address, z) = if at < 0 then (text, None) else (text.take(at), Some(text.drop(at + 1)))
    if !unambiguous(address) then None
    else v.parse(address).filter(a => z.forall(n => v.zoned(a) && zone(n))).map(a => ResolverText.Literal(a, z))

  // inet_aton's numeric forms: 1 to 4 parts, each decimal, octal (leading 0) or hex (0x). The C
  // resolver reads such text as an address, never as a name.
  private def part(p: String): Boolean =
    def all(from: Int)(ok: Char => Boolean): Boolean = p.iterator.drop(from).forall(ok)
    if p.length >= 2 && p(0) == '0' && (p(1) == 'x' || p(1) == 'X') then
      all(2)(c => (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F'))
    else if p.nonEmpty && p(0) == '0' then all(1)(c => c >= '0' && c <= '7')
    else p.nonEmpty && p(0) >= '1' && p(0) <= '9' && all(1)(c => c >= '0' && c <= '9')
  private def numeric(text: String): Boolean =
    val parts = text.split("\\.", -1)
    parts.length >= 1 && parts.length <= 4 && parts.forall(part)

  // A text's code points, an unpaired surrogate as its own: Scala Native 0.5.13's `String.codePoints` drops an
  // unpaired high surrogate, so peer text is read with `codePointAt`.
  private def points(text: String): Array[Int] =
    @tailrec def walk(i: Int, b: mutable.ArrayBuilder[Int]): Array[Int] =
      if i >= text.length then b.result()
      else
        val cp = text.codePointAt(i)
        walk(i + Character.charCount(cp), b += cp)
    walk(0, Array.newBuilder[Int])

  // Default-ignorable letters and marks (Unicode's DerivedCoreProperties): drawn as nothing, so a log line
  // reads as another name. The format and unassigned ones are caught by category.
  private def invisible(cp: Int): Boolean =
    cp == 0x034f || cp == 0x115f || cp == 0x1160 || cp == 0x17b4 || cp == 0x17b5 || (cp >= 0x180b && cp <= 0x180d) ||
      cp == 0x180f || cp == 0x3164 || (cp >= 0xfe00 && cp <= 0xfe0f) || cp == 0xffa0 || (cp >= 0xe0100 && cp <= 0xe01ef)

  // Peer text as a refusal quotes it: each code point a log could take for layout or control, or draw as
  // nothing (controls, format characters, separators, private use, surrogates, unassigned, default-ignorable
  // letters and marks), as `\u{XXXX}`, and `\` and `"` escaped, so the quoted text reads back unambiguously;
  // letters, marks and digits as written.
  def shown(text: String): String =
    val b = new java.lang.StringBuilder(text.length)
    points(text).foreach { cp =>
      if cp == '\\' then b.append("\\\\"): Unit
      else if cp == '"' then b.append("\\\""): Unit
      else if invisible(cp) then b.append(f"\\u{$cp%04X}"): Unit
      else
        Character.getType(cp) match
          case Character.CONTROL | Character.FORMAT | Character.LINE_SEPARATOR | Character.PARAGRAPH_SEPARATOR | Character.SPACE_SEPARATOR |
              Character.PRIVATE_USE | Character.SURROGATE | Character.UNASSIGNED =>
            b.append(f"\\u{$cp%04X}"): Unit
          case _ => b.appendCodePoint(cp): Unit
    }
    b.toString

  // The separators IDNA reads as a dot, by which a refusal names a label.
  private val separator = "[.。．｡]"

  // Fullwidth ASCII (U+FF01 to U+FF5E) as ASCII and the separators IDNA reads as a dot as '.': the reading a
  // URL parser gives such text, used only to say what a refused text is.
  private def folded(text: String): String =
    val b = new java.lang.StringBuilder(text.length)
    points(text).foreach { cp =>
      if cp >= 0xff01 && cp <= 0xff5e then b.append((cp - 0xfee0).toChar): Unit
      else if cp == 0x3002 || cp == 0xff0e || cp == 0xff61 then b.append('.'): Unit
      else b.appendCodePoint(cp): Unit
    }
    b.toString

  // What a text holding non-ASCII is, so the refusal says what the caller should do: a zone outside ASCII
  // (an interface's name); an address written outside ASCII (the vocabulary reads it as one; or, read as a URL
  // parser reads fullwidth forms and separators, it is a literal or a numeric form; or it holds the two colons
  // every IPv6 literal holds and no '/'); a multicast DNS name (its last label `local`, fullwidth too: mDNS names
  // are UTF-8, RFC 6762 section 16, so an A-label is no help); a name, whose A-labels the door takes; or text
  // whose only non-ASCII is a separator.
  private def refusal[A](text: String, v: Vocabulary[A]): String =
    val at = text.indexOf('%')
    val labels = text.split(separator, -1)
    val f = folded(text)
    val local = f.split("\\.", -1).reverse.dropWhile(_.isEmpty).headOption.exists(_.equalsIgnoreCase("local"))
    val readsAsAddress = !f.exists(_ > 127) && (literal(f, v).isDefined || numeric(f))
    if at >= 0 && text.substring(at + 1).exists(_ > 127) then
      s"the zone \"${shown(text.substring(at + 1))}\" holds characters outside ASCII; a zone is an interface's name or index"
    else if v.parse(text).isDefined || readsAsAddress || (text.count(_ == ':') >= 2 && !text.contains('/')) then
      "an IP address written with characters outside ASCII; write it with ASCII digits and separators"
    else
      val i = labels.indexWhere(_.exists(_ > 127))
      if i < 0 then
        val c = points(text).find(_ > 127).getOrElse(0)
        f"a label separator outside ASCII, \\u{$c%04X}; separate labels with '.'"
      else if local then
        s"label ${i + 1}, \"${shown(labels(i))}\", holds characters outside ASCII; a multicast DNS (.local) name outside ASCII is not resolved yet, and an A-label does not name it"
      else s"label ${i + 1}, \"${shown(labels(i))}\", holds characters outside ASCII; pass the name's A-labels (its xn-- form)"
  end refusal

  // Every text is bounded before any step reads it: past 2 * MaxText UTF-16 units at once, then past MaxText
  // code points, so a check's cost is bounded whatever a peer sends, and a name of supplementary-plane letters
  // within MaxText code points is refused for what it is. Text holding non-ASCII is refused for what it is
  // (above).
  def check[A](text: String, v: Vocabulary[A]): Either[String, ResolverText[A]] =
    if text.length > 2 * MaxText || text.codePointCount(0, text.length) > MaxText then Left("text longer than a name")
    else if text.exists(_ > 127) then Left(refusal(text, v))
    else classify(text, v)

  private def classify[A](text: String, v: Vocabulary[A]): Either[String, ResolverText[A]] =
    literal(text, v) match
      case Some(l) => Right(l)
      case None if numeric(text) => Left("a numeric address form readers disagree on; write it as an IP literal without leading zeros")
      case None =>
        val name = if text.endsWith(".") then text.dropRight(1) else text
        if name.isEmpty then Left("an empty name")
        else if name.length > 253 then Left("a name past 253 characters")
        else
          name
            .split("\\.", -1)
            .toList
            .zipWithIndex
            .collectFirst {
              case (l, i) if l.isEmpty || l.length > 63 => s"label ${i + 1} outside 1 to 63 characters"
              case (l, i) if !l.forall(c => c < 128 && (c.isLetterOrDigit || c == '-' || c == '_')) =>
                s"label ${i + 1} holds a character a resolver name cannot"
              case (l, i) if l.startsWith("-") || l.endsWith("-") => s"label ${i + 1} begins or ends with a hyphen"
            }
            .toLeft(ResolverText.Name(text))

end ResolverRule
