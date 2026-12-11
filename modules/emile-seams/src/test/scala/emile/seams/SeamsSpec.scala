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
package emile.seams

import java.nio.file.Files
import java.nio.file.Path

import dotty.tools.dotc.Driver
import dotty.tools.dotc.core.Contexts.ContextBase
import dotty.tools.dotc.interfaces.Diagnostic.ERROR
import dotty.tools.dotc.reporting.StoreReporter

// What a consumer who imports capture checking may do with the views emile lends, each snippet compiled
// as its own unit against emile's own classes: `typeCheckErrors` cannot hold these rows, since it
// compiles its snippet in a nested scope where the capture-checking import is refused.
final class SeamsSpec extends munit.FunSuite:

  private val classpath: String =
    val stream = getClass.getResourceAsStream("/emile-seams.classpath")
    try new String(stream.readAllBytes(), "UTF-8").trim
    finally stream.close()

  // The errors compiling `body` reports, with capture checking imported when `cc`.
  private def errors(cc: Boolean, body: String): List[String] =
    val dir = Files.createTempDirectory("emile-seams")
    try
      val source = dir.resolve("Row.scala")
      val header = if cc then "import scala.language.experimental.captureChecking\n" else ""
      Files.writeString(source, "package rows\n" + header + Imports + body): Unit
      val reporter = new StoreReporter()
      Driver().process(
        Array("-classpath", classpath, "-d", dir.toString, "-Yexplicit-nulls", "-language:strictEquality", source.toString),
        reporter
      ): Unit
      reporter.removeBufferedMessages(using (new ContextBase).initialCtx).filter(_.level == ERROR).map(_.message)
    finally delete(dir)

  private def refused(cc: Boolean, expected: String, body: String): Unit =
    val found = errors(cc, body)
    assert(found.exists(_.contains(expected)), s"expected an error holding '$expected', got: ${found.mkString(" / ")}")

  private def compiles(body: String): Unit =
    assertEquals(errors(cc = true, body), Nil)

  test("a read view returned out of its lend is refused") {
    refused(cc = true, "outlives its scope", "object Row:\n  def f(s: TCPSocket) = s.read(v => Eff.succeed(v))\n")
  }

  test("a closure over a read view returned out of its lend is refused") {
    refused(cc = true, "outlives its scope", "object Row:\n  def f(s: TCPSocket) = s.read(v => Eff.succeed(() => v(0)))\n")
  }

  test("a consumed view stashed past its lend is refused") {
    refused(
      cc = true,
      "cannot flow into capture set",
      """object Row:
        |  def f(s: TCPSocket): Option[Slice[Read]] =
        |    var stash: Option[Slice[Read]] = None
        |    val _ = s.consume[Nothing] { v => stash = Some(v); Right(()) }
        |    stash
        |""".stripMargin
    )
  }

  test("a datagram payload, lent as its own parameter, stashed past its lend is refused") {
    refused(
      cc = true,
      "cannot flow into capture set",
      """object Row:
        |  def f(c: UDPChannel): Option[Slice[Read]] =
        |    var stash: Option[Slice[Read]] = None
        |    val _ = c.consume[Nothing] { (payload, _) => stash = Some(payload); Right(()) }
        |    stash
        |""".stripMargin
    )
  }

  test("a write effect made from a lent view is refused past the lend, kept or returned") {
    refused(
      cc = true,
      "cannot flow into capture set",
      """object Row:
        |  def f(s: TCPSocket): Option[Eff[EmileError.IO, Unit]] =
        |    var stash: Option[Eff[EmileError.IO, Unit]] = None
        |    val _ = s.consume[Nothing] { v => stash = Some(s.write(v)); Right(()) }
        |    stash
        |""".stripMargin
    )
    refused(cc = true, "outlives its scope", "object Row:\n  def f(s: TCPSocket) = s.read(v => Eff.succeed(s.write(v)))\n")
  }

  test("a lent view in a vectored write's sequence is refused") {
    refused(cc = true, "cannot flow into capture set", "object Row:\n  def f(s: TCPSocket) = s.read(v => s.write(Seq(v)))\n")
  }

  test("a codec update effect made from a consumed view is refused past the lend") {
    refused(
      cc = true,
      "cannot flow into capture set",
      """object Row:
        |  def f(s: TCPSocket, d: Deflate.Session): Option[Eff[Nothing, fs2.Chunk[Byte]]] =
        |    var stash: Option[Eff[Nothing, fs2.Chunk[Byte]]] = None
        |    val _ = s.consume[Nothing] { v => stash = Some(d.update(v)); Right(()) }
        |    stash
        |""".stripMargin
    )
  }

  test("a read-only view is refused where emile writes into the caller's bytes") {
    refused(cc = false, "Found:", "object Row:\n  def f(v: Slice[Read]) = Random.fill(v)\n")
  }

  test("a lent view forwarded, copied out, read while its effect runs or fed to a codec inside the lend compiles") {
    compiles(
      """object Row:
        |  def forward(s: TCPSocket) = s.read(v => s.write(v))
        |  def copy(s: TCPSocket) = s.read(v => Eff.succeed(v.toArray))
        |  def during(s: TCPSocket) = s.read(v => Eff.suspend(v.length).flatMap(n => Eff.succeed(n + v.length)))
        |  def codec(s: TCPSocket, d: Deflate.Session) = s.read(v => d.update(v))
        |  def datagram(c: UDPChannel) = c.consume[Nothing] { (payload, envelope) => if payload.length > 0 && envelope.ecn == ECN.NotEct then Right(()) else Right(()) }
        |  def owned(s: TCPSocket, a: Slice[Read], b: Slice[Read]) = s.write(Seq(a, b))
        |""".stripMargin
    )
  }

  private val Imports: String =
    """import boilerplate.*
      |import boilerplate.effect.*
      |import emile.*
      |import emile.compress.zlib.*
      |""".stripMargin

  private def delete(path: Path): Unit =
    if Files.isDirectory(path) then
      val entries = Files.list(path)
      try entries.forEach(delete)
      finally entries.close()
    Files.deleteIfExists(path): Unit

end SeamsSpec
