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
import scala.jdk.CollectionConverters.*

// An `export` forwarder's signature is the exported member's as the companion's compiler run maps it,
// and a run in which no file imports capture checking maps every capture away. An incremental build
// recompiles a companion alone, so a companion that exports a capture-checked seam must import capture
// checking itself; a clean build cannot show the omission, so the sources are checked.
final class ExportedSeamsSpec extends munit.FunSuite:

  private val root: Path =
    val stream = getClass.getResourceAsStream("/emile-seams.root")
    try Path.of(new String(stream.readAllBytes(), "UTF-8").trim)
    finally stream.close()

  private val Checked = "import scala.language.experimental.captureChecking"

  private def sources: List[(Path, String)] =
    val modules = root.resolve("modules")
    val walk = Files.walk(modules)
    try
      walk.iterator.asScala
        .filter(p => p.toString.endsWith(".scala") && p.toString.contains("/src/main/"))
        .map(p => (p, Files.readString(p)))
        .toList
    finally walk.close()

  test("every file that exports an object of a capture-checked file imports capture checking") {
    val all = sources
    val checkedObjects = all
      .collect {
        case (_, text) if text.linesIterator.exists(_.trim == Checked) =>
          """(?m)^object (\w+)""".r.findAllMatchIn(text).map(_.group(1)).toSet
      }
      .flatten
      .toSet
    val exports = for
      (path, text) <- all
      m <- """(?m)^\s*export (\w+)\.""".r.findAllMatchIn(text).toList
      if checkedObjects.contains(m.group(1))
    yield (path, m.group(1), text.linesIterator.exists(_.trim == Checked))
    assert(exports.nonEmpty, "no file exports an object of a capture-checked file")
    val unchecked = exports.collect { case (path, name, false) => s"${root.relativize(path)} exports $name" }
    assertEquals(unchecked, Nil)
  }

end ExportedSeamsSpec
