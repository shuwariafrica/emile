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
package emile.compress

// Where a codec call runs: on its loop worker only when the measured table expects it within the
// loop budget, charged for the block it may complete, scaled by the session's own measured calls.
final class PlacementSpec extends munit.FunSuite:

  // A session past its first call, which the first-call rule would otherwise decide.
  private def warm(p: Placement): Placement =
    p.observed(64, ends = false, 0)
    p.observed(0, ends = true, 0)
    p

  test("a session's first call runs on the lane") {
    assertEquals(Placement.deflate(1).where(16, ends = false), Where.Lane)
  }

  test("a zstd update that cannot complete its block stays on the loop") {
    assertEquals(warm(Placement.zstd(3)).where(16384, ends = false), Where.Loop)
  }

  test("the zstd update that completes its 128 KiB block is charged for the block and leaves the loop") {
    val z = warm(Placement.zstd(3))
    (1 to 31).foreach(_ => z.observed(4096, ends = false, 1000))
    assertEquals(z.heldBytes, 31L * 4096)
    assertEquals(z.predicted(4096, ends = false), Curve(Table.curves(("zstd", 3))._1).at(131072))
    assertEquals(z.where(4096, ends = false), Where.Lane)
  }

  test("an incremental encoder is charged only for what a call brings") {
    val d = warm(Placement.deflate(6))
    (1 to 30).foreach(_ => d.observed(4096, ends = false, 20000))
    assertEquals(d.where(4096, ends = false), Where.Loop, "a 4 KiB deflate update after 30 left the loop")
    assertEquals(warm(Placement.deflate(6)).where(65536, ends = false), Where.Lane, "a 64 KiB deflate update stayed")
  }

  test("brotli's flush is charged for everything since the last flush at a heavy quality, and not at a light one") {
    val heavy = warm(Placement.brotli(11, 22))
    heavy.observed(1024, ends = false, 1000)
    assertEquals(heavy.where(0, ends = true), Where.Lane, "a quality 11 1 KiB message's flush stayed on the loop")
    val light = warm(Placement.brotli(9, 22))
    light.observed(64, ends = false, 100)
    assertEquals(light.where(0, ends = true), Where.Loop, "a quality 9 64-byte message's flush left the loop")
  }

  test("easy data does not move a call that completes a block onto the loop") {
    val easy = warm(Placement.zstd(9))
    (1 to 31).foreach(_ => easy.observed(4096, ends = false, 10))
    assertEquals(easy.where(4096, ends = false), Where.Lane)
  }

  test("measured slow calls move a session's calls off the loop") {
    val slow = warm(Placement.deflate(1))
    assertEquals(slow.where(4096, ends = false), Where.Loop)
    (1 to 12).foreach(_ => slow.observed(4096, ends = false, 400000))
    assertEquals(slow.where(4096, ends = false), Where.Lane)
  }

  test("a heavy brotli quality's block follows its window, as brotli computes it") {
    assertEquals(Family.brotli(9, 22), Family.Buffered(1L << 18, sinceFlush = true))
    assertEquals(Family.brotli(10, 17), Family.Buffered(1L << 17, sinceFlush = true))
    assertEquals(Family.brotli(11, 16), Family.Buffered(1L << 16, sinceFlush = true))
    assertEquals(Family.brotli(3, 22), Family.Buffered(1L << 14, sinceFlush = false))
    assertEquals(Family.brotli(1, 22), Family.Incremental)
  }

  test("every decompressing call runs on the lane") {
    assertEquals(Decoding.where, Where.Lane)
  }

end PlacementSpec
