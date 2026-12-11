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
package emile.unsafe

import scala.scalanative.unsafe.*
import scala.scalanative.unsigned.*

// The libuv floor, 1.51.0, as the first poller checks it against the libuv this process runs. CI's
// cell built on libuv 1.51.0 alone runs this at the floor itself.
final class LibUVFloorSpec extends munit.FunSuite:

  test("the floor check accepts a libuv at or above 1.51.0") {
    val running = FloorTest.uv_version()
    assert(running >= 0x013300.toUInt, f"this process runs libuv ${running.toInt}%06x, below the floor")
    assertEquals(FloorTest.emile_libuv_floor_met(), 1)
    LibUVFloor.require()
  }

@extern
private object FloorTest:
  def uv_version(): CUnsignedInt = extern
  def emile_libuv_floor_met(): CInt = extern
