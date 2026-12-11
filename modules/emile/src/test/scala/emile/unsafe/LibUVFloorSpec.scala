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

// The libuv floor, 1.51.0, as the first poller checks it against the libuv this process runs.
final class LibUVFloorSpec extends munit.FunSuite:

  test("the floor refuses a libuv below 1.51.0 and admits 1.51.0 and later") {
    assertEquals(FloorTest.emile_libuv_floor_admits(0x0132ff.toUInt), 0, "1.50.255 admitted")
    assertEquals(FloorTest.emile_libuv_floor_admits(0x012fff.toUInt), 0, "1.47.255 admitted")
    assertEquals(FloorTest.emile_libuv_floor_admits(0x013300.toUInt), 1, "1.51.0 refused")
    assertEquals(FloorTest.emile_libuv_floor_admits(0x020000.toUInt), 1, "2.0.0 refused")
  }

@extern
private object FloorTest:
  def emile_libuv_floor_admits(version: CUnsignedInt): CInt = extern
