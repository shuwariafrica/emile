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

import munit.FunSuite

import emile.unsafe.LibUVPoller

// The loop options this platform's libuv honours, and that a poller built with them runs. Which
// options exist is a platform fact, so both rows are platform-resident.
final class LoopConfigSpec extends FunSuite:

  test("the presets carry this platform's loop options") {
    assert(!LoopConfig.default.blockProfilerSignal)
    assert(!LoopConfig.default.useIoUringSqpoll)
    assert(LoopConfig.profilerProfile.blockProfilerSignal)
  }

  test("the profiler preset configures and constructs a poller") {
    val poller = new LibUVPoller(LoopConfig.profilerProfile, _ => true)
    assert(poller.dispatch(), "the loop ran a pass")
    poller.close()
  }
