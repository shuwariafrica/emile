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

import scala.annotation.internal.sharable

import cats.effect.unsafe.IORuntime

import munit.CatsEffectSuite

// Base suite for emile's cats-effect tests: every test runs on one shared libuv-backed
// `IORuntime`. The runtime itself is held by EmileSuite.
abstract class EmileSuite extends CatsEffectSuite:
  implicit override lazy val munitIORuntime: IORuntime = EmileSuite.SharedRuntime

// Holds the process-shared libuv IORuntime for EmileSuite.
object EmileSuite:

  // One libuv `IORuntime` shared across every EmileSuite, which synchronises its own state; a
  // shutdown hook releases it when the test binary exits.
  @sharable lazy val SharedRuntime: IORuntime =
    val rt = Emile.unsafeRuntime(LoopConfig.default)
    java.lang.Runtime.getRuntime.addShutdownHook(new Thread(() => rt.shutdown(), "emile-test-shutdown"))
    rt
