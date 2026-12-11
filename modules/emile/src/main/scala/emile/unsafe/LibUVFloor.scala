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

// emile needs libuv 1.51.0 or later. A build against an older <uv.h> stops in emile_libuv_floor.c; a
// program run against an older shared libuv than it was built for is stopped here, at its runtime's
// first poller, before any loop exists.
private[emile] object LibUVFloor:

  def require(): Unit =
    if FloorNative.emile_libuv_floor_met() == 0 then
      throw new IllegalStateException( // scalafix:ok DisableSyntax.throw
        s"emile requires libuv 1.51.0 or later; this process runs libuv ${fromCString(FloorNative.uv_version_string())}"
      )

@extern private object FloorNative:
  def emile_libuv_floor_met(): CInt = extern
  def uv_version_string(): CString = extern
