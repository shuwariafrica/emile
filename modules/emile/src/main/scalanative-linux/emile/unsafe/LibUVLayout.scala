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

// The libuv struct layouts that differ per platform, in their Unix shape. Aliased into `LibUV` under the
// names the FFI surface uses, so shared code names one type and each target compiles against its own layout.
private[emile] object LibUVLayout:

  // `uv_buf_t`: `{char* base; size_t len;}` on Unix, against `{ULONG len; char* base;}` on Windows.
  type Buf = CStruct2[Ptr[Byte], CSize]

  // `uv_timespec_t` - `long`-based seconds and nanoseconds. `CLong` is pointer-wide on Scala Native, which is
  // the Unix width; Win64's `long` is 32-bit.
  type Timespec = CStruct2[CLong, CLong]
