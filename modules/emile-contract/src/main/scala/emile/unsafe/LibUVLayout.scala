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

// The C layouts the shared libuv bindings name. Every arm declares these three aliases; the field
// widths and the struct order behind them are the platform's own - Win64's `long` is 32-bit where
// this one is pointer-wide, and the alias is where that difference is expressed.
private[emile] object LibUVLayout:

  // uv_buf_t: base pointer and length, in whichever order the platform's header declares them.
  type Buf = CStruct2[Ptr[Byte], CSize]

  // uv_timespec_t: seconds and nanoseconds, at the platform's own width.
  type Timespec = CStruct2[CLong, CLong]

  // uv_process_options_t, field for field: exit_cb, file, args, env, cwd, flags, stdio_count,
  // stdio, uid, gid. The trailing pair is uid_t/gid_t here and unsigned char on Windows.
  type ProcessOptions = CStruct10[
    LibUV.ExitCB,
    CString,
    Ptr[CString],
    Ptr[CString],
    CString,
    CUnsignedInt,
    CInt,
    Ptr[LibUV.StdioContainer],
    CUnsignedInt,
    CUnsignedInt
  ]
end LibUVLayout
