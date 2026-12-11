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

import scala.scalanative.unsafe.*

// IPCAddress's forms are the arm's own; the shared engine never constructs or matches one, and only hands it
// back to the seams below.
final class IPCAddress

// The marshalling and the pre-flight refusals every arm owes the shared bind and connect engine.
object IPCAddress:

  // The buffer the engine stackallocs for a name before writeName fills it: at least the longest
  // wire name this platform admits.
  private[emile] inline val NameMax = 0

  // The reason `address` cannot be bound with `options`, or None. Every refusal the engine must make
  // before touching the platform lives here, so the engine itself stays kind-agnostic.
  private[emile] def validateBind(address: IPCAddress, options: IPCOptions): Option[String] = ???

  // The reason `address` cannot be connected to, or None.
  private[emile] def validateConnect(address: IPCAddress): Option[String] = ???

  // Writes the platform's wire form of `address` into `buf` and answers its byte length. Called only
  // after validation has passed, and never asked to write more than NameMax bytes.
  private[emile] def writeName(address: IPCAddress, buf: Ptr[Byte]): CSize = ???

  // Reads back the name a bound or connected handle carries, through the getter the engine supplies
  // (uv_pipe_getsockname / uv_pipe_getpeername). Left is the libuv rc.
  private[emile] def capturePipeName(
    getter: (Ptr[Byte], CString, Ptr[CSize]) => CInt,
    handle: Ptr[Byte]
  ): Either[Int, IPCAddress] = ???
end IPCAddress
