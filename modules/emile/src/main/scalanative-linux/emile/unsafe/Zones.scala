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

import scala.scalanative.posix.errno.ENODEV
import scala.scalanative.unsafe.*

import boilerplate.CText

import emile.ErrorCode

// A link-local literal's zone as an interface index, through emile_zone.c: SIOCGIFINDEX on an AF_UNIX
// socket of emile's own, so a failed lookup is told apart from a name no interface has, and a unit
// whose address families exclude AF_INET still resolves its zones.
private[emile] object Zones:

  def index(name: CText): ZoneLookup =
    val out = stackalloc[CUnsignedInt]()
    val rc = ZonesNative.emile_zone_index(name.unsafePtr, out)
    if rc == 0 then ZoneLookup.Found((!out).toInt)
    else if rc == -ENODEV then ZoneLookup.NoInterface
    else ZoneLookup.Failed(ErrorCode(rc))

@extern private object ZonesNative:
  def emile_zone_index(name: CString, index: Ptr[CUnsignedInt]): CInt = extern
