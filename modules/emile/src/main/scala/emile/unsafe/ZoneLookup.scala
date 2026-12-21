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

import emile.CTexts
import emile.ErrorCode
import emile.ResolverRule

// What looking a zone's name up as an interface gives.
private[emile] enum ZoneLookup derives CanEqual:
  case Found(index: Int)
  case NoInterface
  case Failed(code: ErrorCode)

// Why a zone gives no interface index.
private[emile] enum ZoneRefusal derives CanEqual:
  case NotCText(detail: String)
  case TwoReadings
  case NoInterface
  case IndexOutOfRange
  case Failed(code: ErrorCode)

// A zone's interface index, read alike wherever a zone reaches C, from a resolver's text or from an
// address a program holds: a zone of digits is an index, unless an interface has that name, which
// getaddrinfo reads first (text with two readings, refused); any other zone names an interface, and
// one that names none is refused rather than sent with no zone.
private[emile] object ZoneScope:

  def of(zone: String): Either[ZoneRefusal, Int] =
    CTexts.of("the zone", zone)(ZoneRefusal.NotCText(_)).flatMap { text =>
      val digits = zone.forall(c => c >= '0' && c <= '9')
      Zones.index(text) match
        case ZoneLookup.Found(_) if digits => Left(ZoneRefusal.TwoReadings)
        case ZoneLookup.Found(index) => Right(index)
        case ZoneLookup.NoInterface if digits => zone.toIntOption.toRight(ZoneRefusal.IndexOutOfRange)
        case ZoneLookup.NoInterface => Left(ZoneRefusal.NoInterface)
        case ZoneLookup.Failed(code) => Left(ZoneRefusal.Failed(code))
    }

  // The refusal as an operation's invalid-input detail, the zone shown as a log line can hold it.
  def detail(zone: String, refusal: ZoneRefusal): String = refusal match
    case ZoneRefusal.NotCText(detail) => detail
    case ZoneRefusal.TwoReadings => s"the zone \"${ResolverRule.shown(zone)}\" names an interface and an index"
    case ZoneRefusal.NoInterface => s"the zone \"${ResolverRule.shown(zone)}\" names no interface"
    case ZoneRefusal.IndexOutOfRange => "a zone index out of range"
    case ZoneRefusal.Failed(code) => s"the zone \"${ResolverRule.shown(zone)}\" could not be looked up: ${code.errnoName}"
end ZoneScope
