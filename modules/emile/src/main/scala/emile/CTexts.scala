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

import java.nio.file.Path

import boilerplate.CText
import boilerplate.SliceError
import boilerplate.codec.Malformed

// emile's one door for text into C. C reads U+0000 as the end of its text, and an unpaired
// surrogate has no UTF-8 encoding, so either would reach C as other text than the program passed;
// each is refused, the refusal naming the argument, as the operation's own pre-flight case, and no
// C call is made.
private[emile] object CTexts:

  def of[E](what: String, text: String)(refuse: String => E): Either[E, CText] =
    CText.of(text).left.map {
      case CText.EmbeddedNul(i) => refuse(s"$what holds U+0000 at index $i, which C reads as its end")
      case m: Malformed => refuse(s"$what cannot be encoded as UTF-8: ${m.getMessage}")
      case t: SliceError.TooLong => refuse(s"$what is longer than C text can be: ${t.getMessage}")
    }

  // A path a filesystem operation hands to C.
  def path(p: Path): Either[EmileError.IO, CText] = of("path", p.toString)(EmileError.IO.InvalidArgument(_))

  // As `path`, for an operation that takes two.
  def path(what: String, p: Path): Either[EmileError.IO, CText] = of(what, p.toString)(EmileError.IO.InvalidArgument(_))
