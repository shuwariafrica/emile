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

import boilerplate.ValueCodec

// The signals the shared surface names outright, and the text codec it exports. An arm carries its
// whole signal vocabulary here; these are the members the shared sources reach for by name.
private[emile] object Signals:

  // The console-resize signal a terminal surface waits on.
  val SIGWINCH: CatchableSignal = ???

  // The signals an application's ordinary termination path watches.
  val termination: List[CatchableSignal] = ???

  // Name or number, in whichever spellings this platform knows.
  given signalNumber: ValueCodec.Aux[SignalNumber, ValueCodec.Invalid] = ???

// The range of the platform's signal numbering, as compile-time constants: the numbers no handler is
// ever given, and the highest number.
private[emile] object SignalRange:
  inline val Kill = 0
  inline val Stop = 0
  inline val Max = 0
