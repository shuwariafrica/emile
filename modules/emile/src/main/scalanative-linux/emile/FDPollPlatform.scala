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

import scala.scalanative.posix.sys.stat
import scala.scalanative.posix.unistd
import scala.scalanative.unsafe.stackalloc

import boilerplate.EnumSet
import boilerplate.effect.EffResource
import cats.effect.IO

// Descriptor admission for `FDPoll` on this platform, exported into it: which descriptors may be
// watched, and who owns the one that is.
private[emile] object FDPollPlatform:

  /** A scoped `uv_poll_t` watching `fd` for `events`, BORROWING the descriptor: the caller keeps it
    * open for the resource's lifetime and closes it afterwards. The handle is created on - and
    * closed back on - the loop of the worker the resource is acquired on.
    */
  def watch(fd: Int, events: EnumSet[FDEvent]): EffResource[EmileError.IO, FDPoll] =
    EffResource.make[EmileError.IO, FDPoll](FDPoll.open(fd, events, owned = false))(FDPoll.release)

  /** As [[watch]], but ADOPTING the descriptor: emile closes it when the resource releases, after
    * the poll handle's own close has completed. The caller must not close it itself.
    */
  def adopt(fd: Int, events: EnumSet[FDEvent]): EffResource[EmileError.IO, FDPoll] =
    EffResource.make[EmileError.IO, FDPoll](FDPoll.open(fd, events, owned = true))(FDPoll.release)

  // Closes an adopted descriptor; a borrowed watcher carries None and this is a no-op.
  private[emile] def closeOwned(fd: Option[Int]): IO[Unit] =
    fd match
      case Some(descriptor) => IO(unistd.close(descriptor): Unit)
      case None => IO.unit

  // fstat FFI: the stat buffer, read for the descriptor's kind alone.
  // epoll answers EPERM for a regular file or a directory and kqueue answers EINVAL for the same
  // cause - and EINVAL is also what unrelated misuse returns - so the kind is settled here instead,
  // and every Unix reports one typed case. Synchronous, because FDPoll.open runs it and uv_poll_init
  // in the same owner-thread step: between two steps the descriptor could be closed and its number
  // reused, leaving the watcher on a different file.
  private[emile] def admit(fd: Int): Either[EmileError.IO, Unit] =
    val info = stackalloc[stat.stat]()
    if stat.fstat(fd, info) != 0 then Left(EmileError.IO.InvalidArgument("descriptor is not open"))
    else if stat.S_ISREG(info._13) != 0 || stat.S_ISDIR(info._13) != 0 then
      Left(EmileError.IO.InvalidArgument("descriptor kind is not pollable"))
    else Right(())

end FDPollPlatform
