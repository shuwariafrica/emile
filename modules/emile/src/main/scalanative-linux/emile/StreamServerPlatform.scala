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

import scala.scalanative.libc.errno as libcErrno
import scala.scalanative.posix.sys.stat
import scala.scalanative.unsigned.*

import boilerplate.effect.Eff
import cats.effect.IO

// What an IPC bind observed about the address it took, carried on the server for the accessors
// below to read back. The engine holds it as `Matchable`, since each transport reports its own.
final private[emile] case class IPCBindFacts(reclaimed: Boolean) derives CanEqual

// What this platform adds to a `StreamServer`, exported into `StreamServer` so the
// accessors resolve on an `IPCServer` with no import: the socket file's permissions, and what the bind did
// about an address already in use.
private[emile] object StreamServerPlatform:

  extension (server: IPCServer)

    /** Set the socket file's permission bits with `chmod(2)`, for a server whose address is a
      * filesystem [[IPCAddress.Path]]; an abstract-namespace or autobind server has no file and is
      * refused. Prefer [[IPCOptions]]`.permissions`, which applies them before the server ever
      * accepts - this is for a mode that is only known later. It acts on the bound path, so a call
      * after the server's release reaches whatever now holds that path.
      */
    def chmod(permissions: Permissions): Eff[EmileError.IO, Unit] =
      server.address match
        case IPCAddress.Path(value) => Eff.lift(IO(chmodPath(value, permissions)))
        case _ => Eff.fail(EmileError.IO.InvalidArgument("an abstract or autobind server has no socket file"))

    /** Whether this bind reclaimed a stale socket file under [[StalePolicy.Reclaim]] - the event an
      * operator's log reports. False for a clean bind, and for an adopted descriptor.
      */
    def reclaimed: Boolean =
      // phantom-guided: an IPC bind stores exactly the IPCBindFacts for this transport.
      server.facts.asInstanceOf[IPCBindFacts].reclaimed // scalafix:ok DisableSyntax.asInstanceOf

  end extension

  // A path chmod needs no loop thread, so it runs where the caller is.
  private def chmodPath(path: String, permissions: Permissions): Either[EmileError.IO, Unit] =
    CTexts.of("socket path", path)(EmileError.IO.InvalidArgument(_)).flatMap { text =>
      if stat.chmod(text.unsafePtr, Permissions.unwrap(permissions).toUInt) == 0 then Right(())
      else Left(IOMapping.fromCode(ErrorCode(-libcErrno.errno)))
    }
end StreamServerPlatform
