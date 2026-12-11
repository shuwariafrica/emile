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

import scala.language.experimental.captureChecking

import boilerplate.Read
import boilerplate.Slice
import boilerplate.effect.Eff
import com.comcast.ip4s.IpAddress
import com.comcast.ip4s.SocketAddress

/** The operations of [[UDPSocket]] that lend received datagrams or take bytes to send, reached as
  * `socket.consume(f)`, `socket.send(view, to)` and `socket.trySend(view, to)`, with the lending
  * rules of [[SocketSeams]].
  */
object UDPSocketSeams:

  extension (socket: UDPSocket)

    /** Receives until `f` returns a `Left`, lending `f` each datagram's sender and a read view of
      * its bytes for the length of the call, on the socket's loop thread - the zero-copy
      * counterpart of `receive`. An empty datagram is an empty view with its sender. `f` must not
      * block, nor wait on work its own loop must do.
      */
    def consume[E <: Throwable](f: (SocketAddress[IpAddress], Slice[Read]^) => Either[E, Unit]): Eff[EmileError.IO | E, Unit] =
      UDPSocketCore.consumeAll(UDPSocket.state(socket), (peer, view) => f(peer, view))

    /** Sends the bytes `s` views to `to` as one datagram. The effect reads them until it completes;
      * a datagram never partially completes. On a connected socket use the address-free `send`.
      */
    def send(s: Slice[Read]^, to: SocketAddress[IpAddress]): Eff[EmileError.IO, Unit]^{s} =
      UDPSocketCore.sendDatagram(UDPSocket.state(socket), s, to)

    /** Sends the bytes `s` views to the connected peer. Fails with the typed `ENOTCONN` if the
      * socket is not connected.
      */
    def send(s: Slice[Read]^): Eff[EmileError.IO, Unit]^{s} =
      UDPSocketCore.sendConnected(UDPSocket.state(socket), s)

    /** Sends the bytes `s` views to `to` now, on the socket's loop thread, with no queueing: `true`
      * when the datagram was accepted, `false` when the send buffer is full or an asynchronous
      * `send` has not yet drained, so retry.
      */
    def trySend(s: Slice[Read]^, to: SocketAddress[IpAddress]): Eff[EmileError.IO, Boolean]^{s} =
      UDPSocketCore.trySendDatagram(UDPSocket.state(socket), s, to)

    /** As `trySend(s, to)`, to the connected peer. */
    def trySend(s: Slice[Read]^): Eff[EmileError.IO, Boolean]^{s} =
      UDPSocketCore.trySendConnected(UDPSocket.state(socket), s)

    /** Sends a whole batch now in one system call, returning how many leading datagrams were taken;
      * send the rest again from that index. `0` when the whole batch met a full buffer; a failure
      * of the first datagram fails the effect. The views are owned, not lent.
      */
    def trySend(datagrams: Seq[(Slice[Read], SocketAddress[IpAddress])]): Eff[EmileError.IO, Int] =
      UDPSocketCore.trySendBatch(UDPSocket.state(socket), datagrams)

  end extension

end UDPSocketSeams
