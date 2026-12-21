# Émile

Scala Native async I/O, built on libuv, integrated with cats-effect.

> **Status:** pre-release and under active development. The API is not yet stable.

```scala
import boilerplate.effect.Eff
import com.comcast.ip4s.*
import emile.*

object EchoServer extends EmileIOApp.Simple:
  def runEff: Eff[EmileError, Unit] =
    val addr = SocketAddress(ipv4"0.0.0.0", port"8080")
    TCP.bind(addr, TCPOptions.server).use: server =>
      server.accepted
        .parEvalMapUnordered(4096): connection =>
          connection.use(socket => socket.reads.through(socket.writes).compile.drain)
        .compile.drain
```

Émile is the Scala Native event-loop integration cats-effect always wanted: one libuv `uv_loop_t` per work-stealing
worker, plugged into cats-effect's `PollingSystem` hook. Every TCP, IPC, UDP, signal, filesystem-watch, fd-poll, and
terminal operation runs on the loop thread that owns its handle - the worker the resource was acquired on - with no
`Future`/`Promise` indirection and no separate executor; DNS and file work runs on libuv's threadpool and completes on
that loop.

It is **Native-first**: the public API is shaped for the Scala Native representation; the typed-error channel is
`boilerplate.effect.Eff[+E <: Throwable, +A]`, and each supported target publishes its own compiled artefact, so a
capability the platform does not have is absent from the API rather than present and failing.

## Modules

| Module                  | Artifact                                | Purpose                                                                                                            |
|-------------------------|-----------------------------------------|--------------------------------------------------------------------------------------------------------------------|
| `emile`                 | `africa.shuwari::emile`                 | Core library: bootstrap, TCP, IPC (Unix-domain sockets), DNS, timers, signals, files, filesystem watching, fd-polling, terminals, subprocesses. |
| `emile-fs2`             | `africa.shuwari::emile-fs2`             | fs2-networking interop: `TCPSocket.asFs2` / `TCPServer.acceptFs2` adapters onto `fs2.io.net.Socket[IO]`. Optional. |
| `emile-compress`        | `africa.shuwari::emile-compress`        | Compression core: the `CompressError` typed-error root and the output-byte `Budget` bomb guard. |
| `emile-compress-zlib`   | `africa.shuwari::emile-compress-zlib`   | DEFLATE / zlib / gzip and raw-deflate streaming over vendored zlib-ng (Zlib licence). Optional. |
| `emile-compress-brotli` | `africa.shuwari::emile-compress-brotli` | Brotli streaming over vendored brotli (MIT licence). Optional. |
| `emile-compress-zstd`   | `africa.shuwari::emile-compress-zstd`   | Zstandard streaming over vendored single-threaded zstd (BSD-3-Clause). Optional. |

```scala
// build.sbt (sbt 2.x)
libraryDependencies ++= List(
  "africa.shuwari" %% "emile"               % "<version>",
  "africa.shuwari" %% "emile-fs2"           % "<version>",  // only if you need the fs2 adapter
  "africa.shuwari" %% "emile-compress-zlib" % "<version>",  // only if you need compression
)
```

Each compression codec is a separate module so a consumer takes only the licence surface, vendored C, and binary size of
the codecs it uses. See [Compression](#compression---the-emile-compress-family) for provisioning the vendored C.

## Public API

### Bootstrap

```scala
import boilerplate.effect.Eff
import emile.*

// Application entry point - libuv polling system installed automatically. The body's channel is
// `Throwable`, so an override names whatever channel it actually carries.
object MyApp extends EmileIOApp.Simple:
  def runEff: Eff[EmileError, Unit] = ???

// Or, for an app that consumes process arguments and returns an ExitCode:
object MyArgsApp extends EmileIOApp:
  def runEff(args: List[String]): Eff[EmileError, ExitCode] = ???

// Standalone, for non-IOApp code: runs the effect on a fresh libuv runtime (shut down afterwards) and
// returns the typed result at whatever channel it carries - a union of emile's errors and an
// application's own reifies arm by arm.
val result: Either[EmileError | MyError, Unit] = Emile.runEff(myEff)

// An effect that cannot fail leaves no Either to unwrap.
val ready: Config = Emile.runEff(loadConfig)

// For an embedder owning the process lifecycle, `Emile.runtime` yields the runtime as a
// `Resource[IO, IORuntime]` (shut down on release).
Emile.runtime.use(rt => program(rt))
```

### TCP

```scala
import com.comcast.ip4s.*
import emile.*

// Server: bind + listen completes synchronously inside resource acquisition; any failure
// surfaces here, never later mid-stream.
TCP.bind(SocketAddress(ipv4"0.0.0.0", port"8080"), TCPOptions.server).use: server =>
  // each accepted socket's lifetime is the handler's `use` scope - safe under every combinator.
  server.accepted.evalMap(_.use(handle)).compile.drain                  // serial
  server.accepted.parEvalMapUnordered(256)(_.use(handle)).compile.drain // unordered concurrency

// Client: connect to an address ...
TCP.connect(SocketAddress(ipv4"127.0.0.1", port"8080")).use: socket =>
  socket.write(Chunk.array("ping".getBytes("UTF-8"))) >> socket.read(4096)

// ... or resolve and connect by hostname (serial attempts in resolver order).
TCP.connect(host"example.com", port"443").use(socket => ???)
```

A connected socket offers five read methods across two axes - one-shot vs persistent, copying vs zero-copy:

| Method           | Mode       | Buffer                 | Typical use |
|---|---|---|---|
| `read(maxBytes)` | one-shot   | owned `Chunk`          | request/response framing |
| `readN`          | one-shot   | owned `Chunk`          | fixed-size header reads |
| `read(f)`        | one-shot   | lent `Slice[Read]`     | a single zero-copy read |
| `reads`          | persistent | owned `Chunk` (stream) | TLS handshakes, websockets, line protocols |
| `consume`        | persistent | lent `Slice[Read]`     | feeding a synchronous native parser or codec |

A lent view reads the socket's own buffer and is valid only while `f` (and the effect it returns) runs; copy out
with `toArray` to keep the bytes. A program that imports `scala.language.experimental.captureChecking` has the
compiler refuse a lent view kept past its lend; without the import nothing is checked.

The read modes share one per-socket buffer, so a socket has a single reader: starting a read while another is in
flight fails fast with `EmileError.IO.ConflictingOperation`. Reading and writing concurrently is fine - they are
independent directions.

Writes mirror the reads: `write(chunk: Chunk[Byte])` and `write(chunks: Seq[Chunk[Byte]])` (one ordered gathering
write), `write(view: Slice[Read])` for a zero-copy write (a lent view from `read` can be forwarded) and
`write(views: Seq[Slice[Read]])` for one gathering write over owned views, `writes: Pipe[..., Byte, Nothing]`,
`tryWrite(view: Slice[Read])` for a synchronous best-effort write, and
`sendFile(file: OpenFile, offset, length)` for a kernel-to-socket transfer (see [OpenFile](#openfile)). Half-closes
are `endOfInput` (send-only) and `endOfOutput` (`uv_shutdown`-backed receive-only); `closeReset` (TCP only) aborts the
connection with a RST rather than a graceful FIN, discarding any queued output. Concurrent writes from different fibres
are safe but their relative order is unspecified; batch them into one `write(chunks)` or use a single writer where
order matters.

A `write(slice)` borrows its region until the effect completes, so a reusable write scratch is a codec-owned
`Array[Byte]` framed as a `Slice` per fill, its completion sequenced before the next fill; a pipelined pair - one
buffer filling while another is in flight - is simply two arrays:

```scala
import boilerplate.Slice

// One codec-owned buffer, reused across writes; a pipelined pair is simply two arrays.
val scratch = new Array[Byte](4096)

def sendFramed(socket: TCPSocket, first: Array[Byte], second: Array[Byte]): Eff[EmileError.IO, Unit] =
  for
    _ <- Eff.suspend(System.arraycopy(first, 0, scratch, 0, first.length))
    _ <- socket.write(Slice.of(scratch, 0, first.length))                     // borrows scratch until it completes
    _ <- Eff.suspend(System.arraycopy(second, 0, scratch, 0, second.length)) // safe: the prior write has completed
    _ <- socket.write(Slice.of(scratch, 0, second.length))
  yield ()
```

`Slice.of` bounds-checks each frame, and the non-moving GC keeps `scratch` valid under the borrow.

Per-socket tuning is a `TCPOptions` value passed to `bind` or `connect` and applied again to every socket the listener
accepts, so a server's connections need no per-connection setup. Three presets: `TCPOptions.default` (Nagle on, no
keep-alive, IPv6 dual-stack, backlog 1024), `TCPOptions.lowLatency` (the default plus `TCP_NODELAY`), and
`TCPOptions.server` (`TCP_NODELAY`, `SO_REUSEPORT`, and a 60-second keep-alive). Either can also be changed on a live
socket and read back from it - `setNoDelay(enabled)` / `noDelay`, and `setKeepAlive(Some(TCPKeepAlive.simple(60
.seconds)))` / `keepAlive` (`None` disables it) - the readers going to `getsockopt` rather than repeating what was
last set. Keep-alive windows are applied at whole-second granularity, so an idle or interval below one second, or a
probe count below one, is rejected with `EmileError.IO.InvalidArgument` rather than truncated to zero.

`server.acceptOne` is the single connection the `accepted` stream repeats - reach for it directly where a server
handles exactly one peer, such as a test fixture or a one-shot control channel.

`socket.onLoop` runs a synchronous step on the socket's owning loop thread - where thread-unsafe C state, such as a
stateful native protocol codec, must live, since that is the one thread driving the socket's I/O. Keep it short and
non-blocking: it stalls that worker's I/O until it returns.

### IPC (Unix-domain sockets)

```scala
import emile.*

// Server on the Linux abstract namespace - no filesystem entry, nothing to clean up.
IPC.bind(IPCAddress.Abstract("my-service")).use: server =>
  server.accepted.parEvalMapUnordered(64)(_.use(handle)).compile.drain

// Client.
IPC.connect(IPCAddress.Abstract("my-service")).use: socket =>
  socket.write(Chunk.array("ping".getBytes("UTF-8"))) >> socket.read(4096)
```

`IPC` mirrors `TCP`: a bound `IPCServer` yields the same `accepted` stream, and an `IPCSocket` shares the byte-stream
surface documented under [TCP](#tcp) (`reads`, `writes`, `read`, `sendFile`, the half-closes). The address is an
`IPCAddress` rather than an IP one:

| `IPCAddress`     | Meaning                                                                                  |
|------------------|------------------------------------------------------------------------------------------|
| `Path(value)`    | a filesystem socket file - libuv removes it on close                                     |
| `Abstract(name)` | a Linux abstract-namespace name - no filesystem entry, no residue                        |
| `Autobind`       | bind only: the kernel assigns an abstract name, reported back as `Abstract` once bound   |
| `Unnamed`        | an endpoint with no name: an unbound client's own end, its peer's view of it, and both ends of `Socket.pair` |

A name longer than the platform `sun_path` limit (about 108 bytes) is rejected, not silently bound to a truncated,
different socket, and `Unnamed` names no endpoint, so binding or connecting to it is refused. `IPCAddress` is also a
configuration value: a `ValueCodec[IPCAddress]` reads `unix:<path>`, `abstract:<name>`, `autobind`, `unnamed`, or a
bare string (a path), and renders the prefixed form back. The grammar is the same on
every platform, so a `--socket` flag parses everywhere and a form the target does not have fails loudly rather than
being reinterpreted as something else.

Three operations are IPC-only:

```scala
socket.peerIdentity                    // Eff[EmileError.IO, PeerIdentity] - who the peer runs as
server.chmod(Permissions.ownerOnly)    // Eff[EmileError.IO, Unit] - set the socket file's mode bits
server.reclaimed                       // Boolean - whether this bind reclaimed a stale socket file
```

`peerIdentity` is what a server authorises a local client against: on Linux `PeerIdentity(pid, euid, egid, groups)`
read from `SO_PEERCRED` and `SO_PEERGROUPS`, with `isCurrentUser` as the comparison most policies start from. The
identifiers are the peer's EFFECTIVE ones and the whole record is a snapshot taken when the connection was established,
so a peer that has since changed identity is not reflected. `groups` carries the peer's supplementary groups, which
group-based admission needs; the number is not capped by a fixed buffer.

`chmod` applies to a `Path` server only; connecting needs write access, so read-only bits serve nobody. The private
socket is `Permissions.ownerOnly` - `Permissions(RWX.rw, RWX.none, RWX.none)`, `0600` - and the one a daemon shares
with a group is `Permissions.groupShared`, `Permissions(RWX.rw, RWX.rw, RWX.none)`. To harden a socket from the
outset, set the bits at bind: `IPC.bind(path, IPCOptions.default.copy(permissions = Some(Permissions.ownerOnly)))`
applies them between the bind and the listen, so the socket is never reachable at the umask's mode; `server.chmod`
re-sets them on an already-bound server, acting on the bound path. Permissions on an abstract or autobind address,
which has no socket file, are rejected.

A process that dies without unlinking its socket file leaves an address that binds no longer. `IPCOptions.stale`
decides what a bind does about it:

```scala
IPC.bind(IPCAddress.Path("/run/my-service.sock"), IPCOptions.default.copy(stale = StalePolicy.Reclaim))
```

`StalePolicy.Fail` is the default and is what the address deserves until proven otherwise - `EmileError.Bind
.AddressInUse`. `StalePolicy.Reclaim` unlinks and rebinds, but only where it has proved nothing is accepting there: the
path must be a socket (a regular file or a directory is never touched), and a non-blocking connect to it must be
refused. A live listener - including one whose backlog is merely full - is never reclaimed. Two races remain, both
inherent to the mechanism: two processes reclaiming the same path at once, and a foreign server caught between its own
`bind` and `listen`. Whether a bind actually reclaimed anything is reported by `server.reclaimed` - the event an
operator's log wants, and `false` for a clean bind.

`Socket.pair` yields a connected pair of local stream sockets - a full-duplex in-process channel with no name and no
filesystem entry, for handing one end to a subprocess or splitting work across fibres. Both ends are on the acquiring
worker's loop and both close on release. Their `SocketKind` is `PairKind`, whatever the platform's local pair really is:
a Unix-domain stream pair here, so both ends carry `peerIdentity`.

### Serving connections

`server.serve` runs a complete accept-and-handle loop with graceful shutdown - the piece that is genuinely hard to
assemble from raw fs2. It works for both `TCP` and `IPC` servers.

```scala
import cats.effect.{Deferred, IO}
import emile.*

// A signal the caller completes to begin a graceful stop.
Deferred[IO, Unit].flatMap: shutdown =>
  val echo = (socket: TCPSocket) => socket.reads.through(socket.writes).compile.drain
  server.serve(4096, shutdown.get)(echo)(err => IO.println(s"connection failed: $err"))
```

Up to `maxConcurrent` handlers run at once. A failure in one handler - or in the accept loop - is reported through
`onError` without stopping the server or its siblings; a handler defect arrives there too, as `EmileError.IO.Unexpected`
(`onError`'s argument is the [union channel](#bringing-your-own-error-type)). Completing `shutdown` stops accepting and
**drains** - in-flight handlers run to completion, they are not cancelled - so a handler that never finishes holds
shutdown open; bound it with `.timeout` where needed. The socket is released when its handler finishes. For a server
that stops on the first failure, compose `accepted` directly, as in the [opening example](#émile).

`Socket.proxy(a, b)` splices two connected sockets into a bidirectional pipe for reverse-proxy and sidecar work. Each
direction is copied, and a half-close on one side is propagated to the other, so a client shutdown reaches the
upstream; the pipe completes once both directions close. The two sockets may be of different kinds - a TCP front
spliced to an `IPC` backend - since it takes `AnySocket`, the kind-neutral spelling (`AnyServer` is the listener's)
that any kind-agnostic helper of your own takes too.

```scala
Socket.proxy(frontConnection, backendConnection): Eff[EmileError.IO, Unit]
```

### Per-worker listeners

`TCP.bindPerWorker` binds one listener on every worker loop, all sharing a single port through
`SO_REUSEPORT`, so the kernel distributes incoming connections across all the cores in one process - the
multi-core accept scaling a single listener cannot give. It yields a `TCPServerPool` whose surface mirrors a
single server's.

```scala
import cats.effect.{Deferred, IO}
import com.comcast.ip4s.*
import emile.*

Deferred[IO, Unit].flatMap: shutdown =>
  TCP.bindPerWorker(SocketAddress(ipv4"0.0.0.0", port"8080")).use: pool =>
    val echo = (socket: TCPSocket) => socket.reads.through(socket.writes).compile.drain
    // maxConcurrent bounds handlers GLOBALLY across every listener, not per listener.
    pool.serve(4096, shutdown.get)(echo)(err => IO.println(s"connection failed: $err"))
```

`pool.accepted` merges every listener's accept stream; `pool.serve` runs the same graceful accept loop as a
single server's [serve](#serving-connections) but bounds handlers globally across all listeners; and
`pool.addresses` / `pool.size` report the shared address per listener and the replication factor (the worker
count). Each accepted socket is pinned to the loop that accepted it, so its operations route to the right loop
with no cross-loop hop.

`SO_REUSEPORT` is structural to this surface: it is applied to every listener regardless of
`TCPOptions.reusePort`, which is not consulted here (on `TCP.bind` that flag keeps its single-bind,
cross-process meaning). Acquisition is all-or-nothing - every listener binds and listens during acquire, and
any failure releases those already bound and surfaces a typed `EmileError.Bind`. The kernel's distribution is even only asymptotically - skewed at low
connection counts - which the global `serve` limit, not any assumption of balanced per-listener load, absorbs.
Releasing the pool closes every listener; connections already queued in a listener's kernel accept queue but
not yet accepted are reset, not redistributed, so stop directing traffic to the port before release where that
matters.

### UDP

emile offers two UDP surfaces. Pick the baseline for portable datagram work; pick the channel when a
QUIC-class transport needs per-packet ECN, GSO/GRO, and PMTUD control that libuv's `uv_udp` does not
expose.

`UDP.bind(address)` (or `bind(address, options)`) yields an `EffResource[EmileError.Bind, UDPSocket]`.
`UDPOptions(reusePort, ipv6Only, batchedReceive)` has `default` and `highThroughput` presets. Receive
via the `receive` stream of `Datagram(peer, payload)` (consumer lag pauses libuv and the kernel drops -
UDP has no flow control) or the zero-copy `consume` (a lent `Slice[Read]` per datagram, with its peer, on the loop
thread; an empty datagram delivers an empty payload). Send with `send(payload, to)` (or the
address-free form on a connected socket); `trySend` is best-effort (`false` on EAGAIN, including a
pending async send); the batched `trySend(datagrams)` sends one `sendmmsg` batch, returning the count
accepted. `connect`/`disconnect`, `peerAddress`, `localAddress`, and the `join`/`leave`/`joinSource` +
`setMulticast*`/`setBroadcast`/`setTtl` family complete the surface.

`UDP.channel(address, config)` yields a `UDPChannel` - a Linux raw-fd datagram channel integrated via
poll readiness. `ChannelConfig(reusePort, pktinfo, gro, pmtud)` has `default` and `quic` presets; ECN
reception is always on. `consume` lends each datagram's payload as a `Slice[Read]` beside its `Envelope(peer, ecn,
local)` (GRO-coalesced buffers are split back into per-segment datagrams, zero-copy); `receive` is the copy-out
stream of `Inbound(payload, envelope)`. `capabilities` reports runtime-probed GSO/GRO support and the measured segment cap. Send with
`sendBatch(batch)` (count accepted; re-drive the remainder) or `sendAll`; `Outbound(payload, to, ecn,
source, gsoSegment)` marks ECN per packet, selects a source address, and segments via GSO. An oversized
send under `PmtudMode.Do` fails with `EmileError.IO.MessageTooLarge`; `setPmtud` switches the DF/PMTU
policy (`Dont | Want | Do | Probe`); `pathMtu` reads the path MTU on a connected channel (`connect`/
`disconnect`/`peerAddress` manage the peer) and is a typed error on an unconnected one.

### Memory

`Memory.total`/`free` report physical RAM (0 when unknown), `available` the free memory under any
process limit, and `constrained` the process's byte budget or `None` when unconstrained. Size buffers
and pools against these rather than an assumption. Each is an infallible read.

### Timer

`Timer.after(delay)` is a cancelable `IO.sleep` driven by cats-effect's per-worker `TimerHeap`; a worker's loop waits no
longer than its next timer is due, so sleeps fire on time. `Timer.interval(period)` is a `fs2.Stream.fixedRate`.

### Signal

```scala
import boilerplate.effect.Eff
import cats.effect.IO
import emile.SignalNumber.*

Signal.watch(SIGUSR1).evalMap(_ => IO.println("got SIGUSR1")).compile.drain
Signal.termination.head.compile.drain // SIGINT|SIGTERM, once
```

Within each runtime, one supervisor worker owns one `uv_signal_t` per signum; every subscriber, on any worker, receives
every delivery. There is no `AlreadyWatched` failure mode and no race on the install, and a fresh runtime in the same
process installs its own handlers.

Sending a signal and watching one are different capabilities in one numbering, and the types carry the difference:
`Signal.watch` takes a `CatchableSignal`, so `Signal.watch(SignalNumber.SIGKILL)` is a compile error rather than a
subscription that can never fire. `SIGKILL` and `SIGSTOP` are `SignalNumber` alone; every other constant this platform
defines is a `CatchableSignal`, and a `CatchableSignal` flows into any `SignalNumber` position. Narrow a number that
came from configuration with `CatchableSignal.of(n)`.

`SignalNumber` is a configuration value too: a `ValueCodec[SignalNumber]` reads a name with or without the `SIG` prefix
in any case (`SIGTERM`, `term`, `SigTerm`) or a decimal in range, and renders the platform's own name back - or the
decimal for a valid number it does not name. `SignalNumber.termination` is the platform's shutdown set, which
`Signal.termination` merges into one stream.

### AsyncSignal

`AsyncSignal.create` gives a cross-fibre coalescing wake-up - a cats-effect convenience, not a libuv handle. It holds
nothing native and has nothing to release, so it is a value rather than a resource. `signal.fire`, from any fibre,
surfaces on the `signal.fires` stream; a capacity-one circular buffer coalesces, so rapid fires collapse to a single
pending wake-up - an edge-triggered signal, not a counter. `fires` runs until its own consumer stops and is drained by
a single subscriber; a second concurrent consumer fails fast with `EmileError.IO.ConflictingOperation`. A thread the
Scala Native runtime did not create must not touch it - [`CInbox`](#embedding-emile-in-a-host-application) is that
crossing.

### DNS

```scala
import com.comcast.ip4s.*

DNS.resolve("example.com", port"443"):     Eff[EmileError.DNS, NonEmptyList[SocketAddress[IpAddress]]]
DNS.resolve("_gateway"):                   Eff[EmileError.DNS, NonEmptyList[IpAddress]]
DNS.resolve(host"example.com", port"443"): Eff[EmileError.DNS, NonEmptyList[SocketAddress[IpAddress]]]
DNS.reverse(ip"127.0.0.1"):                Eff[EmileError.DNS, String]
```

A host given as text, as a program reads it from configuration, is an IP literal, which resolves to itself with no
query, or a name of ASCII labels, `_` among them. Anything else is refused before resolution as
`EmileError.DNS.InvalidName`, whose detail says what to pass instead: text outside ASCII (a name's A-labels, its
`xn--` form, resolve as the name), an IPv4 part with a leading zero (C's readers take it as octal), a zone that names
no interface, text longer than a name. The `Host` overloads take the same rule for a hostname's or an IDN's text; ip4s
reads some text differently from C (`0177.0.0.1` as 177.0.0.1), so a program holding text uses the text overloads.
`reverse` gives the resolver's own answer, whatever grammar it follows.

emile deliberately does not publish a `given com.comcast.ip4s.Dns[IO]`: ip4s seals that abstraction. Code reaching for
`host.resolve[IO]` uses ip4s's own platform-resolver instance; emile's libuv resolver is reached through these calls,
which also carry the typed `EmileError.DNS` channel.

### FDPoll

```scala
FDPoll.watch(fd, EnumSet(FDEvent.Readable, FDEvent.Disconnect)).use: poll =>
  poll.await                 // Eff[EmileError.IO, EnumSet[FDEvent]] - the next readiness, once
  poll.awaits.compile.drain  // EffStream[EmileError.IO, EnumSet[FDEvent]] - readiness, re-armed per element
```

Backed by `uv_poll_t` - readiness on a file descriptor emile did not open. Admission says who owns it: `watch` BORROWS
the descriptor, so the caller keeps it open for the resource's lifetime and closes it afterwards; `adopt` TAKES it, and
emile closes it when the watcher releases, after the poll handle's own close has completed. A descriptor is refused
before libuv sees it if its kind is not pollable - a regular file or a directory is `EmileError.IO.InvalidArgument
("descriptor kind is not pollable")`, one case on every Unix, where the backends' own codes differ and collide with
unrelated misuse.

`await` is one-shot; `awaits` holds the same handle across deliveries, for a descriptor watched repeatedly without
re-acquiring. `uv_poll` is level-triggered, so `awaits` disarms between elements and re-arms on the next pull - a slow
consumer cannot busy-loop the poll, and re-arming still catches a descriptor that is already ready. Readiness is a
single shared condition, so a watcher serves one waiter: do not run `await` / `awaits` concurrently on one watcher.
Using the watcher after its resource has released is a typed `EmileError.IO.AlreadyClosed`.

### FS

```scala
import boilerplate.effect.Eff
import cats.effect.IO
import emile.*

// Reload-on-change: re-read the path on each coalesced pulse (watch a directory, see the caveat below).
FS.watch(java.nio.file.Path.of("/etc/myapp")).use: watcher =>
  watcher.changes.evalMap(_ => IO.println("config changed - reloading")).compile.drain
```

`FS.watch` uses inotify (`uv_fs_event_t`); `FS.poll(path, interval)` stat-polls instead, for paths inotify cannot serve
(network filesystems, some container mounts). Both expose the changes two ways, each drained by a single subscriber (a
second concurrent consumer fails fast with `EmileError.IO.ConflictingOperation`):

| Stream    | Element   | Use |
|-----------|-----------|-----|
| `events`  | `FSEvent` | every change, in order - the lossless detail view |
| `changes` | `Unit`    | one coalesced pulse per burst - the re-scan trigger for high churn |

Each `FSEvent` carries the `EnumSet[FSChange]` observed - `Renamed` (an entry created, deleted, moved, or renamed) and/or
`Changed` (an entry's contents or attributes) - and, when the platform supplies one, the affected entry's `filename`.
A libuv watch error ends either stream on its typed `EmileError.IO` channel.

What the backend can and cannot tell a watcher varies by platform and by how the watcher was made, so read it from the
watcher rather than assuming it: `watcher.caps` is a `WatchCaps(recursion, overflow, identity)`. An `FS.watch` watcher
on Linux reports `Recursion.None` (a subtree needs a watch per directory), `Overflow.Silent` (a burst that outruns the
kernel queue loses changes with NO signal at all), and `PathIdentity.GivenPath`. An `FS.poll` watcher reports
`Overflow.Coalesced` instead: it has no queue to overflow, comparing the path's stat at each interval, so several
changes within one interval surface as one report and an intermediate state is never seen - but a change that persists
is never lost.

Filesystem watching is therefore inherently lossy - and an inotify watch also detaches when its file is replaced by
rename - so prefer watching a **directory** over a single file, and where `caps.overflow` is `Overflow.Silent` drive
anything that must not miss a change from `changes` + a re-scan (a re-scan reads current state regardless of how many
notifications coalesced or were dropped).
`events` is lossless only while the consumer keeps up; for sustained high churn use `changes`, which keeps at most one
pulse outstanding. The platform also coalesces rapid changes and may omit the entry name, so any further debouncing is
the consumer's concern. `FS.poll` is coarser still: it reports only the watched path's own stat transitions (no entry
name), so polling a directory misses changes within its files.

Beyond watching, `FS` carries the path-scoped filesystem operations, each typed `EmileError.IO` and run on libuv's
threadpool. A path holding U+0000 or an unpaired surrogate is refused as `EmileError.IO.InvalidArgument` before it
reaches C, which would read a different path:

```scala
FS.stat(path)      // Eff[..., FileStatus]      - full stat; lstat does not follow a final symlink
FS.statfs(path)    // Eff[..., FileSystemInfo]  - capacity of the holding filesystem
FS.exists(path)    // Eff[..., Boolean]         - FS.access(path, mode) for a specific FileAccess
FS.realpath(path)  // Eff[..., Path]            - canonical absolute path
FS.list(dir)       // EffStream[..., DirEntry]    - streamed one bounded batch at a time, constant memory
```

Mutations mirror the shell tools: `chmod`, `chown` / `lchown`, `setTimes` (each timestamp a `SetTime` - `At`, `Now`,
or `Omit`), `unlink`, `rename`, `copy` (with `CopyOptions` for overwrite and reflink), `link` / `symlink` /
`readlink`, and `mkdir` / `rmdir`. The mode-bits and ownership family speaks in vocabulary types rather than raw
integers - `FS.chmod(path, Permissions.ownerWrite)`, `FS.chown(path, uid, gid)` over `Uid` and `Gid` - and the "leave
this one unchanged" idiom is an overload, `FS.chown(path, owner)` or `FS.chown(path, group)`, never a sentinel a
caller could pass by accident. Scala has no octal literal, so a mode is written as its three `RWX` positions in
`chmod`'s own order - `Permissions(RWX.rw, RWX.r, RWX.r)` is `0644`, and `RWX.r | RWX.w` unions bits where a position
is assembled rather than named. Four presets cover the everyday modes (`ownerWrite` `0644`, `ownerWriteTraverse`
`0755`, `ownerOnly` `0600`, `groupShared` `0660`), and `Permissions` reads octal text (`0644` or `644`) for a mode
that comes from configuration. The triple reaches the nine ordinary bits; setuid, setgid, and the sticky bit sit above
them, so a mode carrying one is built from its `Int` word instead.

`access` and `exists` answer `false` for a missing or forbidden path rather than raising, so the
everyday question is not exception-shaped; a create-exclusive collision, a non-empty `rmdir`, and their kin surface as
the typed `AlreadyExists`, `DirectoryNotEmpty`, `NotADirectory`, and `IsADirectory`.

`FS.tempDirectory(template)` and `FS.tempFile(template)` create from a template whose final component ends in six `X`s.
Neither is removed on any schedule - deletion is the caller's, so a write-temp-then-rename survives the effect's scope -
and `tempFile` yields a `TempFile(path, file)` whose `OpenFile` descriptor closes on release while the file itself
persists.

`FileStatus` is the full `stat` record - `size`, `mode`, ids, and the access, modification, change, and creation times
as `FileTime` (epoch seconds plus nanoseconds, ordered, no `java.time` dependency) - with `isFile` / `isDirectory` /
`isSymlink`. Its `permissions` reads the mode word back as the same `Permissions` the setters take, so
`FS.chmod(path, p) *> FS.stat(path)` yields a status whose `permissions` equals `p` with nothing to unwrap.

### OpenFile

```scala
import boilerplate.Slice
import emile.*

// Read (the file must already exist).
OpenFile.open(java.nio.file.Path.of("payload.bin")).use: file =>
  file.read(65536)  // Eff[EmileError.IO, Option[Chunk[Byte]]] - advances the position; None at EOF
  file.reads        // EffStream[EmileError.IO, Byte] - the whole file from the current position
  file.size         // Eff[EmileError.IO, Long]

// Open with a mode to create, truncate, or append.
OpenFile.open(path, OpenMode.Write).use: file =>
  file.write(Slice.of(record))                // Eff[EmileError.IO, Unit] - at the current position
  file.write(Slice.of(record), offset = 128L) // positioned, without moving the position
  file.truncate(0L) *> file.sync              // ftruncate + fsync
```

`OpenFile` wraps a `uv_file`. `open(path)` is read-only and requires the file to exist; `open(path, mode)` and
`open(path, mode, permissions)` - the last taking a `Permissions` - open per an `OpenMode` - the presets `Read`, `Write` (create then truncate), `Append`
(create then append), `CreateNew` (create, failing `AlreadyExists` if present), and `ReadWrite` - each an orthogonal set
of the six `open(2)` behaviours, so no invalid flag combination is expressible. The descriptor closes when the Resource
releases, and one open file may serve many operations.

`write(slice)` borrows its region until the effect completes, so a reusable write scratch is an owned array framed as a
`Slice` per fill, its completion sequenced before the next fill (as for a [socket write](#tcp)); a short native write is
completed internally, so a genuine error - never a partial write - surfaces. A positioned `write(slice, offset)` does not
move the file position, and under `Append` the offset is ignored and the bytes still land at end of file.
`stream.through(file.writes)` is the streaming sink - the file-logger shape, appending every chunk. `truncate`, `sync`,
`datasync`, `stat` (a full `FileStatus`), `chmod`, `chown`, and `setTimes` complete the descriptor-scoped surface.

To send a file to a socket, choose by need:

```scala
file.reads.through(socket.writes)  // whole-file body, fully backpressured (uv_write, one copy)
socket.sendFile(file, 0L, size)    // single uv_fs_sendfile syscall, zero-copy, best-effort
```

`sendFile` is a single `uv_fs_sendfile` syscall: it returns the bytes actually sent, which may be fewer than `length`
(0 when the socket send buffer is full). It writes the raw descriptor outside libuv's write queue, so it must not
overlap an in-flight `write` or an `endOfOutput` half-close on the same socket - a concurrent one fails fast with
`EmileError.IO.ConflictingOperation`. For a complete, backpressured body, prefer `file.reads.through(socket.writes)`.

### Tty

```scala
import emile.*

// Classify a descriptor before opening it; both calls are loop-free and infallible.
Tty.guess(0)  // FdKind: Tty | Pipe | File | Tcp | Udp | Unknown
Tty.isTty(1)  // Boolean - the isatty short-circuit

Tty.open(0).use: tty =>
  tty.size                 // Eff[EmileError.IO, WinSize] - WinSize(cols, rows)
  tty.resizes              // EffStream[EmileError.IO, WinSize] - current size, then one reading per SIGWINCH
  tty.raw.use: _ =>        // raw input while held; cooked mode restored on release
    tty.reads.through(render)
```

`Tty.open(fd)` wraps a `uv_tty_t` over a terminal descriptor; libuv reopens the terminal and drives a private
non-blocking duplicate, so the caller's `fd` is unaffected. A non-terminal descriptor is a typed
`EmileError.IO.InvalidArgument`. A `Tty` shares the byte-stream surface of a [socket](#tcp) - `reads`, `read(f)`,
`consume`, `write(slice)`, `writes` - so terminal input and output ride the same machinery; escape-sequence parsing
(keys, mouse, paste) is a layer above emile.

`tty.raw` puts the terminal in raw mode for the resource's scope - input unbuffered, uninterpreted, and unechoed - and
restores cooked mode on release. The restore holds across **every** exit path, so a dying program never leaves the shell
in raw mode: orderly exit and cancellation through the release; the fatal signals (`SIGSEGV`, `SIGBUS`, `SIGILL`,
`SIGFPE`, `SIGABRT`) through handlers installed only for the raw window, which restore the terminal then re-raise so the
original crash still reports; and a non-signal hard exit through a shutdown hook. `SIGINT`, `SIGTERM`, and `SIGTSTP` are
left to you (watch them through [Signal](#signal)). The crash-safe restore rests on a single raw terminal per process,
so a second concurrent `raw` - on this or any terminal - fails with `EmileError.IO.ConflictingOperation`.

`tty.size` reads the window in character cells; `WinSize(0, 0)` is a legitimate reading on a pseudo-terminal whose
controller never set dimensions, so fall back to a default where a real size is required. `tty.resizes` emits the size
now, then a fresh reading on each `SIGWINCH` - the resize feed for a full-screen UI.

### Process

```scala
import emile.*

// A config value; the entry point pipes all three streams. Process[Piped, Piped, Piped].
val config = ProcessConfig("/bin/cat", Nil)

Process.spawn(config).use: p =>
  p.stdin.write(payload) *> p.stdin.close *>   // close signals end-of-input, so `cat` echoes and exits
    p.stdout.reads.compile.toVector
```

`ProcessConfig(file, args)` describes a child; `args` are the arguments after `argv(0)`, which is always `file`. The
three phantom parameters track each standard stream's state, so a direction-typed accessor resolves only on a piped
stream: `p.stdin` (a write surface) on `Process[Piped, _, _]`, `p.stdout` / `p.stderr` (read surfaces) on a piped
output. Reading a stream configured to inherit or ignore is a **compile error**. The child streams ride the same
byte-stream engine as a [socket](#tcp) - `p.stdin` offers `write(view)`, `writes`, and `close` (end-of-input);
`p.stdout` / `p.stderr` offer `reads`, `read(f)`, `consume`. Presets transition the phantoms, and the remaining
builders fill in the rest:

| Builder | Effect |
|---|---|
| `inheritStdin` / `ignoreStdin` (and the `Stdout` / `Stderr` forms) | share the parent's descriptor / redirect to `/dev/null` |
| `env(Env.Replace(vars))` / `env(Env.Extend(overrides))` | replace the environment / merge overrides onto the parent's as it stands at the spawn |
| `cwd(path)` | run in `path` rather than the parent's directory |
| `credentials(owner, group)` | `setuid` / `setgid` the child to a `Uid` / `Gid` (needs the privilege to switch) |
| `group(ProcessGroup.Own)` | lead a process group of its own, so release and `kill` reach what the child started; the default, `Parent`, joins this process's group as a shell's foreground command does, and may use its terminal |
| `parentDeath(policy)` | what the child receives when this process dies, however it dies: by default `ParentDeath.Signal(SIGKILL)`, or `Survive` |
| `onExit(policy)` | the resource-release policy (below) |
| `extraFds(fds)` | descriptors beyond stdio (below) |

`p.status` awaits the child's `ExitStatus` - `Exited(code)`, `Signaled(signal)`, `Discarded` or `Released`;
`p.tryStatus` polls it without blocking. The child is reaped as its status is read, at its exit, and its status is
read through its pidfd, so from Linux 6.15 it is reported whatever this process does with `SIGCHLD`. `Discarded` is a child whose
status this process's own disposition (`SIGCHLD` ignored, `SA_NOCLDWAIT`) or another wait took first, on a kernel
before 6.15, which keeps no record of it. `Released` is a child the `Process` was released before its exit was
recorded (it outlived `Term`'s grace): emile reaps it when it ends, and its status reaches no one. Stream end and process exit have **no guaranteed order**, so await each independently rather
than treating one as implying the other. `p.pid` is a `Pid`. Spawn failure is synchronous and typed `EmileError.Spawn` -
`NotFound` for an unresolvable executable, `PermissionDenied` for a non-executable one, and `System(ENOEXEC)` for a
file the kernel cannot execute, which is not run through `/bin/sh`. A step of the child's creation before its program
fails as `Setup(step, code)`, naming it: a working directory that does not exist is `Setup(WorkingDirectory, ENOENT)`,
not a missing program. A file, argument, environment entry or working
directory holding U+0000 or an unpaired surrogate is refused as `InvalidArgument`. Every child is created with its
`LISTEN_*` activation variables removed from what it inherits (see [Service manager integration](#service-manager-integration)).

Bringing a child down splits by what is real on every platform. `p.kill` is unconditional, immediate termination - a
child cannot decline it - and is `SIGKILL` here; under `ProcessGroup.Own` it reaches the child's whole group.
`p.signal(signum)` sends any signal to the child and `p.signalGroup(signum)` to its group, which only a platform with
real signals can offer. Each names the child by its pidfd, so none can reach a process that has since taken its pid.
`p.signal` against a child already reaped is `EmileError.IO.AlreadyClosed`. Under `ProcessGroup.Own`, `p.kill` and
`p.signalGroup` reach the group's members after the child has ended too, and are `AlreadyClosed` once the group is
empty; before Linux 6.9 they are `System(ECHILD)`, sending nothing, where another wait in this process took the
group's anchor.

On release the config's `OnExit` policy brings the child down, then it is reaped and its handle closed:

| `OnExit` | Behaviour |
|---|---|
| `Await` | wait for the child to exit on its own - blocks until it does |
| `Kill` | `SIGKILL`, then reap |
| `Term(grace)` | `SIGTERM`, reap within `grace`; a child outliving the grace keeps running, and is reaped when it exits |
| `TermThenKill(grace)` | `SIGTERM`, reap within `grace`, else `SIGKILL` - the default; under `ProcessGroup.Own` the grace awaits the whole group |

`extraFds(fds)` wires descriptors beyond stdio, the nth entry (0-based) becoming the child's descriptor `3 + n`:

- `ExtraFd.Piped(direction)` - a `PipeDirection` of `Read`, `Write`, or `Duplex`; emile creates the pipe, and the
  parent end is `p.extraInput(fd)` (a stream the child reads) or `p.extraOutput(fd)` (one it writes), a duplex
  exposing both.
- `ExtraFd.InheritFd(fd)` - an existing descriptor duplicated into the child. **It MUST be created close-on-exec.**
  emile clears close-on-exec only on the descriptors it places, so a non-`O_CLOEXEC` pipe leaks its other end
  into the child, which then never sees end-of-file - an observed deadlock. Create the pipe with `O_CLOEXEC` and close
  the parent's own ends yourself.

`Process.spawnDetached(config)` runs the child in its own session, unreferenced from the loop so the runtime need not
stay alive for it, and returns a `Detached` (its `pid`, `kill`, and `signal`) rather than a resource. Its standard
streams must be inherited or ignored - a detached child has no owner for a pipe - and it takes neither a `group` nor a
`parentDeath`, since it is meant to outlive this process; each is rejected with `EmileError.Spawn.InvalidArgument`.
A detached child is reaped when it exits, for as long as this process lives, whether or not a runtime still runs.
`kill` and `signal` name it by its pidfd, so they answer `EmileError.IO.AlreadyClosed` once it has been reaped and
never reach a process that has since taken its pid.

Under `ProcessGroup.Own` the release, `kill` and `signalGroup` reach every process in the child's group, those left
once the child has ended among them. From Linux 6.9 the group is reached through the child's pidfd. Before 6.9 the
group holds a zombie child of this process named `emile-group` until the release, which keeps its number from naming
another group (`ps` shows `[emile-group] <defunct>`), and once the child has ended the group's members are counted
from the cgroup hierarchy or `/proc` before each signal; where this process can read neither whole, a `TermThenKill`
release lasts its whole grace even when the group ended sooner. Under QEMU user mode such a spawn is refused there.

A program that is a pid namespace's first process, or a supervisor that adopts what its workers leave, holds
`Process.reapOrphans` for its life (`Process.reapOrphans.surround(program)`): every child this process did not create
through emile is reaped once it exits, and none emile created ever is, so their statuses stay emile's. This process is a
subreaper meanwhile, and emile holds its `SIGCHLD` disposition, so the program's own `SIGCHLD` handler does not run
until the release.

`Process.disableStdioInheritance` sets close-on-exec on every descriptor the process has already inherited, so they do
not leak into later children. It is best-effort and process-global; call it once at startup, before any emile descriptor
exists, and rely on creating handed-off descriptors close-on-exec as the load-bearing discipline - never on this sweep.

### Random

```scala
import boilerplate.Slice

Random.bytes(32)            // Eff[EmileError.IO, Array[Byte]] - a fresh array of system-CSPRNG bytes
Random.fill(Slice.of(buf))  // Eff[EmileError.IO, Unit]        - fill a caller buffer in place, through a writable view
```

`Random` draws cryptographically strong bytes from the system CSPRNG (`uv_random`, backed by `getrandom`), on libuv's
threadpool. It is the runtime's general-purpose randomness; where an application also runs a dedicated cryptographic
library, draw key material, tokens, and protocol identifiers from that library's own generator, so a single audited
generator owns the security-critical randomness rather than two coexisting on one classpath.

### Net

```scala
Net.interfaces  // Eff[EmileError.IO, List[InterfaceAddress]]
```

`Net.interfaces` enumerates the host's active network interfaces - one `InterfaceAddress` per bound address, carrying the
ip4s `address` and `netmask`, whether the interface is internal, and its `link`: `LinkAddress.MAC` where the link
addresses by a six-octet EUI-48, otherwise `LinkAddress.Other(kind, octets)` with the octets the link reports (a
loopback's, a tunnel's), and `None` for a link that reports no address.

### Service manager integration

```scala
import emile.*

// Report readiness once the listener is actually accepting - not when the process started.
TCP.bind(addr, TCPOptions.server).use: server =>
  Systemd.notify(Systemd.NotifyMessage.Ready) *> serve(server)
```

`Systemd` speaks the `sd_notify` protocol directly - one datagram per call, no libsystemd. `notify` takes one or more
`NotifyMessage`s and sends them as a single notification: `Ready`, `Reloading` (which carries the `CLOCK_MONOTONIC`
timestamp the manager synchronises reload cycles on), `Stopping`, `Status.of(text)`, `Watchdog`, `WatchdogTrigger`,
`ExtendTimeout(duration)`, `MainPid(pid)`, `Errno(code)`, `BusError.of(name)`, and `Custom.of(key, value)` for a private
extension in the `X_` namespace the protocol reserves.

Whether the process is supervised at all is a startup fact, read once from `Systemd.socket`: where it is `None`,
`notify` returns without sending, so a service runs unchanged outside systemd and no call site branches on it.
`Systemd.watchdog` is the interval the manager expects a ping within, or `None` - send one every HALF of it, since the
manager measures from the previous ping. `Systemd.heartbeat(healthy)` is that loop: it pings for as long as `healthy`
answers true and completes the first time it does not, at which point the manager's interval elapses and its configured
action runs. The ping attests the application's own health, which is why it takes `healthy` rather than pinging on a
timer regardless; run it under `.background` or race it with the application body.

Every assignment that carries free text is constructed through an `of` that refuses a newline, because a newline in a
value would inject a further protocol line; the same invariant is enforced again when the datagram is assembled.

A socket-activated service is handed its listening descriptors rather than binding them. `Systemd.listenFds` CLAIMS
them, once per process - reporting each with the name its socket unit gave it and what it is (its `DescriptorKind`),
and marking each close-on-exec so a child does not inherit the listeners. It is therefore an effect, and every later call answers `Nil`. The environment
is left as it is, so the host's own reader of `LISTEN_*` still sees it; emile removes the three variables from what
every child it creates inherits, so a child does not believe itself activated.
`Systemd.activated` stays true either way, so a layer that finds `Nil` can tell "another layer claimed them already"
from "never activated at all". `TCP.adopt` / `IPC.adopt` turn a claimed descriptor into a server:

```scala
Systemd.listenFds.flatMap:
  case activated :: _ =>
    activated.kind match
      case DescriptorKind.Socket(SocketFamily.Unix, SocketType.Stream, true) => IPC.adopt(activated.fd, IPCOptions.default).use(serveLocal)
      case DescriptorKind.Socket(_, SocketType.Stream, true)                  => TCP.adopt(activated.fd, TCPOptions.server).use(serve)
      case other                                                              => Eff.fail(Misconfigured(other)) // the service's own error
  case Nil => TCP.bind(addr, TCPOptions.server).use(serve)
```

The descriptor's ownership passes to the handle and it closes with the server; the caller must not close it. Each
adopt takes only its own kind - `TCP.adopt` a listening TCP or MPTCP stream socket over IPv4 or IPv6, `IPC.adopt` a
listening Unix stream socket - and refuses any other with `EmileError.Bind.InvalidDescriptor(found)`, leaving it as it
was; an MPTCP listener whose kernel does not take an option `TCPOptions` sets on each connection is refused with
`EmileError.Bind.InvalidOption`. `DescriptorKind.read(fd)` reads any other inherited descriptor, so the same mechanism
adopts one inherited by other means - inetd-style activation needs no environment parse at all.

## Timeouts, retries, and limits

emile ships no timeout, retry, rate-limit, or connection-pool wrappers - each composes from the cats-effect and fs2
substrate the typed-error channel already rides:

- **Timeout** - `eff.timeout(5.seconds, onTimeout)` bounds a typed effect, raising the error you name; or
  `eff.absolve.timeout(5.seconds)` on the plain `IO` for a `TimeoutException`. Wrap a connect, a single read, or a whole
  `serve` handler.
- **Retry** - `Eff.retry(eff, policy)` re-runs a typed effect on failure; `EffResource.retry(resource, policy)` re-runs
  an ACQUISITION alone, leaving what the resource is used for untouched.
- **Connection limit** - `accepted.parEvalMapUnordered(n)(_.use(handler))`, or `serve(n, ...)`, caps concurrent handlers
  at `n`.
- **Ephemeral port** - bind to port `0`, then read the kernel-assigned port back from `server.address`.
- **Rate limiting and batching** - any fs2 `Stream` combinator (`metered`, `groupWithin`, ...) over `accepted` or
  `reads`.

### Reconnecting

A connect failure is `EmileError.HostConnect | EmileError.IO` (or `EmileError.Connect | EmileError.IO` for the address
overload). `hostConnect.transient` says whether a fresh attempt might succeed with no operator action - a refused or
unreachable peer, ephemeral-port exhaustion, fd pressure, a resolver's temporary failure. A connect retry is safe by
construction - a fresh attempt has no side effect beyond the attempt - so it composes with a bounded, jittered policy:

```scala
import boilerplate.effect.{EffResource, RetryPolicy}
import scala.concurrent.duration.*

val policy = RetryPolicy.fullJitter(20.millis).withMaxAttempts(10).withMaxDelay(2.seconds)

// A connect-class failure may be worth retrying; a post-connect option failure (the IO arm) is not.
def transientConnect(e: EmileError.Connect | EmileError.IO): Boolean = e match
  case hc: EmileError.HostConnect => hc.transient
  case _: EmileError.IO           => false

val reconnecting: EffResource[EmileError.Connect | EmileError.IO, TCPSocket] =
  EffResource.retry(TCP.connect(addr), policy, retryOn = transientConnect)

reconnecting.use(handle)
```

Retry the RESOURCE, not the whole `use`. `EffResource.retry` re-runs acquisition alone: a failure to connect is retried,
and a failure inside `handle` - a half-processed request, a partially written response - is not silently repeated
against a fresh connection. Wrapping `TCP.connect(addr).use(handle)` in `Eff.retry` would replay the handler too, which
is only correct where the handler is itself idempotent.

Mid-stream `EmileError.IO` failures carry no `transient` predicate: whether an in-flight request may be retried turns
on idempotency a boolean cannot express, so stream-level retry belongs at the request or pool layer, not on the error.

## Typed errors as values

emile's effect is `boilerplate.effect.Eff[+E <: Throwable, +A]`, covariant in both `E` and `A`. `E` is a compile-time
phantom: a failure rides `IO`'s own `Throwable` channel, so the success path allocates no `Either` and `.absolve` is an
identity. `Eff[E, A]` is a SUPERTYPE of `IO[A]`, so a plain `IO` flows into a typed position with no lift call, and
`EffResource[+E, +A]` is a supertype of `Resource[IO, A]` and covariant in `E`, so a resource widens to a broader error
channel by subtyping. Every fallible operation publishes its precise error type:

```scala
def bind(addr: SocketAddress[IpAddress]): EffResource[EmileError.Bind, TCPServer]
def connect(addr: SocketAddress[IpAddress]): EffResource[EmileError.Connect | EmileError.IO, TCPSocket]
def connect(host: Host, port: Port): EffResource[EmileError.HostConnect | EmileError.IO, TCPSocket]
def read(maxBytes: Int): Eff[EmileError.IO, Option[Chunk[Byte]]]
```

A `connect` result is a union: the connect itself fails with `Connect` (or `HostConnect` for the hostname overload),
while a failure to apply `TCPOptions` to the now-established socket surfaces as the `EmileError.IO` it is - a
socket-option error, not a connect one.

`EmileError` is a sealed hierarchy with sub-traits per operation family (`Bind`, `Connect`, `DNS`, `IO`, `HostConnect`,
`Runtime`); each carries named domain cases plus a `System(code: ErrorCode)` for libuv codes with no dedicated case and
an `Unexpected(cause: Throwable)` for non-`EmileError` defects. `EmileError <: Exception`, so projecting onto plain
`IO`'s `Throwable` channel via `.absolve` is lossless - the carried value remains pattern-matchable. Every case is a
type as well as a value, so a channel can name exactly the failures it carries - for example
`Eff[EmileError.IO.EndOfStream | EmileError.IO.ConnectionReset, A]`.

`ErrorCode` names every code libuv can produce - all 85 of them, without libuv's `UV_` prefix and typed rather than
left as integers - so matching a `System(code)` against a named constant is what it looks like:

```scala
socket.write(chunk).either.map:
  case Left(EmileError.IO.System(ErrorCode.ENOTSUP)) => // the kernel refused the operation outright
  case Left(other)                                   => // some other typed failure
  case Right(())                                     => ()
```

Each value is read from the libuv header your build compiles emile against, never transcribed, except that Linux's
`EFTYPE` is the kernel's number whatever that header defines. `code.errnoName`, `code.errnoMessage`, and
`ErrorCode.describe(code)` render one for a log, from emile's own table, so a constant's name is the one it is declared
under even where the libuv binary you link predates that header.

Because the failure rides `IO`'s own channel, the cats-effect and fs2 error combinators see it: fs2's own
`handleErrorWith` and `attempt` on a stream take a typed `EmileError` and a defect alike, a `Resource` finaliser
observes `ExitCase.Errored`, and a typed failure in one branch of `IO.both` cancels the other. To act on defects alone,
reify the typed channel first: `eff.either.attempt` yields `Left(defect)` and `Right(Left(typed))`.

emile's streams and pipes are `boilerplate-fs2`'s, which emile depends on: `EffStream[+E, +A]` is `Stream[Eff.Of[E], A]`
and `EffPipe[E, -I, +O]` is `Pipe[Eff.Of[E], I, O]`, both in `boilerplate.stream`. A stream widens to a wider channel by
ascription; a pipe is invariant in `E`, so `widen` claims it at a wider one. On a stream, `catchAll`, `reify` and
`mapError` (from `import boilerplate.stream.*`) observe the typed channel and let a defect through.

### Bringing your own error type

The borrowed `read`, `consume`, `onLoop`, and `serve` take a callback that fails with an error of your choosing - any
`Throwable`, so an ADT extending `Exception`. emile keeps that error and its own on the union channel
`EmileError.IO | E`, which you match arm by arm and which stays `.absolve`-able throughout:

```scala
enum AppError extends Exception:
  case Rejected
  case Malformed(at: Int)

val consumed: Eff[EmileError.IO | AppError, Unit] =
  socket.consume(slice => if slice.length > 0 then Right(()) else Left(AppError.Rejected))

consumed.either.map:
  case Left(io: EmileError.IO) => // a socket read failed
  case Left(app: AppError)     => // onChunk returned Left
  case Right(())               => // reached end of input
```

To recover just your own error and leave emile's propagating, `catchOnly` narrows the channel back to the residual -
here `EmileError.IO`, inferred from the union:

```scala
val recovered: Eff[EmileError.IO, Unit] =
  consumed.catchOnly((app: AppError) => Eff.succeed(()))   // AppError handled; a read failure stays typed
```

`catchOnly` (recover one arm of a union error), `catchSome` (recover the errors a `PartialFunction` handles, the rest
pass through), and the other typed-error combinators come from `boilerplate.effect`.

`serve` tests the raised `Throwable` against `E` through boilerplate's `ErrorTest`, derived for any concrete channel: a
class by its class, a `case object` by identity, a union arm by arm. An `enum`, a sealed root, or a union mixing classes
and objects (`Rejected.type | Malformed`) is therefore observed soundly. A channel that cannot be tested honestly - an
abstract `E` with no evidence in scope, or an intersection inferred from branches that fail with unrelated errors - is a
compile error, and declaring the precise union is the remedy. emile's own payload-free cases are each a class with its
object, so they are named without `.type`. A helper that wraps `serve` generically in `E` takes `using ErrorTest[E]`,
fixes `E` from a parameter listed before it, and adds an overload for the infallible case: an `E` left to inference
there is solved to `Throwable`, whose test takes every defect.

Since `EmileError.IO | EmileError.IO` is just `EmileError.IO`, a callback whose own errors are `EmileError.IO` leaves
you a plain `Eff[EmileError.IO, A]` to match - no union to unwrap.

## Loop tuning

```scala
final case class LoopConfig(blockProfilerSignal: Boolean, useIoUringSqpoll: Boolean)

object LoopConfig:
  val default: LoopConfig          // conservative; SIGPROF not blocked, no SQPOLL
  val profilerProfile: LoopConfig  // blocks SIGPROF so a sampling profiler can drive the process
```

`LoopConfig` is applied per worker. SQPOLL is opt-in only: it needs `CAP_SYS_NICE` on kernels < 5.13 and falls back with
`ENOSYS` otherwise. Turn it on with `LoopConfig.default.copy(useIoUringSqpoll = true)`.

Separately, DNS resolution and all file I/O run on libuv's **process-wide** worker threadpool - one pool shared by every
loop, four threads by default. There is no per-loop or runtime knob: the pool is a single process resource, sized once
from the `UV_THREADPOOL_SIZE` environment variable, read before the first such operation (maximum 1024). Raise it when
concurrent name resolution or file I/O is the bottleneck.

## Offloading CPU-bound work

CPU-heavy work run inline on a loop worker stalls that worker's I/O until it finishes. `eff.offload` shifts such an
effect onto the runtime's **offload lane** - a bounded compute pool, one thread per processor by default - so the worker
stays free to service I/O; the continuation returns to the runtime and the typed-error channel is preserved.

```scala
val digest: Eff[EmileError.IO, Array[Byte]] = expensiveHash(payload).offload
```

Reserve it for genuinely CPU-bound steps. The boundary between the ways to move work off a loop worker:

| Work                                                                        | Where |
|-----------------------------------------------------------------------------|-------|
| Genuine blocking syscalls                                                   | `IO.blocking` - cats-effect's blocking pool |
| DNS resolution and file I/O                                                 | libuv's own threadpool - automatic |
| CPU-heavy compute - asymmetric crypto, KEM/KDF, password hashing, large codecs | `eff.offload` - the lane |
| Per-record symmetric crypto                                                 | stays on the loop - too light to be worth a hand-off |

Lane parallelism is a throughput knob, `offloadParallelism` (default: available processors), set through
`EmileIOApp.offloadParallelism`, `Emile.runtime(config, offloadParallelism)`, or
`LibUVPollingSystem(config, offloadParallelism)`.

## Embedding emile in a host application

A host application that owns the process - a UI toolkit's event loop, a foreign-language runtime, a C ABI - drives
emile through two seams. `Emile.unsafeRuntime()` builds the runtime with the caller owning its shutdown, where the
`Resource` forms have no ambient runtime to run in:

```scala
val runtime = Emile.unsafeRuntime()   // create on the thread that initialised the Scala Native runtime
// ... program.unsafeRunAndForget()(using runtime) ...
runtime.shutdown()                    // from any thread the runtime created or registered
```

Create it on the thread that initialised the Scala Native runtime, and shut it down from a thread the runtime created or
registered; breaking either is a native fault rather than an exception.

Scala Native 0.5.13 lets a thread it did not create run Scala through an exported method or a function-pointer callback,
but emile's runtime and cats-effect are not shown to work from such a thread, so a host thread crosses into emile through
`CInbox`'s C post, which runs no Scala. The first Scala on the path runs on the loop thread after libuv has woken it.

```scala
CInbox.resource(capacityBytes = 64 * 1024, maxMessage = 4096).use: inbox =>
  // Hand inbox.unsafeHandle to the host; it posts through the C entry below.
  inbox.consume(view => Right(dispatch(view)))   // drains on the loop thread, one lent view per message
```

From C, including the header emile ships beside its implementation:

```c
#include "emile_inbox.h"

int emile_inbox_post(emile_inbox* inbox, const unsigned char* bytes, size_t len);
```

`emile_inbox_post` is safe from ANY thread, including one the Scala Native runtime never created. It answers
`EMILE_INBOX_ACCEPTED` (0), or one of three refusals the host acts on differently: `EMILE_INBOX_FULL` (1) is worth
retrying once the loop has drained, `EMILE_INBOX_OVERSIZE` (2) never fits, and `EMILE_INBOX_CLOSED` (3) means stop
posting. `capacityBytes` is a byte budget, not a message count, and a `maxMessage` that would not fit within half of it
is refused at construction - the ring pads on wrap, so a larger message could be refused even on an empty ring.

`consume` lends each message to its callback as a `Slice[Read]` in post order, running inline on the owning worker,
so the callback must neither block nor retain its slice past returning. A zero-length message is a message like any
other. A `Left(e)` is terminal, and the refused message STAYS in the inbox for the next `consume`; a consumer that
judges a message unprocessable reports it and answers `Right(())`, which is what skips it; a callback returning
`Unit` rather than an `Either` is the form for a dispatch that cannot refuse. `inbox.chunks(buffered)` is
the copy-out convenience for a consumer that must keep a message past the callback: it holds at most `buffered`
messages, then stops draining, and the host is refused with `EMILE_INBOX_FULL` once the ring itself fills. What it has
copied out but not yet handed on belongs to the stream, so ending or cancelling one discards that much - a consumer
that must lose nothing across a restart drains with `consume`, which leaves every undelivered message in the ring.
Either drain is single-subscriber.

The embedder must stop posting before the inbox's resource releases. Release refuses late posts and waits for the ones
already in flight, but a host that keeps posting after release holds a pointer to freed memory. A runtime that shuts
down with the inbox still open closes it and keeps its memory, so a post after that answers `EMILE_INBOX_CLOSED`.

## Observability

emile's socket and stream I/O surfaces in cats-effect's runtime metrics: each worker's libuv loop reports its operations
as a `PollerMetrics`, reachable through `runtime.metrics.workStealingThreadPool`.

```scala
val loops = runtime.metrics.workStealingThreadPool.toList.flatMap(_.workerThreads)
loops.map(_.poller.totalReadOperationsSucceededCount()).sum   // reads delivered across every loop
```

Counts are grouped by category - `accept`, `connect`, `read`, `write` - each with submitted / succeeded / errored /
canceled totals. `read` and `accept` are counted as they complete (a persistent read has no single in-flight
operation), while `write` and `connect` also carry an outstanding count. Threadpool work (DNS and file I/O) has no
`PollerMetrics` category and is not counted.

## Compression - the `emile-compress` family

Streaming compression over vendored C codecs - zlib-ng, brotli, and zstd - as fs2 pipes and stateful sessions.
Compression is CPU work between byte streams: these modules build on emile's stream and error vocabulary, and run on an
emile runtime, which places each call on its loop worker or its offload lane (see [Offloading](#offloading)). The core `emile-compress` module carries the shared
`CompressError` and `Budget`; each codec lives in its own module (above) with its own vendored C and licence.

### Two levels

**Level 1 - pipes** cover the dominant case: compress or decompress a whole byte stream. `compress` cannot fail
operationally, so it carries a `Nothing` channel; `decompress` carries `CompressError`.

```scala
import boilerplate.stream.EffStream
import emile.*
import emile.compress.*
import emile.compress.zlib.*

val gzipped: EffStream[Nothing, Byte] =
  source.through(Deflate.compress(DeflateParams(Framing.Gzip)))

val restored: EffStream[CompressError, Byte] =
  gzipped.through(Inflate.decompress(InflateParams(Framing.Gzip, Budget.bytes(64L * 1024 * 1024))))
```

Brotli and zstd expose the same shape as `Encoder.compress` / `Decoder.decompress` in their own packages.

**Level 2 - sessions** are `Resource`-managed incremental contexts over the C state objects, for bespoke framing.
Every session takes a `Slice[Read]` into `update` and returns the output as a `Chunk`; beyond that each offers what its
codec really supports, so read the session you are using rather than assuming the set. `Deflate` and zstd's `Encoder`
carry the full `flush` / `finish` / `reset`; brotli's `Encoder` has no window reset; a decoding session has no `flush`
(there is nothing to push out) and resets only where the codec allows it. The full set is what RFC 7692 WebSocket
permessage-deflate needs, which is why `Deflate` / `Inflate` carry it: raw DEFLATE, a byte-boundary flush, and a
per-message window reset.

```scala
Deflate.session(DeflateParams(Framing.raw(15))).use: session =>
  for
    body <- session.update(Slice.of(message))
    tail <- session.flush   // the block ends with the 00 00 ff ff RFC 7692 strips
    _    <- session.reset   // empty the window for the next message (no_context_takeover)
  yield body ++ tail
```

### Parameters and framing

Parameters are values with named presets, never defaults baked into a signature. DEFLATE selects its envelope with
`Framing`: `Zlib` (RFC 1950), `Gzip` (RFC 1952), or `Raw(windowBits)` (RFC 1951, headerless, `windowBits` 8..15 - the
permessage-deflate negotiation range; zlib-ng promotes a request for 8 to a 9-bit window). Brotli offers
`BrotliParams.default` (quality 5, tuned for a streaming response path) and `BrotliParams.maximum` (quality 11, the
library's slow maximum-effort default). zstd's `ZstdParams.default` is level 3.

### The decompression-bomb guard

No compressed format carries a trustworthy in-band decompressed size, so decompression is guarded by an **output-byte
budget** on the streaming loop. Every decompression parameter value therefore *requires* a `Budget`:

```scala
Budget.bytes(64L * 1024 * 1024)   // abort past 64 MiB with CompressError.BudgetExceeded
Budget.unlimited                  // an explicit opt-out, never a default
```

zstd adds a second line: `ZstdDecodeParams` carries a `windowLogMax` (default 27, a 128 MiB window ceiling), and the
decoder refuses a frame that declares a larger window with `CompressError.Malformed` before allocating for it. Brotli's
large-window acceptance is opt-in on `BrotliDecodeParams`.

### Offloading

A codec session holds mutable native state; drive one from a single fibre. emile places each call itself: a
compressing call stays on its loop worker only when the codec's measured cost for the work it may do - the input it
brings, or the whole block it completes - is within 100 microseconds, scaled by how the session's own calls have run;
a session's first call and every decompressing call run on the offload lane (see
[Offloading CPU-bound work](#offloading-cpu-bound-work)), since a decoder's cost per byte is the peer's choice. The
codec, the level and the chunking you choose decide where a compressing call runs; there is no override. The lane is
emile's, so codec pipes and sessions run on an emile runtime; on another runtime a call fails with
`EmileError.Runtime.MissingLibUVPollingSystem`.

### Provisioning a codec's vendored C

A codec module publishes a bare native-library requirement (`z-ng`, `brotli`, or `zstd`) in its descriptor; its C is
shipped as source, and your build provisions it once. With **sbt-snx**, vendor it from source at the commit of the
release the module is verified against - zlib-ng `2.3.3`, brotli `v1.2.1`, zstd `v1.5.7`, each pinned by commit, since a
tag can be moved - or rebind the name to a matching system install:

```scala
import snx.sbt.SNXImports.*

// The instruction-set level each archive is built for; no codec then selects code at run time.
def level(arch: Arch): String = arch match
  case Arch.X86_64  => "x86-64-v2"
  case Arch.Aarch64 => "armv8-a"

SNX.libraries += NativeLibrary.inherited(
  "z-ng",
  Vendored
    .git("https://github.com/zlib-ng/zlib-ng.git", "12731092979c6d07f42da27da673a9f6c7b13586") // 2.3.3
    .cmake()
    .configure { case Linux(arch, _) =>
      Seq(
        "-DZLIB_COMPAT=OFF", "-DZLIB_ENABLE_TESTS=OFF", "-DZLIBNG_ENABLE_TESTS=OFF", "-DWITH_GTEST=OFF",
        "-DWITH_RUNTIME_CPU_DETECTION=OFF", s"-DCMAKE_C_FLAGS=-march=${level(arch)}"
      )
    }
)

SNX.libraries += NativeLibrary.inherited(
  "brotli",
  Vendored
    .git("https://github.com/google/brotli.git", "db24a98aed38a16de78cc05ca15cdd8dc2a0d92d") // v1.2.1
    .cmake("brotlienc", "brotlidec", "brotlicommon")
    .configure { case Linux(arch, _) =>
      Seq("-DBROTLI_DISABLE_TESTS=ON", "-DBROTLI_BUILD_TOOLS=OFF", s"-DCMAKE_C_FLAGS=-march=${level(arch)}")
    }
)

SNX.libraries += NativeLibrary.inherited(
  "zstd",
  Vendored
    .git("https://github.com/facebook/zstd.git", "f8745da6ff1ad1e7bab384bd1f9d742439278e99") // v1.5.7
    .cmake("libzstd_static")
    .directory("build/cmake")
    .configure { case Linux(arch, _) =>
      Seq(
        "-DZSTD_BUILD_SHARED=OFF", "-DZSTD_BUILD_PROGRAMS=OFF", "-DZSTD_BUILD_TESTS=OFF", "-DZSTD_MULTITHREAD_SUPPORT=OFF",
        s"-DCMAKE_C_FLAGS=-march=${level(arch)} -DDYNAMIC_BMI2=0", s"-DCMAKE_ASM_FLAGS=-march=${level(arch)} -DDYNAMIC_BMI2=0"
      )
    }
)
```

Each line is needed only for a codec module your build depends on: `inherited` refuses a name no dependency requires.
emile-compress is verified at these levels, the documented minimum of each architecture, and its offload placement is
measured there; a build for a machine known to be newer states its level in the same flags (`-march=x86-64-v3`).

Vendoring the C means the codec's own licence (Zlib, MIT, or BSD-3-Clause) applies to your binary alongside emile's
Apache-2.0. With the **official sbt-scala-native plugin**, build the archive yourself and add it to `nativeConfig`.

## fs2 interop - the `emile-fs2` module

Core `emile` depends on `fs2-core`. The optional `emile-fs2` module additionally pulls in `fs2-io` and adds two
adapters:

```scala
import emile.*
import emile.Fs2Interop.*

socket.asFs2: fs2.io.net.Socket[IO]                                  // a TCPSocket as fs2's Socket
server.acceptFs2: fs2.Stream[IO, fs2.io.net.Socket[IO]]              // accept stream onto IO
```

The adapters cover per-connection interop with the fs2 ecosystem (byte-level codecs, framing, and similar per-socket
tooling). They project emile's typed-error channel onto `IO`'s `Throwable` channel via `Eff.absolve` - lossless, since
`EmileError <: Exception`.

emile-fs2 deliberately does not implement `fs2.io.net.Network[IO]`. `Network[F]` is sealed in fs2; the principled path
to a libuv-backed `Network[IO]` is an upstream contribution exposing fs2's provider SPI, which is fs2's call to make.
Code that takes `Network[F]` as a constraint cannot be backed by emile through any short-of-upstream-changes path;
`asFs2` / `acceptFs2` cover everything that consumes a `Socket[IO]` or a `Stream[IO, Socket[IO]]`.

## Linking emile in your project

emile publishes per-target: what a build actually links differs by OS and architecture, so each target's compiled NIR
is a separate artefact under an `<os>-<arch>` classifier, and the bare coordinate carries a manifest-only placeholder.
With **sbt-snx**, name the classifier and the right artefact resolves for the target being built:

```scala
// build.sbt
SNX.dependencies += "africa.shuwari" %% "emile" % "<version>" % NativeClassifier
```

emile's `@extern` libuv bindings carry no `@link`, so the `-luv` linker option is supplied by the build. sbt-snx reads
it from emile's published descriptor and folds it into your link with no configuration. With the **official
sbt-scala-native plugin**, resolve the classified artefact and supply the option yourself:

```scala
// build.sbt
libraryDependencies += "africa.shuwari" %% "emile" % "<version>" classifier "linux-x86_64"

import scala.scalanative.build.NativeConfig
nativeConfig := nativeConfig.value.withLinkingOptions(
  nativeConfig.value.linkingOptions :+ "-luv"
)
```

For a fully-static binary, add `-static` alongside `-luv` and ensure your build environment provides a static libuv
archive (Alpine's `libuv-static` package provides one).

For building emile itself from source, see [CONTRIBUTING.md](CONTRIBUTING.md).

### libuv version

emile needs **libuv >= 1.51**, and its DEVELOPMENT package at build time even for a dynamic link: emile ships C, which
the Scala Native toolchain compiles at YOUR link, and that C includes `<uv.h>`. A build against an older `<uv.h>`
stops with the reason; a program run against an older shared libuv than it was built for refuses to start its
runtime, naming the version it found. Install `libuv1-dev` (Debian, Ubuntu), `libuv-devel` (Fedora, RHEL), or
`libuv-dev` (Alpine). Where the headers sit outside the compiler's default search path, add the directory to
`SNX.includeDirs`.

RHEL 10, Ubuntu 26.04, and Alpine 3.23 ship a new-enough libuv, as do Fedora and Alpine edge.

## Caveats

### musl on aarch64 is tested in CI only

CI runs emile's tests on musl aarch64, dynamically and fully statically (`-static`) linked, as it does on musl x86_64.
The local gates a release passes run on x86_64 only.

### `connect(host, port)` is serial

`TCP.connect(host, port)` resolves the host and tries the addresses in resolver order, taking the first that connects -
not Happy Eyeballs / parallel racing. For a different strategy, resolve with `DNS.resolve` and compose the per-address
`TCP.connect(address)` primitive yourself.

## Platform Dependencies

| Component    | Required version                     |
|--------------|--------------------------------------|
| Scala        | **3.9.x**                            |
| Scala Native | **0.5.13+**                          |
| libuv        | **>= 1.51**, headers at build time   |
| Platform     | Linux 5.4 or later (glibc or musl)   |

### What is Linux-resident today

emile is one library with one coordinate, but a capability the platform does not have is absent from its API rather
than present and failing: it does not exist to be named, so a build that reaches for it does not compile. Linux is the
only published target today, so the whole surface is available; a later platform is added by declaring its own arm,
never by narrowing what is here.

The members that live on this platform rather than in the shared core are: the batched raw-fd `UDP.channel` and its
`ChannelConfig`; `TCP.bindPerWorker` and `ServerPool`; `TCP.adopt` and `IPC.adopt`; `LoopConfig`'s option set;
`IPCAddress`'s cases - `Path`, `Abstract`, `Autobind`, and `Unnamed` - `IPCOptions`, and `StalePolicy`;
`IPCServer.chmod` and `IPCServer.reclaimed`; `PeerIdentity`, `Uid`, `Gid`, `Permissions`, and `RWX`; the POSIX
mode-bits and ownership family on `FS` and `OpenFile`, and `FileStatus.permissions` that reads it back;
`FileAccess`, `CopyOptions`, and `ReflinkMode`; the signal constants,
`ExitStatus`, `OnExit`, `ProcessGroup`, `ParentDeath`, `Process.signal`, `Process.signalGroup`, `Process.reapOrphans`,
`Detached.signal`, and `ProcessConfig`'s `credentials`, `group` and `parentDeath`; `DescriptorKind`, `SocketFamily`,
`IPProtocol` and `SocketType`; `PairKind`, which fixes
what kind `Socket.pair`'s ends really are; `FDPoll.watch` and `FDPoll.adopt`; and `Systemd`.

## Licence

Licensed under the Apache License, Version 2.0. See [LICENSE](LICENSE) for the full text.
