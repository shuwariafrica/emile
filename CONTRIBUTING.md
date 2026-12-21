# Contributing to Émile

This document covers what you need to build Émile from source, run its tests, and submit changes.

## Prerequisites

- **JDK 25 or newer.** CI runs JDK 25; any newer JDK works locally.
- **An sbt launcher** (`sbt` on your `$PATH`). `project/build.properties` pins emile's sbt version; the launcher fetches
  it automatically. No system-wide sbt-2.x install is required.
- **Native toolchain.** `clang` (16 or newer recommended) and `lld`. Émile is Linux-only.
- **Linux 5.4 or later**, whose pidfds emile names its child processes by.
- **libuv >= 1.51, with its development package.** emile's `@extern` bindings link against the system libuv and its
  shipped C includes `<uv.h>`, so both the linkable library and the headers are needed: `apt install libuv1-dev`,
  `dnf install libuv-devel`, or `apk add libuv-dev`. RHEL 10, Ubuntu 26.04, Alpine 3.23, and Fedora all ship a
  new-enough libuv.

## Running tests

Execute the full aggregate, linked against your local libuv:

```bash
sbt --server -batch "Test/testOnly *"
```

**One command per sbt invocation.** Under sbt 2 a second quoted argument is concatenated onto the first and the whole
thing fails to parse - or worse, silently selects nothing, so a run that executed no suites reports green. Chain
invocations at the shell instead. `--server` is equally load-bearing: without it the sbt-2 launcher delegates to sbtn,
whose runner mis-detects musl and pins a stale client version.

Verify counts, never exit codes: a green run with zero executed tests in any module is a failure.

The test binaries link in Scala Native's `releaseFast` mode, as a consumer's release build does, whose collector
protocol, optimiser and inlining differ from a debug link's. `EMILE_TEST_MODE=debug` links them faster in debug mode
for an edit loop; a run that decides whether a change is green uses the default.

### Concurrency stress suite

`emile-stress` holds the concurrency-invariant suites (e.g. `AffinitySpec`), off the default aggregate and run
explicitly. They build their own forced aggressive auto-cede runtime so scheduler races surface (the default
thresholds hide them). CI runs them on every change (the `stress` job); locally:

```bash
sbt --server -batch "emile-stress/testOnly *"
```

### Reproducing a CI cell verbatim with Docker

```bash
# glibc (Oracle Linux 10):
DOCKER_IMAGE=shuwariafrica/el10-jdk:25 \
  ./project/scripts/run-sbt.sh -batch "Test/testOnly *"

# musl, fully-static (EMILE_STATIC_LINK adds -static, linking the image's libuv-static archive):
DOCKER_IMAGE=shuwariafrica/alpine-jdk:25 EMILE_STATIC_LINK=true \
  ./project/scripts/run-sbt.sh -batch "Test/testOnly *"
```

`project/scripts/run-sbt.sh` is the host-or-Docker sbt entry point, and applies `--server` itself. With `DOCKER_IMAGE`
set it runs sbt inside the named image (which ships libuv): the glibc cells use `shuwariafrica/el10-jdk:25` and the musl
cells `shuwariafrica/alpine-jdk:25`, which ships `libuv-static`. `EMILE_STATIC_LINK=true` is honoured only on musl. From
a linked git worktree the script also mounts the repository the worktree belongs to, since a worktree's `.git` is a file
pointing into the main checkout and git inside the container would otherwise find no repository at all. The container
writes into the mounted tree as your own uid. Where `docker` is podman, the script adds `--userns=keep-id`, so that uid
is yours inside the container too, and `--security-opt label=disable`, so SELinux does not refuse the mount. It also
prefixes an image name that names no registry with `docker.io/`, which podman otherwise refuses without a terminal to
ask on.

## Style and gates

- **Compiler flags.** emile builds under the org-standard strict `scalacOptions` (`sbt-shuwari`, extended in
  `build.sbt` with `-Ycheck-mods` / `-Xcheck-macros` and kept fully strict in tests) - binding on both `Compile` and
  `Test`: `-Werror`, `-Yexplicit-nulls`, `-language:strictEquality`, `-Yrequire-targetName`, `-Ycheck-reentrant`,
  `-Wvalue-discard`, `-Wnonunit-statement`, and the granular `-Wunused:*` checks.
- **scalafix.** `.scalafix.conf` enforces `DisableSyntax` (`noVars`, `noWhileLoops`, `noReturns`, `noNulls`, `noThrows`,
  `noAsInstanceOf`, ...). Justified FFI / hot-path deviations carry an in-source suppression
  (`// scalafix:off DisableSyntax` region or `// scalafix:ok` per-line) with a terse cost-justification comment.
- **scalafmt.** `.scalafmt.conf` is binding; `sbt scalafmtAll` is the formatter.
- **Headers.** Apache-2.0 file headers on every source file; `sbt headerCreateAll` keeps them in sync.

Run `sbt format` before pushing - it runs `scalafixAll`, `scalafmtAll`, `scalafmtSbt`, and `headerCreateAll` together;
an unsuppressed `DisableSyntax` lint or a compile failure fails the run. `sbt check` is the same set as an assertion
rather than a rewrite, plus the platform-contract compile below. Both aliases name `emile-stress` and `emile-contract`
explicitly, since neither is on the aggregate the project-wide tasks reach; the contract project is deliberately left
out of scalafix, which would otherwise rewrite the shared sources it borrows from `emile`.

### Where a platform's own code lives

A capability the platform does not have is absent from its API rather than present and failing, so anything whose
shape or existence is decided by the target is declared in that target's own source directory and nowhere else.
sbt-snx compiles `src/main/scala` plus `src/main/scalanative-<os>` for the target being built, `src/test/scala` plus
`src/test/scalanative-<os>` for its tests, and ships `src/main/resources/scala-native` plus
`src/main/resources-<os>/scala-native` as the C the consumer's link compiles - Linux being the only `<os>` today.
Shared code never names a platform-resident declaration directly: a `private[emile] object <Surface>Platform` in the
arm's directory carries the members, and the shared companion re-exports them (`export TCPPlatform.*`), so a call site
reads `TCP.bindPerWorker(...)` unchanged and the name simply does not exist on a target without an arm. An exported
member's Scaladoc travels to the facade, so that is where it is written.

### The platform contract

`emile-contract` compiles the shared sources - main and test - against a STUB arm and nothing else: declarations with
`???` bodies, one per platform-resident member the shared tree names. Nothing is linked, run, or published; the compile
IS the product. It fails the moment shared code acquires a dependency on something no arm is obliged to provide, which
is what keeps "a capability the platform does not have is absent from its API" true rather than aspirational. It is off
the aggregate, so `check` names it directly:

```bash
sbt --server -batch "emile-contract/Test/compile"
```

Shared prose follows the same line as shared code: it names a platform concept in words and links
only what the contract guarantees, since a link to a declaration an arm does not have dangles in
that arm's documentation.

Two rules follow. When shared code starts naming a new platform-resident member, add the minimum declaration to the
stub under `modules/emile-contract/src/main/scala/emile/` - the signature the shared code needs, with a comment stating
what an arm's implementation must do, and nothing beyond it: every arm then owes that member. When a SHARED suite fails
to compile against the stub, the fix belongs in the suite, never in the stub - common behaviour takes its platform
values from `PlatformFixtures`, which each arm's test directory supplies its own copy of, and behaviour that genuinely
differs moves to a suite beside that arm's sources.

### Proving a from-scratch build

sbt 2 keeps a content-addressed action cache that outlives `clean`, so a green `compile` after one
proves nothing about a cold build - the outputs are restored rather than rebuilt. To make the
compiler actually run over every source, point the cache elsewhere and remove the project's output
directory:

```bash
rm -rf target/out/native0.5/scala-3.9.0/emile
SBT_LOCAL_CACHE=$(mktemp -d) sbt --server -batch emile/compile
```

The same applies to a deleted source: its class files can outlive it in `target`, and the native
link walks the directory rather than the analysis - so a link error naming a suite that no longer
exists means stale output, not a stale source.

## Publishing

emile publishes per target. Every module sets `SNX.classified := true`, so a build's compiled NIR is published under its
own `<os>-<arch>` classifier and the bare coordinate carries a manifest-only placeholder. A release therefore cannot be
assembled from one runner: each target's CI cell stages its own artefacts UNSIGNED into `target/sona-staging`, uploads
that tree, and the `publish / central` job merges every tree, signs and checksums it once, and runs `sonaRelease`.
Snapshots publish from `linux-x86_64` alone.

Two consequences for a change here. Adding a target means adding its test cell, its staging step, and nothing else -
the release job collects whatever was staged. And glibc and musl of one architecture produce the SAME classifier, so
only the glibc cell of each architecture stages.

## Contribution workflow

1. Branch off `main` (PRs coming from `main` will not be accepted).
2. Make your change. Add or extend tests where the change is behavioural.
3. Run `sbt format` to fix what can be fixed and surface lint failures.
4. Run the tests locally, one command per invocation:
    - `sbt --server -batch "Test/testOnly *"`
    - concurrency or lifetime changes: also `sbt --server -batch "emile-stress/testOnly *"`
5. Push and open a PR. Ensure all CI jobs are green.

## Licence

Émile is licensed under the [Apache License, Version 2.0](LICENSE). By contributing you agree your contribution is
released under that licence.

