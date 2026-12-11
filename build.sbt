scalaVersion := "3.9.0"
organization := "africa.shuwari"
description := "Scala Native async I/O library backed by libuv."
startYear := Some(2025)
homepage := Some(uri("https://github.com/shuwariafrica/emile"))
licenses := List("Apache-2.0" -> uri("https://www.apache.org/licenses/LICENSE-2.0.txt"))
semanticdbEnabled := true
scalafmtDetailedError := true
scalafmtPrintDiff := true
scmInfo := Some(
  ScmInfo(
    uri("https://github.com/shuwariafrica/emile"),
    "scm:git:https://github.com/shuwariafrica/emile.git",
    Some("scm:git:git@github.com:shuwariafrica/emile.git")
  )
)

Shuwari.organisationSettings

// A forked native test binary faults on exit under heavy parallelism (ISSUES E4); four at a time is
// the bound that has held across full runs.
Global / concurrentRestrictions += Tags.limit(Tags.Test, 4)

val emile =
  project
    .in(file("modules/emile"))
    .enablePlugins(SNXPlugin, EmileNativeBuild)
    .settings(description := "Scala Native async I/O library backed by libuv, integrated with cats-effect.")
    .settings(commonSettings)
    .settings(publishSettings)
    .settings(SNX.classified := true)
    .settings(libraryDependencies += Dependencies.`cats-effect`)
    .settings(libraryDependencies += Dependencies.`cats-core`)
    .settings(libraryDependencies += Dependencies.`fs2-core`)
    .settings(libraryDependencies += Dependencies.`ip4s-core`)
    .settings(libraryDependencies += Dependencies.`boilerplate`)
    .settings(libraryDependencies += Dependencies.`boilerplate-effect`)
    .settings(libraryDependencies += Dependencies.`boilerplate-fs2`)
    .settings(libraryDependencies += Dependencies.`munit` % Test)
    .settings(libraryDependencies += Dependencies.`munit-cats-effect` % Test)
    .settings(libraryDependencies += Dependencies.`boilerplate-testkit` % Test)
    .settings(nativeSettings)
    // One threadpool worker, so a case holding it with a blocked open places a request queued behind it.
    .settings(Test / test / envVars := Map("UV_THREADPOOL_SIZE" -> "1"))

val `emile-fs2` =
  project
    .in(file("modules/emile-fs2"))
    .enablePlugins(SNXPlugin, EmileNativeBuild)
    .dependsOn(emile)
    .settings(description := "fs2-networking interop for emile: TCPSocket/TCPServer adapters to fs2.io.net.Socket.")
    .settings(commonSettings)
    .settings(publishSettings)
    .settings(SNX.classified := true)
    .settings(libraryDependencies += Dependencies.`fs2-io`)
    .settings(libraryDependencies += Dependencies.`munit` % Test)
    .settings(libraryDependencies += Dependencies.`munit-cats-effect` % Test)
    .settings(nativeSettings)

// Concurrency stress + invariant suites, off the `emile-root` aggregate: run explicitly
// (`emile-stress/testOnly *`), not in the unit-test job; they force their own aggressive auto-cede runtime.
val `emile-stress` =
  project
    .in(file("modules/emile-stress"))
    .enablePlugins(SNXPlugin, EmileNativeBuild)
    .dependsOn(emile)
    .settings(description := "emile concurrency stress and invariant suites (off-aggregate; aggressive runtime).")
    .settings(commonSettings)
    .settings(publish / skip := true)
    .settings(libraryDependencies += Dependencies.`munit` % Test)
    .settings(libraryDependencies += Dependencies.`munit-cats-effect` % Test)
    .settings(nativeSettings)

val `emile-compress` =
  project
    .in(file("modules/emile-compress"))
    .enablePlugins(SNXPlugin, EmileNativeBuild)
    .dependsOn(emile)
    .settings(description := "Streaming-compression core for emile: the CompressError DNA, the Budget bomb guard, and shared value types.")
    .settings(commonSettings)
    .settings(publishSettings)
    .settings(SNX.classified := true)
    .settings(libraryDependencies += Dependencies.`munit` % Test)
    .settings(libraryDependencies += Dependencies.`munit-cats-effect` % Test)
    .settings(compressNativeSettings)

val `emile-compress-zlib` =
  project
    .in(file("modules/emile-compress-zlib"))
    .enablePlugins(SNXPlugin, EmileNativeBuild)
    .dependsOn(`emile-compress`)
    .settings(description := "DEFLATE/zlib/gzip and raw-deflate streaming for emile, over vendored zlib-ng (Zlib licence).")
    .settings(commonSettings)
    .settings(publishSettings)
    .settings(SNX.classified := true)
    .settings(libraryDependencies += Dependencies.`munit` % Test)
    .settings(libraryDependencies += Dependencies.`munit-cats-effect` % Test)
    .settings(compressNativeSettings)
    // Export the bare `z-ng` requirement in the NIR descriptor; provision the vendored build for our tests.
    .settings(SNX.libraries += NativeLibrary("z-ng"))
    .settings(SNX.libraries += EmileCompressNative.zlibNg % Test)

val `emile-compress-brotli` =
  project
    .in(file("modules/emile-compress-brotli"))
    .enablePlugins(SNXPlugin, EmileNativeBuild)
    .dependsOn(`emile-compress`)
    .settings(description := "Brotli streaming compression for emile, over vendored brotli (MIT licence).")
    .settings(commonSettings)
    .settings(publishSettings)
    .settings(SNX.classified := true)
    .settings(libraryDependencies += Dependencies.`munit` % Test)
    .settings(libraryDependencies += Dependencies.`munit-cats-effect` % Test)
    .settings(compressNativeSettings)
    .settings(SNX.libraries += NativeLibrary("brotli"))
    .settings(SNX.libraries += EmileCompressNative.brotli % Test)

val `emile-compress-zstd` =
  project
    .in(file("modules/emile-compress-zstd"))
    .enablePlugins(SNXPlugin, EmileNativeBuild)
    .dependsOn(`emile-compress`)
    .settings(description := "Zstandard streaming compression for emile, over vendored single-threaded zstd (BSD-3-Clause).")
    .settings(commonSettings)
    .settings(publishSettings)
    .settings(SNX.classified := true)
    .settings(libraryDependencies += Dependencies.`munit` % Test)
    .settings(libraryDependencies += Dependencies.`munit-cats-effect` % Test)
    .settings(compressNativeSettings)
    .settings(SNX.libraries += NativeLibrary("zstd"))
    .settings(SNX.libraries += EmileCompressNative.zstd % Test)

val `emile-compress-tests` =
  project
    .in(file("modules/emile-compress-tests"))
    .enablePlugins(SNXPlugin, EmileNativeBuild)
    .dependsOn(`emile-compress-zlib`, `emile-compress-brotli`, `emile-compress-zstd`)
    .settings(description := "Cross-codec co-link and integration suite for the emile-compress family (off-aggregate publish).")
    .settings(commonSettings)
    .settings(publish / skip := true)
    .settings(libraryDependencies += Dependencies.`munit` % Test)
    .settings(libraryDependencies += Dependencies.`munit-cats-effect` % Test)
    .settings(compressNativeSettings)
    .settings(SNX.libraries += EmileCompressNative.zlibNg % Test)
    .settings(SNX.libraries += EmileCompressNative.brotli % Test)
    .settings(SNX.libraries += EmileCompressNative.zstd % Test)

// Compiles the SHARED sources - main and test - against a STUB arm and nothing else, so a shared
// source that names a platform-resident declaration no arm is obliged to provide fails here rather
// than on the platform that lacks it. Off the aggregate, never linked, run, or published: its whole
// product is the compile.
val `emile-contract` =
  project
    .in(file("modules/emile-contract"))
    .enablePlugins(SNXPlugin, EmileNativeBuild)
    .settings(description := "The platform contract emile's shared sources compile against, as a stub arm (off-aggregate; compile only).")
    .settings(commonSettings)
    .settings(publish / skip := true)
    .settings(libraryDependencies += Dependencies.`cats-effect`)
    .settings(libraryDependencies += Dependencies.`cats-core`)
    .settings(libraryDependencies += Dependencies.`fs2-core`)
    .settings(libraryDependencies += Dependencies.`ip4s-core`)
    .settings(libraryDependencies += Dependencies.`boilerplate`)
    .settings(libraryDependencies += Dependencies.`boilerplate-effect`)
    .settings(libraryDependencies += Dependencies.`boilerplate-fs2`)
    .settings(libraryDependencies += Dependencies.`munit` % Test)
    .settings(libraryDependencies += Dependencies.`munit-cats-effect` % Test)
    .settings(libraryDependencies += Dependencies.`boilerplate-testkit` % Test)
    .settings(nativeSettings)
    // Replaces sbt-snx's per-platform injection rather than adding to it: the point is that no arm's
    // sources are present. Resources go too - the shipped C is an arm's, and nothing here links.
    .settings(
      Compile / unmanagedSourceDirectories := Seq(
        (emile / Compile / sourceDirectory).value / "scala",
        (Compile / sourceDirectory).value / "scala"
      ),
      Test / unmanagedSourceDirectories := Seq(
        (emile / Test / sourceDirectory).value / "scala",
        (Test / sourceDirectory).value / "scala"
      ),
      Compile / unmanagedResourceDirectories := Nil,
      Test / unmanagedResourceDirectories := Nil
    )

// The capture-checking refusals of emile's lending seams, each consumer snippet compiled as its own
// unit by the Scala 3 compiler against emile's own classes, and the source rule that keeps an exported
// seam's captures. Tests only, on the JVM, never published.
val `emile-seams` =
  project
    .in(file("modules/emile-seams"))
    .settings(description := "Compile-time checks of emile's lending seams under capture checking (tests only).")
    .settings(commonSettings)
    .settings(publish / skip := true)
    .settings(libraryDependencies += "org.scala-lang" %% "scala3-compiler" % scalaVersion.value % Test)
    .settings(libraryDependencies += Dependencies.`munit` % Test)
    .settings(Test / resourceGenerators += Def.task {
      val converter = fileConverter.value
      val classpath = ((emile / Compile / fullClasspath).value ++ (`emile-compress-zlib` / Compile / fullClasspath).value)
        .map(entry => converter.toPath(entry.data).toAbsolutePath.toString)
        .distinct
      val out = (Test / resourceManaged).value / "emile-seams.classpath"
      IO.write(out, classpath.mkString(java.io.File.pathSeparator))
      val root = (Test / resourceManaged).value / "emile-seams.root"
      IO.write(root, (LocalRootProject / baseDirectory).value.getAbsolutePath)
      Seq(out, root)
    }.taskValue)

val `emile-root` =
  project
    .in(file("."))
    .settings(publish / skip := true)
    .aggregate(
      emile,
      `emile-fs2`,
      `emile-compress`,
      `emile-compress-zlib`,
      `emile-compress-brotli`,
      `emile-compress-zstd`,
      `emile-compress-tests`,
      `emile-seams`
    )

def commonSettings: Seq[Setting[?]] = Seq(
  // sbt-shuwari's ScalacOptions already carry almost all of emile's mandated set; add the two it omits, and
  // restore -Yexplicit-nulls / -language:strictEquality in tests (the org default excludes them from Test).
  Compile / compile / scalacOptions ++= Seq("-Ycheck-mods", "-Xcheck-macros"),
  Test / compile / scalacOptions ++= Seq("-Ycheck-mods", "-Xcheck-macros", "-Yexplicit-nulls", "-language:strictEquality"),
  Compile / doc / scalacOptions := Nil,
  Test / doc / scalacOptions := Nil,
  testFrameworks += new TestFramework("munit.Framework"),
  headerLicense := {
    val start = startYear.value.getOrElse(2025)
    val current = java.time.Year.now.getValue
    val years = if start == current then s"$current" else s"$start, $current"
    Some(HeaderLicense.ALv2(years, "Ali Rashid"))
  },
  headerEmptyLine := false
)

def nativeSettings: Seq[Setting[?]] = Seq(
  // links the test binary against system libuv (>= 1.51), and travels in the published NIR descriptor
  // so a downstream consumer links it too with no restatement.
  SNX.libraries := { case Linux(_, _) => Seq(NativeLibrary("uv")) },
  // emile drives a multithreaded cats-effect runtime: force multithreading on the test link and require it of consumers.
  SNX.flags := { case Linux(_, _) => Flags.multithreaded },
  // -no-pie defensively for us until the non-PIC relocation source issue is resolved.
  SNX.modifiers += Modifier.platform { case Linux(_, _) => _.linkOptions("-no-pie") },
  // A fully-static musl test binary when EMILE_STATIC_LINK is set - links the toolchain's static libuv archive.
  Test / SNX.modifiers += Modifier.platform { case Linux(_, Musl) if staticTestLink.value => _.linkOptions("-static") },
  Test / SNX.mode := testLinkMode.value
)

// Native link settings shared by the compression modules. libuv and multithreading requirements
// travel from emile through the NIR descriptor, so only the local link tweaks are restated here;
// each codec module adds its own vendored `SNX.libraries` provisioning.
def compressNativeSettings: Seq[Setting[?]] = Seq(
  SNX.flags := { case Linux(_, _) => Flags.multithreaded },
  SNX.modifiers += Modifier.platform { case Linux(_, _) => _.linkOptions("-no-pie") },
  Test / SNX.modifiers += Modifier.platform { case Linux(_, Musl) if staticTestLink.value => _.linkOptions("-static") },
  Test / SNX.mode := testLinkMode.value
)

def publishSettings: Seq[Setting[?]] = Seq(
  publishMavenStyle := true,
  pomIncludeRepository := (_ => false),
  publishTo := {
    if isSnapshot.value then Some("central-snapshots".at("https://central.sonatype.com/repository/maven-snapshots/"))
    else localStaging.value
  }
)

// Two projects are off the aggregate, so their own tasks are named: the aggregate-wide ones never
// reach them. `emile-stress` owns its sources, so it gets scalafix too; the contract project does
// not, since scalafix there would rewrite the shared sources it borrows from emile - which emile's
// own run already covers.
addCommandAlias(
  "format",
  "scalafixAll; scalafmtAll; scalafmtSbt; headerCreateAll; emile-stress/scalafixAll; emile-stress/scalafmtAll; " +
    "emile-stress/headerCreateAll; emile-contract/scalafmtAll; emile-contract/headerCreateAll"
)
addCommandAlias(
  "check",
  "scalafixAll --check; scalafmtCheckAll; scalafmtSbtCheck; headerCheckAll; emile-stress/scalafixAll --check; " +
    "emile-stress/scalafmtCheckAll; emile-stress/headerCheckAll; emile-contract/scalafmtCheckAll; " +
    "emile-contract/headerCheckAll; emile-contract/Test/compile"
)
