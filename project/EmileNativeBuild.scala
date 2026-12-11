import sbt.*

import snx.sbt.SNXImports.Mode
import snx.sbt.SNXPlugin

object EmileNativeBuild extends AutoPlugin:

  override def trigger: PluginTrigger = noTrigger
  override def requires: Plugins = SNXPlugin

  object autoImport:
    val staticTestLink: SettingKey[Boolean] =
      settingKey[Boolean]("Whether to produce a fully-static test binary where the toolchain supports it.")
    val testLinkMode: SettingKey[Mode] =
      settingKey[Mode]("The Scala Native mode the test binaries link in.")

  override def projectSettings: Seq[Setting[?]] =
    import autoImport.*
    Seq(
      staticTestLink := sys.env.get("EMILE_STATIC_LINK").contains("true"),
      // The tests run as a consumer's release build links: its collector protocol, optimiser and inlining
      // differ from a debug link's. EMILE_TEST_MODE=debug links faster, for a local edit loop only.
      testLinkMode := (if sys.env.get("EMILE_TEST_MODE").contains("debug") then Mode.debug else Mode.releaseFast)
    )
end EmileNativeBuild
