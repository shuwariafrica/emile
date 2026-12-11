import sbt.*

import snx.sbt.SNXImports.*

/** The codec libraries the emile-compress modules bind, each built from source with CMake at the
  * release tag it is verified against and folded into the binding tests' link. A module's NIR
  * descriptor names only the library; a consumer's build provisions it under that name with
  * `NativeLibrary.inherited`, as the README's "Provisioning a codec's vendored C" shows.
  */
object EmileCompressNative:

  /** zlib-ng, the native (non-compat) DEFLATE codec. `ZLIB_COMPAT=OFF` keeps the `zng_`-prefixed
    * API, whose symbols do not collide with the system libz that scala-native's `java.util.zip`
    * links; tests are disabled so the build needs no gtest. Runtime CPU detection stays on (the
    * default), so one archive dispatches SIMD by CPUID. Named `z-ng` after the `libz-ng.a` it
    * emits.
    */
  val zlibNg: NativeLibrary =
    NativeLibrary(
      "z-ng",
      Vendored
        .git("https://github.com/zlib-ng/zlib-ng.git", "2.3.3")
        .cmake()
        .configure { case _ => Seq("-DZLIB_COMPAT=OFF", "-DZLIB_ENABLE_TESTS=OFF", "-DZLIBNG_ENABLE_TESTS=OFF", "-DWITH_GTEST=OFF") }
    )

  /** The brotli release emile-compress is verified against. */
  val brotliTag: String = "v1.2.1"

  private val brotliRepository: String = "https://github.com/google/brotli.git"

  /** brotli's encoder, decoder and the common library both use, linked together under the name
    * `brotli`. The tools are switched off because CMake's install runs every rule brotli has, and
    * the tools' rules fail when only the three libraries are built.
    */
  val brotli: NativeLibrary =
    NativeLibrary(
      "brotli",
      Vendored
        .git(brotliRepository, brotliTag)
        .cmake("brotlienc", "brotlidec", "brotlicommon")
        .configure { case _ => Seq("-DBROTLI_DISABLE_TESTS=ON", "-DBROTLI_BUILD_TOOLS=OFF") }
    )

  /** The zstd release emile-compress is verified against. */
  val zstdTag: String = "v1.5.7"

  private val zstdRepository: String = "https://github.com/facebook/zstd.git"

  /** zstd's static library, from the CMake project zstd keeps under `build/cmake`. Multithread
    * support, on by default there, is turned off: the archive then needs no pthread and compresses
    * on the calling thread, so callers compose their own parallelism. Named `zstd` after the
    * `libzstd.a` it emits.
    */
  val zstd: NativeLibrary =
    NativeLibrary(
      "zstd",
      Vendored
        .git(zstdRepository, zstdTag)
        .cmake("libzstd_static")
        .directory("build/cmake")
        .configure { case _ =>
          Seq("-DZSTD_BUILD_SHARED=OFF", "-DZSTD_BUILD_PROGRAMS=OFF", "-DZSTD_BUILD_TESTS=OFF", "-DZSTD_MULTITHREAD_SUPPORT=OFF")
        }
    )
end EmileCompressNative
