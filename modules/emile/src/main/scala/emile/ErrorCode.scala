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

import scala.scalanative.unsafe.CChar
import scala.scalanative.unsafe.CInt
import scala.scalanative.unsafe.CString
import scala.scalanative.unsafe.extern
import scala.scalanative.unsafe.fromCString
import scala.scalanative.unsafe.stackalloc
import scala.scalanative.unsigned.*

import emile.unsafe.LibUV

/** A libuv error code - the raw negative `uv_errno` integer returned by a failed `uv_*` call.
  * Constructed and inspected through [[ErrorCode$ ErrorCode]], whose constants name every code
  * libuv can produce.
  */
opaque type ErrorCode = Int

/** Factory, accessors, and the complete set of libuv error-code constants - every name in libuv's
  * own `UV_ERRNO_MAP`, without its `UV_` prefix. Matching a `System(code)` error against a named
  * constant is what these are for: `case EmileError.IO.System(ErrorCode.ENOTSUP) => ...`.
  */
object ErrorCode:

  /** Wraps a raw libuv error integer. */
  inline def apply(code: Int): ErrorCode = code

  // Buffer for the reentrant uv_*_r calls; libuv's longest error name or
  // message is comfortably under this.
  private inline val DescribeBufferSize = 256

  given canEqual: CanEqual[ErrorCode, ErrorCode] = CanEqual.derived

  extension (code: ErrorCode)
    /** The raw libuv error integer. */
    inline def value: Int = code

    // emile's table answers first, so a name always agrees with the constant's value; libuv names
    // only a code outside it. The _r forms are required there: the non-_r uv_err_name / uv_strerror
    // leak a uv__strdup heap copy for such a code. fromCString copies into a heap String before the
    // stack buffer goes out of scope.

    /** The libuv error name, e.g. `EADDRINUSE`. */
    def errnoName: String =
      val name = UVErrno.emile_uv_err_name(code)
      if name == null then // scalafix:ok DisableSyntax.null
        val buf = stackalloc[CChar](DescribeBufferSize)
        fromCString(LibUV.uv_err_name_r(code, buf, DescribeBufferSize.toCSize))
      else fromCString(name)

    /** The libuv error message, e.g. `address already in use`. */
    def errnoMessage: String =
      val message = UVErrno.emile_uv_err_message(code)
      if message == null then // scalafix:ok DisableSyntax.null
        val buf = stackalloc[CChar](DescribeBufferSize)
        fromCString(LibUV.uv_strerror_r(code, buf, DescribeBufferSize.toCSize))
      else fromCString(message)
  end extension

  /** The libuv error name and message together, e.g. `EADDRINUSE: address already in use`. */
  def describe(code: ErrorCode): String =
    s"${code.errnoName}: ${code.errnoMessage}"

  // The errno-backed codes are the negated host errno on Unix and a literal -4xxx table on Windows;
  // libuv's preprocessor makes that choice, so each value is read from the <uv.h> the consumer's
  // link compiles emile_errno.c against, with Linux's EFTYPE pinned to the kernel's number there.
  val E2BIG: ErrorCode = apply(UVErrno.emile_uv_E2BIG())
  val EACCES: ErrorCode = apply(UVErrno.emile_uv_EACCES())
  val EADDRINUSE: ErrorCode = apply(UVErrno.emile_uv_EADDRINUSE())
  val EADDRNOTAVAIL: ErrorCode = apply(UVErrno.emile_uv_EADDRNOTAVAIL())
  val EAFNOSUPPORT: ErrorCode = apply(UVErrno.emile_uv_EAFNOSUPPORT())
  val EAGAIN: ErrorCode = apply(UVErrno.emile_uv_EAGAIN())
  val EALREADY: ErrorCode = apply(UVErrno.emile_uv_EALREADY())
  val EBADF: ErrorCode = apply(UVErrno.emile_uv_EBADF())
  val EBUSY: ErrorCode = apply(UVErrno.emile_uv_EBUSY())
  val ECANCELED: ErrorCode = apply(UVErrno.emile_uv_ECANCELED())
  val ECHARSET: ErrorCode = apply(UVErrno.emile_uv_ECHARSET())
  val ECONNABORTED: ErrorCode = apply(UVErrno.emile_uv_ECONNABORTED())
  val ECONNREFUSED: ErrorCode = apply(UVErrno.emile_uv_ECONNREFUSED())
  val ECONNRESET: ErrorCode = apply(UVErrno.emile_uv_ECONNRESET())
  val EDESTADDRREQ: ErrorCode = apply(UVErrno.emile_uv_EDESTADDRREQ())
  val EEXIST: ErrorCode = apply(UVErrno.emile_uv_EEXIST())
  val EFAULT: ErrorCode = apply(UVErrno.emile_uv_EFAULT())
  val EFBIG: ErrorCode = apply(UVErrno.emile_uv_EFBIG())
  val EFTYPE: ErrorCode = apply(UVErrno.emile_uv_EFTYPE())
  val EHOSTDOWN: ErrorCode = apply(UVErrno.emile_uv_EHOSTDOWN())
  val EHOSTUNREACH: ErrorCode = apply(UVErrno.emile_uv_EHOSTUNREACH())
  val EILSEQ: ErrorCode = apply(UVErrno.emile_uv_EILSEQ())
  val EINTR: ErrorCode = apply(UVErrno.emile_uv_EINTR())
  val EINVAL: ErrorCode = apply(UVErrno.emile_uv_EINVAL())
  val EIO: ErrorCode = apply(UVErrno.emile_uv_EIO())
  val EISCONN: ErrorCode = apply(UVErrno.emile_uv_EISCONN())
  val EISDIR: ErrorCode = apply(UVErrno.emile_uv_EISDIR())
  val ELOOP: ErrorCode = apply(UVErrno.emile_uv_ELOOP())
  val EMFILE: ErrorCode = apply(UVErrno.emile_uv_EMFILE())
  val EMLINK: ErrorCode = apply(UVErrno.emile_uv_EMLINK())
  val EMSGSIZE: ErrorCode = apply(UVErrno.emile_uv_EMSGSIZE())
  val ENAMETOOLONG: ErrorCode = apply(UVErrno.emile_uv_ENAMETOOLONG())
  val ENETDOWN: ErrorCode = apply(UVErrno.emile_uv_ENETDOWN())
  val ENETUNREACH: ErrorCode = apply(UVErrno.emile_uv_ENETUNREACH())
  val ENFILE: ErrorCode = apply(UVErrno.emile_uv_ENFILE())
  val ENOBUFS: ErrorCode = apply(UVErrno.emile_uv_ENOBUFS())
  val ENODATA: ErrorCode = apply(UVErrno.emile_uv_ENODATA())
  val ENODEV: ErrorCode = apply(UVErrno.emile_uv_ENODEV())
  val ENOENT: ErrorCode = apply(UVErrno.emile_uv_ENOENT())
  val ENOEXEC: ErrorCode = apply(UVErrno.emile_uv_ENOEXEC())
  val ENOMEM: ErrorCode = apply(UVErrno.emile_uv_ENOMEM())
  val ENONET: ErrorCode = apply(UVErrno.emile_uv_ENONET())
  val ENOPROTOOPT: ErrorCode = apply(UVErrno.emile_uv_ENOPROTOOPT())
  val ENOSPC: ErrorCode = apply(UVErrno.emile_uv_ENOSPC())
  val ENOSYS: ErrorCode = apply(UVErrno.emile_uv_ENOSYS())
  val ENOTCONN: ErrorCode = apply(UVErrno.emile_uv_ENOTCONN())
  val ENOTDIR: ErrorCode = apply(UVErrno.emile_uv_ENOTDIR())
  val ENOTEMPTY: ErrorCode = apply(UVErrno.emile_uv_ENOTEMPTY())
  val ENOTSOCK: ErrorCode = apply(UVErrno.emile_uv_ENOTSOCK())
  val ENOTSUP: ErrorCode = apply(UVErrno.emile_uv_ENOTSUP())
  val ENOTTY: ErrorCode = apply(UVErrno.emile_uv_ENOTTY())
  val ENXIO: ErrorCode = apply(UVErrno.emile_uv_ENXIO())
  val EOVERFLOW: ErrorCode = apply(UVErrno.emile_uv_EOVERFLOW())
  val EPERM: ErrorCode = apply(UVErrno.emile_uv_EPERM())
  val EPIPE: ErrorCode = apply(UVErrno.emile_uv_EPIPE())
  val EPROTO: ErrorCode = apply(UVErrno.emile_uv_EPROTO())
  val EPROTONOSUPPORT: ErrorCode = apply(UVErrno.emile_uv_EPROTONOSUPPORT())
  val EPROTOTYPE: ErrorCode = apply(UVErrno.emile_uv_EPROTOTYPE())
  val ERANGE: ErrorCode = apply(UVErrno.emile_uv_ERANGE())
  val EREMOTEIO: ErrorCode = apply(UVErrno.emile_uv_EREMOTEIO())
  val EROFS: ErrorCode = apply(UVErrno.emile_uv_EROFS())
  val ESHUTDOWN: ErrorCode = apply(UVErrno.emile_uv_ESHUTDOWN())
  val ESOCKTNOSUPPORT: ErrorCode = apply(UVErrno.emile_uv_ESOCKTNOSUPPORT())
  val ESPIPE: ErrorCode = apply(UVErrno.emile_uv_ESPIPE())
  val ESRCH: ErrorCode = apply(UVErrno.emile_uv_ESRCH())
  val ETIMEDOUT: ErrorCode = apply(UVErrno.emile_uv_ETIMEDOUT())
  val ETXTBSY: ErrorCode = apply(UVErrno.emile_uv_ETXTBSY())
  val EUNATCH: ErrorCode = apply(UVErrno.emile_uv_EUNATCH())
  val EXDEV: ErrorCode = apply(UVErrno.emile_uv_EXDEV())

  // libuv fixes these on every platform - the resolver codes and its two synthetic ones - so they
  // are the literals from `uv/errno.h` with no FFI. A plain val, never an inline val: an inline val
  // typed by the opaque alias is not substituted at a use site outside this companion.
  val EAI_ADDRFAMILY: ErrorCode = apply(-3000)
  val EAI_AGAIN: ErrorCode = apply(-3001)
  val EAI_BADFLAGS: ErrorCode = apply(-3002)
  val EAI_BADHINTS: ErrorCode = apply(-3013)
  val EAI_CANCELED: ErrorCode = apply(-3003)
  val EAI_FAIL: ErrorCode = apply(-3004)
  val EAI_FAMILY: ErrorCode = apply(-3005)
  val EAI_MEMORY: ErrorCode = apply(-3006)
  val EAI_NODATA: ErrorCode = apply(-3007)
  val EAI_NONAME: ErrorCode = apply(-3008)
  val EAI_OVERFLOW: ErrorCode = apply(-3009)
  val EAI_PROTOCOL: ErrorCode = apply(-3014)
  val EAI_SERVICE: ErrorCode = apply(-3010)
  val EAI_SOCKTYPE: ErrorCode = apply(-3011)
  val EOF: ErrorCode = apply(-4095)
  val UNKNOWN: ErrorCode = apply(-4094)

end ErrorCode

// The link-time accessors over libuv's own `UV_ERRNO_MAP`, one per errno-backed code, and the
// table's name and message lookups, which return null for a code outside it. The C shim
// generating them lives at `resources/scala-native/emile_errno.c`.
@extern private object UVErrno:
  def emile_uv_err_name(code: CInt): CString = extern
  def emile_uv_err_message(code: CInt): CString = extern
  def emile_uv_E2BIG(): CInt = extern
  def emile_uv_EACCES(): CInt = extern
  def emile_uv_EADDRINUSE(): CInt = extern
  def emile_uv_EADDRNOTAVAIL(): CInt = extern
  def emile_uv_EAFNOSUPPORT(): CInt = extern
  def emile_uv_EAGAIN(): CInt = extern
  def emile_uv_EALREADY(): CInt = extern
  def emile_uv_EBADF(): CInt = extern
  def emile_uv_EBUSY(): CInt = extern
  def emile_uv_ECANCELED(): CInt = extern
  def emile_uv_ECHARSET(): CInt = extern
  def emile_uv_ECONNABORTED(): CInt = extern
  def emile_uv_ECONNREFUSED(): CInt = extern
  def emile_uv_ECONNRESET(): CInt = extern
  def emile_uv_EDESTADDRREQ(): CInt = extern
  def emile_uv_EEXIST(): CInt = extern
  def emile_uv_EFAULT(): CInt = extern
  def emile_uv_EFBIG(): CInt = extern
  def emile_uv_EFTYPE(): CInt = extern
  def emile_uv_EHOSTDOWN(): CInt = extern
  def emile_uv_EHOSTUNREACH(): CInt = extern
  def emile_uv_EILSEQ(): CInt = extern
  def emile_uv_EINTR(): CInt = extern
  def emile_uv_EINVAL(): CInt = extern
  def emile_uv_EIO(): CInt = extern
  def emile_uv_EISCONN(): CInt = extern
  def emile_uv_EISDIR(): CInt = extern
  def emile_uv_ELOOP(): CInt = extern
  def emile_uv_EMFILE(): CInt = extern
  def emile_uv_EMLINK(): CInt = extern
  def emile_uv_EMSGSIZE(): CInt = extern
  def emile_uv_ENAMETOOLONG(): CInt = extern
  def emile_uv_ENETDOWN(): CInt = extern
  def emile_uv_ENETUNREACH(): CInt = extern
  def emile_uv_ENFILE(): CInt = extern
  def emile_uv_ENOBUFS(): CInt = extern
  def emile_uv_ENODATA(): CInt = extern
  def emile_uv_ENODEV(): CInt = extern
  def emile_uv_ENOENT(): CInt = extern
  def emile_uv_ENOEXEC(): CInt = extern
  def emile_uv_ENOMEM(): CInt = extern
  def emile_uv_ENONET(): CInt = extern
  def emile_uv_ENOPROTOOPT(): CInt = extern
  def emile_uv_ENOSPC(): CInt = extern
  def emile_uv_ENOSYS(): CInt = extern
  def emile_uv_ENOTCONN(): CInt = extern
  def emile_uv_ENOTDIR(): CInt = extern
  def emile_uv_ENOTEMPTY(): CInt = extern
  def emile_uv_ENOTSOCK(): CInt = extern
  def emile_uv_ENOTSUP(): CInt = extern
  def emile_uv_ENOTTY(): CInt = extern
  def emile_uv_ENXIO(): CInt = extern
  def emile_uv_EOVERFLOW(): CInt = extern
  def emile_uv_EPERM(): CInt = extern
  def emile_uv_EPIPE(): CInt = extern
  def emile_uv_EPROTO(): CInt = extern
  def emile_uv_EPROTONOSUPPORT(): CInt = extern
  def emile_uv_EPROTOTYPE(): CInt = extern
  def emile_uv_ERANGE(): CInt = extern
  def emile_uv_EREMOTEIO(): CInt = extern
  def emile_uv_EROFS(): CInt = extern
  def emile_uv_ESHUTDOWN(): CInt = extern
  def emile_uv_ESOCKTNOSUPPORT(): CInt = extern
  def emile_uv_ESPIPE(): CInt = extern
  def emile_uv_ESRCH(): CInt = extern
  def emile_uv_ETIMEDOUT(): CInt = extern
  def emile_uv_ETXTBSY(): CInt = extern
  def emile_uv_EUNATCH(): CInt = extern
  def emile_uv_EXDEV(): CInt = extern
end UVErrno
