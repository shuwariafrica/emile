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

import munit.FunSuite

// The error-code set is complete and self-consistent: every constant is named back as the name it
// was declared under, which is what a consumer matching `System(code)` against a named constant
// relies on.
final class ErrorCodeSpec extends FunSuite:

  private val codes: List[(String, ErrorCode)] = List(
    "E2BIG" -> ErrorCode.E2BIG,
    "EACCES" -> ErrorCode.EACCES,
    "EADDRINUSE" -> ErrorCode.EADDRINUSE,
    "EADDRNOTAVAIL" -> ErrorCode.EADDRNOTAVAIL,
    "EAFNOSUPPORT" -> ErrorCode.EAFNOSUPPORT,
    "EAGAIN" -> ErrorCode.EAGAIN,
    "EAI_ADDRFAMILY" -> ErrorCode.EAI_ADDRFAMILY,
    "EAI_AGAIN" -> ErrorCode.EAI_AGAIN,
    "EAI_BADFLAGS" -> ErrorCode.EAI_BADFLAGS,
    "EAI_BADHINTS" -> ErrorCode.EAI_BADHINTS,
    "EAI_CANCELED" -> ErrorCode.EAI_CANCELED,
    "EAI_FAIL" -> ErrorCode.EAI_FAIL,
    "EAI_FAMILY" -> ErrorCode.EAI_FAMILY,
    "EAI_MEMORY" -> ErrorCode.EAI_MEMORY,
    "EAI_NODATA" -> ErrorCode.EAI_NODATA,
    "EAI_NONAME" -> ErrorCode.EAI_NONAME,
    "EAI_OVERFLOW" -> ErrorCode.EAI_OVERFLOW,
    "EAI_PROTOCOL" -> ErrorCode.EAI_PROTOCOL,
    "EAI_SERVICE" -> ErrorCode.EAI_SERVICE,
    "EAI_SOCKTYPE" -> ErrorCode.EAI_SOCKTYPE,
    "EALREADY" -> ErrorCode.EALREADY,
    "EBADF" -> ErrorCode.EBADF,
    "EBUSY" -> ErrorCode.EBUSY,
    "ECANCELED" -> ErrorCode.ECANCELED,
    "ECHARSET" -> ErrorCode.ECHARSET,
    "ECONNABORTED" -> ErrorCode.ECONNABORTED,
    "ECONNREFUSED" -> ErrorCode.ECONNREFUSED,
    "ECONNRESET" -> ErrorCode.ECONNRESET,
    "EDESTADDRREQ" -> ErrorCode.EDESTADDRREQ,
    "EEXIST" -> ErrorCode.EEXIST,
    "EFAULT" -> ErrorCode.EFAULT,
    "EFBIG" -> ErrorCode.EFBIG,
    "EFTYPE" -> ErrorCode.EFTYPE,
    "EHOSTDOWN" -> ErrorCode.EHOSTDOWN,
    "EHOSTUNREACH" -> ErrorCode.EHOSTUNREACH,
    "EILSEQ" -> ErrorCode.EILSEQ,
    "EINTR" -> ErrorCode.EINTR,
    "EINVAL" -> ErrorCode.EINVAL,
    "EIO" -> ErrorCode.EIO,
    "EISCONN" -> ErrorCode.EISCONN,
    "EISDIR" -> ErrorCode.EISDIR,
    "ELOOP" -> ErrorCode.ELOOP,
    "EMFILE" -> ErrorCode.EMFILE,
    "EMLINK" -> ErrorCode.EMLINK,
    "EMSGSIZE" -> ErrorCode.EMSGSIZE,
    "ENAMETOOLONG" -> ErrorCode.ENAMETOOLONG,
    "ENETDOWN" -> ErrorCode.ENETDOWN,
    "ENETUNREACH" -> ErrorCode.ENETUNREACH,
    "ENFILE" -> ErrorCode.ENFILE,
    "ENOBUFS" -> ErrorCode.ENOBUFS,
    "ENODATA" -> ErrorCode.ENODATA,
    "ENODEV" -> ErrorCode.ENODEV,
    "ENOENT" -> ErrorCode.ENOENT,
    "ENOEXEC" -> ErrorCode.ENOEXEC,
    "ENOMEM" -> ErrorCode.ENOMEM,
    "ENONET" -> ErrorCode.ENONET,
    "ENOPROTOOPT" -> ErrorCode.ENOPROTOOPT,
    "ENOSPC" -> ErrorCode.ENOSPC,
    "ENOSYS" -> ErrorCode.ENOSYS,
    "ENOTCONN" -> ErrorCode.ENOTCONN,
    "ENOTDIR" -> ErrorCode.ENOTDIR,
    "ENOTEMPTY" -> ErrorCode.ENOTEMPTY,
    "ENOTSOCK" -> ErrorCode.ENOTSOCK,
    "ENOTSUP" -> ErrorCode.ENOTSUP,
    "ENOTTY" -> ErrorCode.ENOTTY,
    "ENXIO" -> ErrorCode.ENXIO,
    "EOF" -> ErrorCode.EOF,
    "EOVERFLOW" -> ErrorCode.EOVERFLOW,
    "EPERM" -> ErrorCode.EPERM,
    "EPIPE" -> ErrorCode.EPIPE,
    "EPROTO" -> ErrorCode.EPROTO,
    "EPROTONOSUPPORT" -> ErrorCode.EPROTONOSUPPORT,
    "EPROTOTYPE" -> ErrorCode.EPROTOTYPE,
    "ERANGE" -> ErrorCode.ERANGE,
    "EREMOTEIO" -> ErrorCode.EREMOTEIO,
    "EROFS" -> ErrorCode.EROFS,
    "ESHUTDOWN" -> ErrorCode.ESHUTDOWN,
    "ESOCKTNOSUPPORT" -> ErrorCode.ESOCKTNOSUPPORT,
    "ESPIPE" -> ErrorCode.ESPIPE,
    "ESRCH" -> ErrorCode.ESRCH,
    "ETIMEDOUT" -> ErrorCode.ETIMEDOUT,
    "ETXTBSY" -> ErrorCode.ETXTBSY,
    "EUNATCH" -> ErrorCode.EUNATCH,
    "EXDEV" -> ErrorCode.EXDEV,
    "UNKNOWN" -> ErrorCode.UNKNOWN
  )

  test("every libuv error code is named") {
    assertEquals(codes.size, 85)
    codes.foreach((name, code) => assertEquals(code.errnoName, name, s"$name resolved to ${code.value}"))
  }

  test("every libuv error code has a message of its own") {
    codes.foreach { (name, code) =>
      val message = code.errnoMessage
      assert(message.nonEmpty, name)
      assert(message != code.errnoName, s"$name's message is its name")
      assert(!message.startsWith("Unknown system error"), s"$name: $message")
    }
  }

  test("a code outside the table still has a name and a message") {
    val code = ErrorCode(-99999)
    assert(code.errnoName.nonEmpty)
    assert(code.errnoMessage.nonEmpty)
  }

  test("every code is distinct, so no two names share a value") {
    assertEquals(codes.map((_, code) => code.value).distinct.size, codes.size)
  }

  test("describe carries the code's name and its message together") {
    val described = ErrorCode.describe(ErrorCode.EADDRINUSE)
    assert(described.startsWith("EADDRINUSE: "), described)
    assert(described.length > "EADDRINUSE: ".length, described)
  }

end ErrorCodeSpec
