/* emile's error-code table, generated from libuv's UV_ERRNO_MAP. Each value is the one the <uv.h>
 * this shim is compiled against gives - the negated host errno on Unix, a literal -4xxx on Windows -
 * which is the header of the consumer's link, not necessarily that of the libuv binary it links. */
/* Scala Native compiles C with -std=c11, which hides glibc's default-source declarations (uv/unix.h
 * typedefs pthread_rwlock_t); musl needs nothing here, and the macro is harmless there. */
#if !defined(_WIN32) && !defined(_GNU_SOURCE)
#define _GNU_SOURCE 1
#endif
#if defined(__APPLE__) && !defined(_DARWIN_C_SOURCE)
#define _DARWIN_C_SOURCE 1
#endif
#include <stddef.h>
#include <uv.h>

/* libuv's <uv/errno.h> through v1.53.0 makes UV_EFTYPE -4028 wherever the build host's headers
 * lack EFTYPE, though Linux 7.2 raises errno 134 for it; libuv never raises UV_EFTYPE itself on
 * Unix, so the kernel's number is the only one a Linux program meets. Pinned to it here until
 * emile's libuv floor carries libuv/libuv#5328, which makes UV_EFTYPE the kernel's number on Linux
 * whatever the headers say. 134 is asm-generic's value, used by both of emile's Linux targets. */
#if defined(__linux__)
#if defined(EFTYPE)
#define EMILE_LINUX_EFTYPE (-EFTYPE)
#else
#define EMILE_LINUX_EFTYPE (-134)
#endif
#define EMILE_CODE(code) ((code) == -4028 ? EMILE_LINUX_EFTYPE : (code))
#else
#define EMILE_CODE(code) (code)
#endif

/* The ## paste and the # stringification suppress argument pre-expansion, which is what keeps
 * stdio's EOF macro out of emile_uv_EOF and its name: expanding it would yield emile_uv_(-1). */
#define XX(code, _) int emile_uv_##code(void) { return EMILE_CODE(UV_##code); }
UV_ERRNO_MAP(XX)
#undef XX

const char *emile_uv_err_name(int code) {
  switch (code) {
#define XX(name, _) case EMILE_CODE(UV_##name): return #name;
    UV_ERRNO_MAP(XX)
#undef XX
    default: return NULL;
  }
}

const char *emile_uv_err_message(int code) {
  switch (code) {
#define XX(name, message) case EMILE_CODE(UV_##name): return message;
    UV_ERRNO_MAP(XX)
#undef XX
    default: return NULL;
  }
}
