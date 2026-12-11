/* emile's libuv floor, 1.51.0, checked at both edges. Where a consumer's build compiles emile's shipped
 * C against the <uv.h> it will link, an older libuv stops the build with the reason. Where a program
 * built against a newer libuv runs against an older shared one, the first poller asks
 * emile_libuv_floor_met and refuses to start with the versions named. */
#if !defined(_GNU_SOURCE)
#define _GNU_SOURCE 1
#endif
#include <uv.h>

#define EMILE_LIBUV_FLOOR 0x013300u /* 1.51.0 */

#if UV_VERSION_HEX < EMILE_LIBUV_FLOOR
#error "emile requires libuv 1.51.0 or later; this build's <uv.h> is older"
#endif

/* 1 when a libuv of `version` (uv_version's form) is at or above the floor, else 0. */
int emile_libuv_floor_admits(unsigned int version) { return version >= EMILE_LIBUV_FLOOR; }

/* 1 when the libuv this process runs is at or above the floor, else 0. */
int emile_libuv_floor_met(void) { return emile_libuv_floor_admits(uv_version()); }
