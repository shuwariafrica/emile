/* Signal numbers absent from the Scala Native posix layer, read from the platform's own headers.
 * SIGWINCH is not in POSIX.1 and its value is not uniform across Unix, so it is resolved at link
 * time rather than transcribed into Scala. */
/* Scala Native compiles C with -std=c11, which hides the default-source declarations glibc and musl
 * gate SIGWINCH behind; the macro must precede the first system header. */
#if !defined(_GNU_SOURCE)
#define _GNU_SOURCE 1
#endif
#include <signal.h>
int emile_sig_SIGWINCH(void) { return SIGWINCH; }
