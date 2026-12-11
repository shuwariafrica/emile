/* The wait a parked worker blocks in. It is C because its arguments are the platform's own
 * structures - a pollfd, a timespec, a signal set - which are read here from the platform's
 * headers rather than described a second time in Scala. No libuv callback can run inside it. */
#if defined(__linux__)
/* Scala Native compiles C with -std=c11, which hides ppoll on glibc. */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE 1
#endif
#include <errno.h>
#include <poll.h>
#include <pthread.h>
#include <signal.h>
#include <stdint.h>
#include <time.h>
#include <uv.h>

/* Whether `loop`'s backend descriptor is ready, waiting at most `nanos` for it to be (negative: no
 * limit). 0: the limit passed, or a signal cut the wait short. 1 otherwise: the descriptor is
 * readable, it reports an error, or the wait itself failed - each left to the pass that follows
 * rather than waited on again. On a dead backend descriptor that pass's own epoll_pwait fails too:
 * libuv aborts the process where it is built with assertions, and otherwise returns having run
 * nothing, so the worker polls again at once for as long as the failure lasts. `block_sigprof`
 * holds SIGPROF off for the length of the wait on top of every signal the thread already holds
 * off: ppoll's mask replaces the thread's for the wait, so it is built from the thread's own. */
int emile_loop_wait(uv_loop_t* loop, int64_t nanos, int block_sigprof) {
  struct pollfd descriptor = {.fd = uv_backend_fd(loop), .events = POLLIN, .revents = 0};
  struct timespec limit = {0, 0};
  sigset_t held;
  int ready;
  if (nanos >= 0) {
    limit.tv_sec = (time_t)(nanos / 1000000000);
    limit.tv_nsec = (long)(nanos % 1000000000);
  }
  if (block_sigprof) {
    pthread_sigmask(SIG_BLOCK, NULL, &held);
    sigaddset(&held, SIGPROF);
  }
  ready = ppoll(&descriptor, 1, nanos >= 0 ? &limit : NULL, block_sigprof ? &held : NULL);
  if (ready < 0) return errno == EINTR ? 0 : 1;
  return ready > 0;
}
#endif
