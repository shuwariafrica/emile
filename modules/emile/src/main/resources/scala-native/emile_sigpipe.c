/* SIGPIPE around emile's own writes. A write to a peer that has gone raises SIGPIPE at the writing
 * thread, whose default action ends the process; libuv writes streams with write(2) and writev(2),
 * which take no MSG_NOSIGNAL, and Linux has no SO_NOSIGPIPE. emile holds the signal off only for the
 * span of its own libuv calls that can write, takes back a SIGPIPE such a span raised, and restores
 * the thread's mask, so the program's own writes keep whatever the process chose. libuv's worker
 * threads, which run only libuv's work, hold it off for their life. No disposition changes. */
#if defined(__linux__)
#ifndef _GNU_SOURCE
#define _GNU_SOURCE 1
#endif
#include <pthread.h>
#include <signal.h>
#include <time.h>
#include <uv.h>

/* Holds SIGPIPE off on the calling thread for a span of emile's writes. 1 when this call blocked it,
 * so the span's end must take back what it raised and unblock it; 0 when the thread already held it
 * off, so the span changes nothing. */
int emile_sigpipe_hold(void) {
  sigset_t pipe, previous;
  sigemptyset(&pipe);
  sigaddset(&pipe, SIGPIPE);
  pthread_sigmask(SIG_BLOCK, &pipe, &previous);
  return !sigismember(&previous, SIGPIPE);
}

/* Ends a span begun with emile_sigpipe_hold: a SIGPIPE raised inside it is taken back, so unblocking
 * delivers nothing, and the thread's mask is as it was before the span. */
void emile_sigpipe_release(int held) {
  if (!held) return;
  sigset_t pipe, pending;
  sigemptyset(&pipe);
  sigaddset(&pipe, SIGPIPE);
  if (sigpending(&pending) == 0 && sigismember(&pending, SIGPIPE)) {
    struct timespec now = {0, 0};
    (void)sigtimedwait(&pipe, NULL, &now);
  }
  pthread_sigmask(SIG_UNBLOCK, &pipe, NULL);
}

static void nothing(uv_work_t* req) { (void)req; }
static void done(uv_work_t* req, int status) {
  (void)req;
  (void)status;
}

/* Has libuv create its worker threads now, from this thread with SIGPIPE blocked, so each inherits
 * the block; the caller's own mask is left as it was. libuv creates them once per process, at its
 * first queued work, so where they already exist this changes nothing. 0, or a libuv error. */
int emile_prepare_threadpool(void) {
  sigset_t pipe, previous;
  sigemptyset(&pipe);
  sigaddset(&pipe, SIGPIPE);
  pthread_sigmask(SIG_BLOCK, &pipe, &previous);
  uv_loop_t loop;
  uv_work_t work;
  int rc = uv_loop_init(&loop);
  if (rc == 0) {
    rc = uv_queue_work(&loop, &work, nothing, done);
    if (rc == 0) uv_run(&loop, UV_RUN_DEFAULT);
    uv_loop_close(&loop);
  }
  pthread_sigmask(SIG_SETMASK, &previous, NULL);
  return rc;
}
#endif
