/* Test-only signal plumbing for the rows that ask whether a signal reached the program: the handler
 * and the mask operations run in C against the platform's own sigset_t and sigaction, which Scala
 * Native does not describe at their real size. Compiled only into the test binary. */
#if !defined(_WIN32)
#if !defined(_GNU_SOURCE)
#define _GNU_SOURCE 1
#endif
#include <pthread.h>
#include <signal.h>
#include <string.h>

static volatile sig_atomic_t handled;
static struct sigaction previous;

static void on_signal(int signum) {
  (void)signum;
  handled = handled + 1;
}

/* Installs a handler for `signum` that counts its runs, keeping the disposition it replaces. */
int emile_signal_test_install(int signum) {
  struct sigaction action;
  memset(&action, 0, sizeof action);
  action.sa_handler = on_signal;
  sigemptyset(&action.sa_mask);
  handled = 0;
  return sigaction(signum, &action, &previous);
}

/* Puts back the disposition emile_signal_test_install replaced. */
int emile_signal_test_restore(int signum) { return sigaction(signum, &previous, NULL); }

int emile_signal_test_handled(void) { return handled; }

/* Blocks (`block` non-zero) or unblocks `signum` on the calling thread. */
int emile_signal_test_mask(int signum, int block) {
  sigset_t set;
  sigemptyset(&set);
  sigaddset(&set, signum);
  return pthread_sigmask(block ? SIG_BLOCK : SIG_UNBLOCK, &set, NULL);
}

/* Whether `signum` is pending for the calling thread. */
int emile_signal_test_pending(int signum) {
  sigset_t set;
  sigemptyset(&set);
  return sigpending(&set) == 0 && sigismember(&set, signum) == 1;
}
static struct sigaction host_previous;

/* Gives SIGCHLD a disposition a host program may choose, keeping the one it replaces: 1 ignores it, 2
 * keeps the default action with SA_NOCLDWAIT. */
int emile_signal_test_host(int mode) {
  struct sigaction action;
  memset(&action, 0, sizeof action);
  sigemptyset(&action.sa_mask);
  action.sa_handler = mode == 1 ? SIG_IGN : SIG_DFL;
  if (mode == 2) action.sa_flags = SA_NOCLDWAIT;
  return sigaction(SIGCHLD, &action, &host_previous);
}

/* Puts back the disposition emile_signal_test_host replaced. */
int emile_signal_test_host_restore(void) { return sigaction(SIGCHLD, &host_previous, NULL); }
#endif
