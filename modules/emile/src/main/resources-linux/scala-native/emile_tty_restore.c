/* The raw terminal's crash restore: while a raw window is open, every catchable signal whose default
 * action ends the process, and whose disposition is still the default when the window opens, is taken
 * by a handler that resets the terminal, puts back the saved action and raises the signal again, so the
 * process ends as it would have. A signal anyone holds - the runtime's SIGSEGV, a program's own handler,
 * a watch - is left to its holder. The handler blocks SIGTTOU, so its reset proceeds from a background
 * process group, where it would otherwise stop the process inside the handler; reached for a signal it
 * no longer holds (a host chaining to it after the window), it sets the default before raising. */
#if !defined(_GNU_SOURCE)
#define _GNU_SOURCE 1
#endif
#include <signal.h>
#include <stddef.h>
#include <uv.h>

#include "emile_tty_restore.h"

enum { MAX_TAKEN = 64 };
static int taken_signal[MAX_TAKEN];
static struct sigaction saved_action[MAX_TAKEN];
static volatile sig_atomic_t taken_count = 0;

static void restore_and_raise(int sig) {
  uv_tty_reset_mode();
  int held = 0;
  for (int i = 0; i < taken_count; i++) {
    if (taken_signal[i] == sig) {
      sigaction(sig, &saved_action[i], NULL);
      held = 1;
      break;
    }
  }
  if (!held) {
    /* What emile took was at its default, so the default is what a chaining host reaches. */
    struct sigaction dfl = {0};
    dfl.sa_handler = SIG_DFL;
    sigemptyset(&dfl.sa_mask);
    sigaction(sig, &dfl, NULL);
  }
  raise(sig);
}

static int is_ours(const struct sigaction* a) {
  return !(a->sa_flags & SA_SIGINFO) && a->sa_handler == restore_and_raise;
}

/* The signals whose default action ends the process (POSIX's table, with Linux's own), in the
 * platform's numbering; SIGKILL and SIGSTOP cannot be caught. */
static int candidates(int* out) {
  static const int fixed[] = {SIGABRT, SIGALRM, SIGBUS,  SIGFPE,  SIGHUP,  SIGILL,    SIGINT,  SIGPIPE,
                              SIGQUIT, SIGSEGV, SIGSYS,  SIGTERM, SIGTRAP, SIGUSR1,   SIGUSR2, SIGPOLL,
                              SIGPROF, SIGVTALRM, SIGXCPU, SIGXFSZ, SIGSTKFLT, SIGPWR};
  int n = 0;
  for (size_t i = 0; i < sizeof fixed / sizeof fixed[0]; i++) out[n++] = fixed[i];
  for (int s = SIGRTMIN; s <= SIGRTMAX && n < MAX_TAKEN; s++) out[n++] = s;
  return n;
}

int emile_tty_restore_install(void) {
  int sigs[MAX_TAKEN];
  int n = candidates(sigs);
  int count = 0;
  for (int i = 0; i < n; i++) {
    struct sigaction current;
    if (sigaction(sigs[i], NULL, &current) != 0) continue;
    if ((current.sa_flags & SA_SIGINFO) || current.sa_handler != SIG_DFL) continue;
    struct sigaction ours = {0};
    ours.sa_handler = restore_and_raise;
    sigemptyset(&ours.sa_mask);
    sigaddset(&ours.sa_mask, SIGTTOU);
    if (sigaction(sigs[i], &ours, &saved_action[count]) != 0) continue;
    taken_signal[count] = sigs[i];
    count++;
    taken_count = count;
  }
  return count;
}

void emile_tty_restore_uninstall(void) {
  for (int i = 0; i < taken_count; i++) {
    struct sigaction current;
    if (sigaction(taken_signal[i], NULL, &current) == 0 && is_ours(&current))
      sigaction(taken_signal[i], &saved_action[i], NULL);
  }
  taken_count = 0;
}

int emile_tty_restore_taken(int sig) {
  for (int i = 0; i < taken_count; i++)
    if (taken_signal[i] == sig) return 1;
  return 0;
}
