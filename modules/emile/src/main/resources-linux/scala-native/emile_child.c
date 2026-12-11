/* Linux child creation for emile. libuv's uv_spawn runs nothing of the caller's between fork and
 * exec, so it cannot place a child in a process group of its own, ask the kernel to signal the
 * child when this process dies, or name the child by a pidfd before anyone could reap it. This file
 * does all three.
 *
 * The child is created by clone(CLONE_VM | CLONE_VFORK | CLONE_PIDFD) on one keeper thread that
 * lives as long as the process. PR_SET_PDEATHSIG fires when the thread that created the child
 * exits, not the process; a loop thread can end while the process lives on (a worker handed off
 * to a blocking region and later retired), so no loop thread may be that parent. The keeper
 * thread runs only this C, with every signal blocked, and never enters Scala.
 *
 * Between clone and exec the child shares this process's memory where CLONE_VM is honoured, so it
 * calls only async-signal-safe functions and raw system calls, allocates nothing, writes nothing of
 * this process's but its own context, and never returns: it ends in execve or _exit.
 *
 * Before Linux 6.9 a process group can be named only by its number, which the kernel keeps the group's
 * while any process is in the group (kernel/pid.c, __change_pid) and may give to a new process once none
 * is. An Own child asked for with EMILE_SPAWN_ANCHOR therefore leaves the group an anchor before its
 * program runs: a child of this process, born in the group (CLONE_PARENT), that exits at once and stays a
 * zombie until emile reaps it. It never executes a program, so it keeps the exit signal 0 it took from the
 * child that made it (kernel/fork.c, copy_process): no SIGCHLD disposition reaps it (kernel/signal.c,
 * do_notify_parent) and no wait without __WALL or __WCLONE sees it (kernel/exit.c, eligible_child), and
 * a zombie does not keep its group from being orphaned (kernel/exit.c, will_become_orphaned_pgrp). The
 * group is signalled by its number while its anchor or its leader is unreaped, and its members are counted
 * from the cgroup hierarchy (getpgid, which no hidepid filters), else from a /proc that hides nothing.
 *
 * A process that adopts orphans (a pid namespace's first process, or a subreaper) may have the keeper reap
 * each child it did not create once that child exits, never one of its own, whose status stays emile's. */
#if !defined(_GNU_SOURCE)
#define _GNU_SOURCE 1
#endif

#include "emile_child.h"

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <grp.h>
#include <limits.h>
#include <pthread.h>
#include <sched.h>
#include <signal.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/ioctl.h>
#include <sys/prctl.h>
#include <sys/statfs.h>
#include <sys/syscall.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#ifndef CLONE_PIDFD
#define CLONE_PIDFD 0x00001000
#endif
#ifndef P_PIDFD
#define P_PIDFD 3
#endif

#define CHILD_STACK (64 * 1024)
#define ANCHOR_STACK (16 * 1024)

/* What the child reads, and the records it writes back before exec closes the pipe. */
typedef struct child_context {
  const emile_spawn_request* request;
  int* scratch; /* nfds slots for the descriptor shuffle, allocated by the keeper */
  pid_t parent;
  int report;   /* the write end of a close-on-exec pipe: exec closes it */
} child_context;

/* A record on the report pipe: the anchor's pid, or the errno that stopped the child and the step it
 * stopped at. Twelve bytes, so each write is atomic (PIPE_BUF). */
enum { REPORT_ANCHOR = 1, REPORT_ERROR = 2 };
typedef struct report_record {
  int kind;
  int step;
  int value;
} report_record;

/* Records go through the pipe, which works whether or not the child shares this process's memory
 * (QEMU user mode and WSL1 do not honour CLONE_VM). */
static void child_report(child_context* c, int kind, int step, int value) {
  report_record rec = {kind, step, value};
  ssize_t n;
  do n = write(c->report, &rec, sizeof rec);
  while (n < 0 && errno == EINTR);
}

static void child_fail(child_context* c, int step, int error) {
  child_report(c, REPORT_ERROR, step, error);
  _exit(127);
}

/* The anchor: named for what `ps` shows of the zombie it leaves, then gone. */
static int anchor_main(void* unused) {
  (void)unused;
  (void)prctl(PR_SET_NAME, "emile-group");
  _exit(0);
}

static char* anchor_stack;

/* The value of NAME in a NULL-terminated environment, or NULL. */
static const char* child_getenv(char* const* envp, const char* name) {
  size_t n = strlen(name);
  for (; envp != NULL && *envp != NULL; envp++)
    if (strncmp(*envp, name, n) == 0 && (*envp)[n] == '=') return *envp + n + 1;
  return NULL;
}

/* Executes FILE as execvp would, resolving a name without '/' through the PATH of the child's own
 * environment (as uv_spawn does by installing that environment first), and returns only with the
 * errno that stopped it. A file the kernel will not execute is not retried through /bin/sh. */
static int child_exec(const emile_spawn_request* r) {
  if (strchr(r->file, '/') != NULL) {
    execve(r->file, r->argv, r->envp);
    return errno;
  }
  const char* path = child_getenv(r->envp, "PATH");
  if (path == NULL) path = "/bin:/usr/bin";
  size_t flen = strlen(r->file);
  char candidate[PATH_MAX];
  int seen_eacces = 0;
  int last = ENOENT;
  for (const char* p = path;; p++) {
    const char* end = strchr(p, ':');
    size_t dlen = end != NULL ? (size_t)(end - p) : strlen(p);
    if (dlen == 0) dlen = 1, p = "."; /* an empty entry is the working directory */
    if (dlen + 1 + flen + 1 <= sizeof(candidate)) {
      memcpy(candidate, p, dlen);
      candidate[dlen] = '/';
      memcpy(candidate + dlen + 1, r->file, flen + 1);
      execve(candidate, r->argv, r->envp);
      last = errno;
      if (last == EACCES) seen_eacces = 1;
      else if (last != ENOENT && last != ENOTDIR && last != ELOOP && last != ENAMETOOLONG) return last;
    }
    if (end == NULL) break;
    p = end;
  }
  return seen_eacces ? EACCES : last;
}

void emile_child_default_signals(void) {
  /* A handler does not survive exec and an ignored disposition would, so the program starts with every
   * signal at its default. The real-time ones are reset too: a parent's handler on one (the raw
   * terminal's restore takes them) would otherwise run here between the unmask and exec.
   * glibc refuses the two it keeps for itself (32 and 33), which stay as they are. */
  for (int s = 1; s <= SIGRTMAX; s++)
    if (s != SIGKILL && s != SIGSTOP) signal(s, SIG_DFL);
}

static int child_main(void* arg) {
  child_context* c = (child_context*)arg;
  const emile_spawn_request* r = c->request;

  emile_child_default_signals();

  if (r->flags & EMILE_SPAWN_SESSION) {
    if (setsid() < 0) child_fail(c, EMILE_STEP_SESSION, errno);
  } else if (r->flags & EMILE_SPAWN_GROUP) {
    if (setpgid(0, 0) < 0) child_fail(c, EMILE_STEP_GROUP, errno);
    if (r->flags & EMILE_SPAWN_ANCHOR) {
      /* Born in this group, a child of this child's parent with this child's exit signal, 0 (create);
       * CLONE_VFORK holds this child until the anchor has exited, so its stack is free again. */
      pid_t anchor = clone(anchor_main, anchor_stack + ANCHOR_STACK, CLONE_VM | CLONE_VFORK | CLONE_PARENT, NULL);
      if (anchor < 0) child_fail(c, EMILE_STEP_ANCHOR, errno);
      child_report(c, REPORT_ANCHOR, 0, anchor);
    }
  }

  /* Every source below nfds moves above it first, so placing one descriptor cannot overwrite a
   * source still to be placed (stdout and stderr swapped, say). */
  int n = r->nfds;
  for (int i = 0; i < n; i++) {
    int fd = r->fds[i];
    c->scratch[i] = (fd >= 0 && fd < n) ? fcntl(fd, F_DUPFD_CLOEXEC, n) : fd;
    if (fd >= 0 && fd < n && c->scratch[i] < 0) child_fail(c, EMILE_STEP_DESCRIPTORS, errno);
  }
  for (int i = 0; i < n; i++) {
    int use = c->scratch[i];
    if (use < 0) {
      if (i > 2) continue;
      use = open("/dev/null", i == 0 ? O_RDONLY | O_CLOEXEC : O_RDWR | O_CLOEXEC);
      if (use < 0) child_fail(c, EMILE_STEP_DESCRIPTORS, errno);
    }
    /* dup2 clears close-on-exec on the slot; the source keeps its own and closes at exec. */
    if (dup2(use, i) < 0) child_fail(c, EMILE_STEP_DESCRIPTORS, errno);
  }

  if (r->cwd != NULL && chdir(r->cwd) < 0) child_fail(c, EMILE_STEP_DIRECTORY, errno);

  if (r->flags & (EMILE_SPAWN_SETUID | EMILE_SPAWN_SETGID)) {
    /* Dropping privilege from root also drops the supplementary groups; a non-root parent cannot,
     * and keeps going, as uv_spawn does. Raw system calls: the C library's wrappers in a
     * multithreaded process broadcast the change to every thread on its thread list, which a
     * CLONE_VM child shares with the parent. */
    (void)syscall(SYS_setgroups, 0, NULL);
    if ((r->flags & EMILE_SPAWN_SETGID) && syscall(SYS_setgid, r->gid) < 0) child_fail(c, EMILE_STEP_CREDENTIALS, errno);
    if ((r->flags & EMILE_SPAWN_SETUID) && syscall(SYS_setuid, r->uid) < 0) child_fail(c, EMILE_STEP_CREDENTIALS, errno);
  }

  /* After any credential change, which clears the parent-death signal. A set-user-ID,
   * set-group-ID or file-capability program clears it again at exec. */
  if (r->parent_death_signal != 0) {
    if (prctl(PR_SET_PDEATHSIG, r->parent_death_signal) < 0) child_fail(c, EMILE_STEP_PARENT_DEATH, errno);
    /* Had this process died between clone and prctl, the signal would never come: the child now
     * belongs to another parent. */
    if (getppid() != c->parent) child_fail(c, EMILE_STEP_PARENT_DEATH, ESRCH);
  }

  sigset_t none;
  sigemptyset(&none);
  if (sigprocmask(SIG_SETMASK, &none, NULL) < 0) child_fail(c, EMILE_STEP_SIGNALS, errno);

  child_fail(c, EMILE_STEP_EXEC, child_exec(r));
  return 0;
}

/* The keeper: one thread for the life of the process. It creates every child, so a child's
 * PR_SET_PDEATHSIG fires only when the process dies; and it reaps every child handed to it, the
 * moment that child exits, whether or not any emile runtime still runs. It waits in epoll on an
 * eventfd that announces a creation and on the pidfd of each kept child. */
#include <stdint.h>
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <sys/syscall.h>

/* 1 once the keeper runs. A start that fails releases what it made and is tried again by the next call, so a
 * passing shortage (RLIMIT_NPROC, a unit's TasksMax, memory) at the first spawn does not end spawning for the
 * life of the process. */
static int started;
static pthread_mutex_t starting = PTHREAD_MUTEX_INITIALIZER;
static char* stack;
static int epfd = -1;
static int wake = -1;

/* One creation in flight, handed over under `lock`. */
static pthread_mutex_t lock = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t answered = PTHREAD_COND_INITIALIZER;
static pthread_mutex_t callers = PTHREAD_MUTEX_INITIALIZER;
static const emile_spawn_request* pending;
static int answer_rc, answer_step, answered_flag;
static emile_child_ids answer_ids;

/* The kept children: slot i holds a pidfd and a generation; a token is (generation << 24) | i, so a
 * token kept past its child's reaping names nothing, never the slot's next child. Under `table`. */
static pthread_mutex_t table = PTHREAD_MUTEX_INITIALIZER;
typedef struct kept {
  int pidfd; /* -1: free */
  uint64_t generation;
  uint32_t backoff_ms; /* 0: watched by epoll; else out of it, re-checked at due_ms */
  int64_t due_ms;
  int wall; /* __WALL for an anchor, whose exit signal is 0; else 0 */
} kept;
static kept* slots;
static uint32_t nslots;

#define INDEX_BITS 24
#define INDEX_MASK ((UINT64_C(1) << INDEX_BITS) - 1)

/* emile's own children not yet reaped, which the adoption pass never reaps: added on the keeper thread as
 * each is created, removed wherever it is reaped. An anchor is not among them: the pass's wait, without
 * __WALL, never sees one. Under `table`. */
typedef struct own {
  pid_t pid;
  int pidfd;
} own;
static own* owns;
static uint32_t nowns, capowns;

/* Adoption: how many holders have it on, whether this process was a subreaper before, a pass asked for,
 * and the emile child the last pass stopped at (its zombie first in the kernel's order), whose reaping asks
 * for the next pass. `adopting`, `subreaper_before` and `blocked` under `table`. */
static uint32_t adopting;
static int subreaper_before;
static int pass_wanted;
static pid_t blocked;

/* Anchors not yet reaped, each of which its release may hand to the keeper. Under `table`. */
static uint32_t nanchors;

/* Under `table`: grows the kept slots to at least `want`, each new one free. 0, -ENOMEM, or -EAGAIN past the
 * tokens' index. */
static int slots_grow(uint32_t want) {
  if (want <= nslots) return 0;
  if (want > (uint32_t)INDEX_MASK) return -EAGAIN;
  uint32_t grown = nslots == 0 ? 64 : nslots;
  while (grown < want) grown *= 2;
  if (grown > (uint32_t)INDEX_MASK) grown = (uint32_t)INDEX_MASK;
  kept* more = realloc(slots, sizeof(kept) * grown);
  if (more == NULL) return -ENOMEM;
  for (uint32_t k = nslots; k < grown; k++) more[k] = (kept){.pidfd = -1, .generation = 1};
  slots = more;
  nslots = grown;
  return 0;
}

/* Room, before a child exists, in emile's record of its own children and among the kept slots for the child
 * and its anchor: every kept slot holds an unreaped child or anchor of emile's, so the child is never
 * unrecorded and its release's hand-off to the keeper finds a slot. 0 or a negated errno. */
static int own_reserve(void) {
  pthread_mutex_lock(&table);
  int rc = 0;
  if (nowns == capowns) {
    uint32_t grown = capowns == 0 ? 64 : capowns * 2;
    own* more = realloc(owns, sizeof(own) * grown);
    if (more == NULL) rc = -ENOMEM;
    else owns = more, capowns = grown;
  }
  if (rc == 0) rc = slots_grow(nowns + nanchors + 2);
  pthread_mutex_unlock(&table);
  return rc;
}

static void own_add(pid_t pid, int pidfd, int anchored) {
  pthread_mutex_lock(&table);
  owns[nowns++] = (own){pid, pidfd};
  if (anchored) nanchors++;
  pthread_mutex_unlock(&table);
}

static int own_has(pid_t pid) {
  for (uint32_t i = 0; i < nowns; i++)
    if (owns[i].pid == pid) return 1;
  return 0;
}

void emile_child_adopted(void) {
  __atomic_store_n(&pass_wanted, 1, __ATOMIC_RELEASE);
  if (wake >= 0) {
    uint64_t one = 1;
    ssize_t n = write(wake, &one, sizeof one);
    (void)n;
  }
}

/* Under `table`: forgets a reaped child by its pidfd, which every caller still holds open, so no other child
 * can hold that number (a pid can be another's once the child is reaped); a pass that stopped at it is asked
 * for again. */
static void own_remove(int pidfd) {
  for (uint32_t i = 0; i < nowns; i++) {
    if (owns[i].pidfd != pidfd) continue;
    pid_t gone = owns[i].pid;
    owns[i] = owns[--nowns];
    if (adopting > 0 && blocked == gone) {
      blocked = 0;
      emile_child_adopted();
    }
    return;
  }
}

static void own_reaped(int pidfd) {
  pthread_mutex_lock(&table);
  own_remove(pidfd);
  pthread_mutex_unlock(&table);
}

/* On the keeper thread, so no child is being created meanwhile: reaps each exited child of this process
 * that emile did not create, in the kernel's order, stopping at the first that emile did (its reaping asks
 * for the next pass). A wait without __WALL: anchors are never seen. */
static void adopt_pass(void) {
  pthread_mutex_lock(&table);
  blocked = 0;
  while (adopting > 0) {
    siginfo_t peek;
    memset(&peek, 0, sizeof peek);
    if (waitid(P_ALL, 0, &peek, WEXITED | WNOHANG | WNOWAIT) != 0 || peek.si_pid == 0) break;
    if (own_has(peek.si_pid)) {
      blocked = peek.si_pid;
      break;
    }
    siginfo_t reaped;
    memset(&reaped, 0, sizeof reaped);
    (void)waitid(P_PID, (id_t)peek.si_pid, &reaped, WEXITED | WNOHANG);
  }
  pthread_mutex_unlock(&table);
}

/* Whether a CLONE_VM child's writes reach this process, probed once as libuv probes it
 * (src/unix/process.c:500-510): QEMU user mode and WSL1 run such a child on a copy. */
static int vm_shared;
static volatile int probed;

static int own_reserve(void);
static void own_add(pid_t pid, int pidfd, int anchored);

static void create(const emile_spawn_request* r) {
  int anchored = (r->flags & EMILE_SPAWN_GROUP) && (r->flags & EMILE_SPAWN_ANCHOR);
  /* Where a CLONE_VM child runs on a copy (QEMU user mode), clone takes no exit signal but SIGCHLD and no
   * CLONE_PARENT for a child that does not share memory: the anchor cannot be made, and is refused before
   * any child exists. */
  if (anchored && !vm_shared) {
    answer_rc = -ENOTSUP;
    return;
  }
  int reserved = own_reserve();
  if (reserved != 0) {
    answer_rc = reserved;
    return;
  }
  int* scratch = r->nfds > 0 ? malloc(sizeof(int) * (size_t)r->nfds) : NULL;
  if (r->nfds > 0 && scratch == NULL) {
    answer_rc = -ENOMEM;
    return;
  }
  int report[2];
  if (pipe2(report, O_CLOEXEC) < 0) {
    answer_rc = -errno;
    free(scratch);
    return;
  }
  child_context c = {r, scratch, getpid(), report[1]};
  int pidfd = -1;
  /* A child that leaves an anchor is created with exit signal 0, which its anchor takes (CLONE_PARENT);
   * the child's own becomes SIGCHLD again when it executes its program (fs/exec.c, de_thread). Until
   * then it too is seen only by a wait with __WALL. */
  int flags = (vm_shared ? CLONE_VM : 0) | CLONE_VFORK | CLONE_PIDFD | (anchored ? 0 : SIGCHLD);
  pid_t pid = clone(child_main, stack + CHILD_STACK, flags, &c, &pidfd);
  int saved = errno;
  close(report[1]);
  free(scratch);
  if (pid < 0) {
    close(report[0]);
    answer_rc = -saved;
    return;
  }
  /* Read to the end: exec closes the child's write end, and the anchor's copy closed when it exited. */
  int error = 0;
  pid_t anchor_pid = -1;
  for (;;) {
    report_record rec;
    ssize_t n = read(report[0], &rec, sizeof rec);
    if (n < 0 && errno == EINTR) continue;
    if (n != (ssize_t)sizeof rec) break;
    if (rec.kind == REPORT_ANCHOR) anchor_pid = rec.value;
    else {
      error = rec.value != 0 ? rec.value : EIO;
      answer_step = rec.step;
    }
  }
  close(report[0]);
  siginfo_t info;
  if (pidfd < 0) {
    /* A kernel before 5.2 ignores CLONE_PIDFD: a child with no pidfd cannot be waited on safely. */
    kill(pid, SIGKILL);
    (void)waitid(P_PID, (id_t)pid, &info, WEXITED | __WALL);
    if (anchor_pid > 0) (void)waitid(P_PID, (id_t)anchor_pid, &info, WEXITED | __WALL);
    answer_rc = -ENOSYS;
    return;
  }
  if (error == 0 && anchored && anchor_pid <= 0) error = EIO; /* cannot happen: the child reports or fails */
  int anchor = -1;
  if (error == 0 && anchor_pid > 0) {
    /* The anchor is this process's unreaped child, and only a wait with __WALL could take it, so its pid
     * names it until emile reaps it. */
    anchor = (int)syscall(SYS_pidfd_open, anchor_pid, 0);
    if (anchor < 0) {
      error = errno;
      syscall(SYS_pidfd_send_signal, pidfd, SIGKILL, NULL, 0);
    }
  }
  if (error != 0) {
    /* The child stopped before its program ran, or its anchor could not be named; it is reaped here, and
     * so is the anchor. */
    (void)waitid(P_PIDFD, (id_t)pidfd, &info, WEXITED | __WALL);
    close(pidfd);
    if (anchor_pid > 0) (void)waitid(P_PID, (id_t)anchor_pid, &info, WEXITED | __WALL);
    answer_rc = -error;
    return;
  }
  answer_rc = 0;
  answer_ids = (emile_child_ids){pid, pidfd, anchored ? anchor_pid : -1, anchor, 0};
  /* Recorded on the keeper thread, where the adoption pass runs, so no pass sees this child unrecorded. */
  own_add(pid, pidfd, anchor >= 0);
}

static uint32_t waiting; /* slots out of epoll, awaiting a re-check */

static int64_t now_ms(void) {
  struct timespec t;
  clock_gettime(CLOCK_MONOTONIC, &t);
  return (int64_t)t.tv_sec * 1000 + t.tv_nsec / 1000000;
}

/* Under the table lock: reaps slot i's child if it has exited and frees the slot. ECHILD means another
 * reaper took it (this process ignores SIGCHLD, sets SA_NOCLDWAIT, or another wait ran): the child is
 * gone, and the slot is freed, or its readable pidfd would wake the keeper forever. A readable pidfd
 * with no child to reap yet (a tracer holds the child's exit until it waits) leaves epoll and is
 * re-checked after 1 ms, doubling to 100 ms, so the keeper does not wake for it in a loop. */
static void reap_slot(uint32_t i) {
  siginfo_t info;
  memset(&info, 0, sizeof info);
  int rc = waitid(P_PIDFD, (id_t)slots[i].pidfd, &info, WEXITED | WNOHANG | slots[i].wall);
  if ((rc == 0 && info.si_pid != 0) || (rc < 0 && errno == ECHILD)) {
    own_remove(slots[i].pidfd);
    if (slots[i].wall) nanchors--;
    if (slots[i].backoff_ms == 0) epoll_ctl(epfd, EPOLL_CTL_DEL, slots[i].pidfd, NULL);
    else waiting--;
    close(slots[i].pidfd);
    slots[i].pidfd = -1;
    slots[i].generation++;
    slots[i].backoff_ms = 0;
    return;
  }
  if (slots[i].backoff_ms == 0) {
    epoll_ctl(epfd, EPOLL_CTL_DEL, slots[i].pidfd, NULL);
    waiting++;
    slots[i].backoff_ms = 1;
  } else if (slots[i].backoff_ms < 100) {
    slots[i].backoff_ms = slots[i].backoff_ms * 2 > 100 ? 100 : slots[i].backoff_ms * 2;
  }
  slots[i].due_ms = now_ms() + slots[i].backoff_ms;
}

/* Reaps the kept child `token` names if it has exited; frees its slot. */
static void reap(uint64_t token) {
  pthread_mutex_lock(&table);
  uint32_t i = (uint32_t)(token & INDEX_MASK);
  if (i < nslots && slots[i].pidfd >= 0 && slots[i].generation == (token >> INDEX_BITS)) reap_slot(i);
  pthread_mutex_unlock(&table);
}

/* Re-checks each child out of epoll whose re-check is due; the wait in ms until the next, or -1. */
static int recheck(void) {
  pthread_mutex_lock(&table);
  int64_t next = -1;
  if (waiting > 0) {
    int64_t now = now_ms();
    for (uint32_t i = 0; i < nslots; i++) {
      if (slots[i].pidfd < 0 || slots[i].backoff_ms == 0) continue;
      if (slots[i].due_ms <= now) reap_slot(i);
      if (slots[i].pidfd >= 0 && slots[i].backoff_ms != 0) {
        int64_t wait = slots[i].due_ms > now ? slots[i].due_ms - now : 0;
        if (next < 0 || wait < next) next = wait;
      }
    }
  }
  pthread_mutex_unlock(&table);
  return (int)next;
}

static void* keeper(void* unused) {
  (void)unused;
  struct epoll_event events[32];
  int timeout = -1;
  for (;;) {
    int n = epoll_wait(epfd, events, 32, timeout);
    for (int k = 0; k < n; k++) {
      if (events[k].data.u64 == 0) {
        uint64_t count;
        (void)read(wake, &count, sizeof count);
        pthread_mutex_lock(&lock);
        if (pending != NULL) {
          create(pending);
          pending = NULL;
          answered_flag = 1;
          pthread_cond_signal(&answered);
        }
        pthread_mutex_unlock(&lock);
        if (__atomic_exchange_n(&pass_wanted, 0, __ATOMIC_ACQ_REL)) adopt_pass();
      } else {
        reap(events[k].data.u64);
      }
    }
    timeout = recheck();
  }
  return NULL;
}

static int probe_child(void* unused) {
  (void)unused;
  probed = 1;
  _exit(0);
}

/* The keeper's start, with every signal blocked on the calling thread; 0 or an errno. */
static int start_blocked(void) {
  /* waitid(P_PIDFD) is Linux 5.4: on an older kernel a child could be created that nothing could
   * reap. An invalid pidfd gives EBADF where P_PIDFD is known, EINVAL where it is not. */
  siginfo_t si;
  if (!(waitid(P_PIDFD, (id_t)INT_MAX, &si, WEXITED | WNOHANG) < 0 && errno == EBADF)) return ENOSYS;
  stack = mmap(NULL, CHILD_STACK, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS | MAP_STACK, -1, 0);
  if (stack == MAP_FAILED) {
    stack = NULL;
    return errno;
  }
  anchor_stack = mmap(NULL, ANCHOR_STACK, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS | MAP_STACK, -1, 0);
  if (anchor_stack == MAP_FAILED) {
    anchor_stack = NULL;
    return errno;
  }
  pid_t probe = clone(probe_child, stack + CHILD_STACK, CLONE_VM | CLONE_VFORK | SIGCHLD, NULL);
  if (probe < 0) return errno; /* every creation clones as the probe does: none could be made now */
  (void)waitpid(probe, NULL, 0);
  vm_shared = probed;
  epfd = epoll_create1(EPOLL_CLOEXEC);
  wake = eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK);
  if (epfd < 0 || wake < 0) return errno;
  struct epoll_event announce = {.events = EPOLLIN, .data.u64 = 0};
  if (epoll_ctl(epfd, EPOLL_CTL_ADD, wake, &announce) < 0) return errno;
  pthread_attr_t attr;
  pthread_attr_init(&attr);
  pthread_attr_setdetachstate(&attr, PTHREAD_CREATE_DETACHED);
  pthread_t thread;
  int rc = pthread_create(&thread, &attr, keeper, NULL);
  pthread_attr_destroy(&attr);
  return rc;
}

/* Releases what a failed start made, so the next call starts afresh. */
static void unstart(void) {
  if (stack != NULL) munmap(stack, CHILD_STACK);
  if (anchor_stack != NULL) munmap(anchor_stack, ANCHOR_STACK);
  stack = anchor_stack = NULL;
  if (epfd >= 0) close(epfd);
  if (wake >= 0) close(wake);
  epfd = wake = -1;
}

/* Starts the keeper unless it runs: 0, or the errno that stopped this start. */
static int ensure_started(void) {
  if (__atomic_load_n(&started, __ATOMIC_ACQUIRE)) return 0;
  pthread_mutex_lock(&starting);
  int rc = 0;
  if (!started) {
    /* The keeper, the probe child and every child the keeper creates start with all signals blocked:
     * no handler of this process can run on a child's borrowed memory before exec resets the mask. */
    sigset_t all, previous;
    sigfillset(&all);
    pthread_sigmask(SIG_SETMASK, &all, &previous);
    rc = start_blocked();
    pthread_sigmask(SIG_SETMASK, &previous, NULL);
    if (rc == 0) __atomic_store_n(&started, 1, __ATOMIC_RELEASE);
    else unstart();
  }
  pthread_mutex_unlock(&starting);
  return rc;
}

int emile_spawn(const emile_spawn_request* request, emile_child_ids* ids) {
  int failed = ensure_started();
  if (failed != 0) {
    ids->step = EMILE_STEP_CREATE;
    return -failed;
  }
  pthread_mutex_lock(&callers); /* one creation in flight */
  pthread_mutex_lock(&lock);
  pending = request;
  answered_flag = 0;
  /* Until the child reports a step of its own, a failure is the process's creation: clone itself. */
  answer_step = EMILE_STEP_CREATE;
  uint64_t one = 1;
  (void)write(wake, &one, sizeof one);
  while (!answered_flag) pthread_cond_wait(&answered, &lock);
  int rc = answer_rc;
  if (rc == 0) *ids = answer_ids;
  ids->step = rc == 0 ? 0 : answer_step;
  pthread_mutex_unlock(&lock);
  pthread_mutex_unlock(&callers);
  return rc;
}

static int64_t keep(int pidfd, int wall) {
  int failed = ensure_started();
  if (failed != 0) return -failed;
  pthread_mutex_lock(&table);
  uint32_t i = 0;
  while (i < nslots && slots[i].pidfd >= 0) i++;
  if (i == nslots) {
    /* Only for a pidfd emile did not create: its own children's and anchors' slots were reserved when each
     * was created. */
    int grown = slots_grow(nslots + 1);
    if (grown != 0) {
      pthread_mutex_unlock(&table);
      return grown;
    }
  }
  uint64_t token = (slots[i].generation << INDEX_BITS) | i;
  slots[i].pidfd = pidfd;
  slots[i].backoff_ms = 0;
  slots[i].wall = wall;
  /* Level-triggered: a child that exited before this registration is reaped at the next wait. */
  struct epoll_event exited = {.events = EPOLLIN, .data.u64 = token};
  if (epoll_ctl(epfd, EPOLL_CTL_ADD, pidfd, &exited) < 0) {
    /* The keeper's epoll did not take it (its memory, or the user's epoll watches, spent): the child is
     * re-checked on the keeper's timer instead, 1 ms doubling to 100 ms, as one a tracer holds is, and the
     * keeper is woken to count it among its re-checks. */
    slots[i].backoff_ms = 1;
    slots[i].due_ms = now_ms() + 1;
    waiting++;
    pthread_mutex_unlock(&table);
    uint64_t one = 1;
    ssize_t n = write(wake, &one, sizeof one);
    (void)n;
    return (int64_t)token;
  }
  pthread_mutex_unlock(&table);
  return (int64_t)token;
}

int64_t emile_child_keep(int pidfd) { return keep(pidfd, 0); }

int emile_child_adopt(int on) {
  int failed = ensure_started();
  if (failed != 0) return -failed;
  pthread_mutex_lock(&table);
  int rc = 0;
  if (on) {
    if (adopting == 0) {
      int before = 0;
      if (prctl(PR_GET_CHILD_SUBREAPER, &before) != 0 || prctl(PR_SET_CHILD_SUBREAPER, 1) != 0) rc = -errno;
      else subreaper_before = before;
    }
    if (rc == 0) adopting++;
  } else if (adopting > 0 && --adopting == 0) {
    blocked = 0;
    if (!subreaper_before) (void)prctl(PR_SET_CHILD_SUBREAPER, 0);
  }
  pthread_mutex_unlock(&table);
  /* The first pass reaps what was adopted before. */
  if (rc == 0 && on) emile_child_adopted();
  return rc;
}

int emile_child_signal(int64_t token, int sig) {
  pthread_mutex_lock(&table);
  uint64_t t = (uint64_t)token;
  uint32_t i = (uint32_t)(t & INDEX_MASK);
  int rc = -ESRCH;
  /* Signalled under the table lock: the keeper cannot reap and close this pidfd mid-call. */
  if (i < nslots && slots[i].pidfd >= 0 && slots[i].generation == (t >> INDEX_BITS))
    rc = syscall(SYS_pidfd_send_signal, slots[i].pidfd, sig, NULL, 0) == 0 ? 0 : -errno;
  pthread_mutex_unlock(&table);
  return rc;
}

#define EMILE_PIDFD_SIGNAL_PROCESS_GROUP (1U << 2) /* include/uapi/linux/pidfd.h, Linux 6.9 */

int emile_child_group_by_pidfd(void) {
  static int known = -1; /* -1 until asked; the answer is the same on every thread */
  int k = __atomic_load_n(&known, __ATOMIC_RELAXED);
  if (k < 0) {
    /* The flags are checked before the descriptor (kernel/signal.c, pidfd_send_signal): before 6.9 any
     * flag gives EINVAL; from 6.9 a known one passes, and descriptor -1 gives EBADF. */
    k = syscall(SYS_pidfd_send_signal, -1, 0, NULL, EMILE_PIDFD_SIGNAL_PROCESS_GROUP) < 0 && errno == EBADF;
    __atomic_store_n(&known, k, __ATOMIC_RELAXED);
  }
  return k;
}

int emile_child_signal_group(int pidfd, int sig) {
  /* The group the pidfd's own struct pid leads (kernel/signal.c, __kill_pgrp_info): members still in it
   * are reached after the leader is reaped, by anyone, and a new group that takes the number is not.
   * ESRCH: no process is left in the group. */
  return syscall(SYS_pidfd_send_signal, pidfd, sig, NULL, EMILE_PIDFD_SIGNAL_PROCESS_GROUP) == 0 ? 0 : -errno;
}

/* 1 while the child `fd` names is this process's and unreaped (running, or a zombie), 0 once it is reaped,
 * or a negated errno. With __WALL, so an anchor (exit signal 0) is seen. */
static int unreaped(int fd) {
  siginfo_t info;
  memset(&info, 0, sizeof info);
  if (waitid(P_PIDFD, (id_t)fd, &info, WEXITED | WNOHANG | WNOWAIT | __WALL) == 0) return 1;
  return errno == ECHILD ? 0 : -errno;
}

/* 1 while a group's number is the group's: its anchor or its leader is unreaped, so a task is attached to
 * the group's struct pid (kernel/pid.c, __change_pid); 0 once neither is; or a negated errno. */
static int number_held(int anchor, int pidfd) {
  int a = anchor >= 0 ? unreaped(anchor) : 0;
  if (a != 0) return a;
  return pidfd >= 0 ? unreaped(pidfd) : 0;
}

int emile_child_signal_group_anchored(int anchor, int pidfd, int pgid, int sig) {
  int held = number_held(anchor, pidfd);
  if (held < 0) return held;
  if (held == 0) return -ECHILD;
  return kill(-(pid_t)pgid, sig) == 0 ? 0 : -errno;
}

int emile_child_group_leads(int pidfd, int pgid) {
  siginfo_t info;
  memset(&info, 0, sizeof info);
  if (waitid(P_PIDFD, (id_t)pidfd, &info, WEXITED | WNOHANG | WNOWAIT) != 0) return errno == ECHILD ? 0 : -errno;
  if (info.si_pid != 0) return 0; /* it has ended */
  /* While the leader is unreaped its pid is its own, so getpgid(pgid) is the leader's group: asked between two
   * checks that it is unreaped. */
  pid_t group = getpgid((pid_t)pgid);
  int held = unreaped(pidfd);
  if (held != 1) return held < 0 ? held : 0;
  return group == (pid_t)pgid;
}

#define EMILE_PROC_MAGIC 0x9fa0L       /* PROC_SUPER_MAGIC, include/uapi/linux/magic.h */
#define EMILE_CGROUP1_MAGIC 0x27e0ebL  /* CGROUP_SUPER_MAGIC */
#define EMILE_CGROUP2_MAGIC 0x63677270L /* CGROUP2_SUPER_MAGIC */

/* A mountinfo line's fields, read in place and as long as the line holds them, so a long root or point is
 * never read as two fields: the mount's root within its filesystem, its mount point, and, after " - ", the
 * filesystem's type and the rest (its source and super options). 0 once parsed; -1 for a line of another
 * shape. */
static int mount_fields(char* line, char** root, char** point, char** type, char** options) {
  char* sep = strstr(line, " - ");
  if (sep == NULL) return -1;
  *sep = '\0';
  char* field[5];
  char* p = line;
  for (int i = 0; i < 5; i++) {
    if (*p == '\0' || *p == ' ') return -1;
    field[i] = p;
    while (*p != ' ' && *p != '\0') p++;
    if (*p == ' ') *p++ = '\0';
  }
  *root = field[3];
  *point = field[4];
  *type = sep + 3;
  char* end = strchr(*type, ' ');
  if (end == NULL) return -1;
  *end = '\0';
  *options = end + 1;
  return 0;
}

/* The mount point of a cgroup hierarchy (cgroup2 before a v1 one) whose topmost mount at that point is that
 * hierarchy mounted from its root ("/"), with nothing mounted below the point: every process this process's
 * cgroup namespace holds is then listed under it. A mount of a subtree over the point, or of anything over a
 * directory below it, would hide cgroups from the walk, which would read what is left as whole. 0 or -1. */
static int cgroup_mount(char* out, size_t len) {
  FILE* f = fopen("/proc/self/mountinfo", "re");
  if (f == NULL) return -1;
  char *line = NULL, *chosen = NULL;
  size_t cap = 0;
  int kind = 0, malformed = 0;
  /* The point: the first cgroup2 mount from its root, else the first v1 one. */
  while (kind != 2 && getline(&line, &cap, f) != -1) {
    char *root, *point, *type, *options;
    if (mount_fields(line, &root, &point, &type, &options) != 0) {
      malformed = 1;
      break;
    }
    if (strcmp(root, "/") != 0) continue;
    int k = strcmp(type, "cgroup2") == 0 ? 2 : strcmp(type, "cgroup") == 0 ? 1 : 0;
    if (k <= kind) continue;
    free(chosen);
    chosen = strdup(point);
    if (chosen == NULL) break;
    kind = k;
  }
  /* Entries are in mount order, so the last at the point is the topmost; any entry below the point covers a
   * part of the hierarchy. A line this cannot read could be either, so the hierarchy is not read as whole. */
  int top = 0, below = 0;
  if (!malformed && chosen != NULL) {
    rewind(f);
    size_t n = strlen(chosen);
    while (getline(&line, &cap, f) != -1) {
      char *root, *point, *type, *options;
      if (mount_fields(line, &root, &point, &type, &options) != 0) {
        malformed = 1;
        break;
      }
      if (strcmp(point, chosen) == 0)
        top = strcmp(root, "/") == 0 && strcmp(type, kind == 2 ? "cgroup2" : "cgroup") == 0;
      else if (strncmp(point, chosen, n) == 0 && point[n] == '/')
        below = 1;
    }
  }
  free(line);
  fclose(f);
  struct statfs s;
  int rc = -1;
  if (chosen != NULL && !malformed && top && !below && strlen(chosen) < len && statfs(chosen, &s) == 0 &&
      s.f_type == (kind == 2 ? EMILE_CGROUP2_MAGIC : EMILE_CGROUP1_MAGIC)) {
    snprintf(out, len, "%s", chosen);
    rc = 0;
  }
  free(chosen);
  return rc;
}

/* Counts one listed process if its group is `pgid`. 0, or -1 where its group cannot be read (an LSM refuses
 * getpgid): the count would not be whole. */
static int count_listed(long pid, int pgid, int anchor_pid, int* count) {
  if (pid <= 0 || pid == anchor_pid) return 0; /* 0: a process outside this pid namespace */
  pid_t group = getpgid((pid_t)pid);
  if (group < 0) return errno == ESRCH ? 0 : -1; /* ESRCH: it ended since the listing */
  if (group == pgid) (*count)++;
  return 0;
}

/* The processes one cgroup.procs lists; 0, or -1 where the list cannot be read whole. */
static int count_procs(int fd, int pgid, int anchor_pid, int* count) {
  char buf[4096];
  size_t have = 0;
  for (;;) {
    ssize_t n = read(fd, buf + have, sizeof buf - 1 - have);
    if (n < 0 && errno == EINTR) continue;
    /* EOPNOTSUPP: a threaded cgroup, whose processes its threaded domain lists; ENODEV: removed meanwhile. */
    if (n < 0) return errno == EOPNOTSUPP || errno == ENODEV ? 0 : -1;
    if (n == 0) break;
    have += (size_t)n;
    buf[have] = '\0';
    char* p = buf;
    char* nl;
    while ((nl = strchr(p, '\n')) != NULL) {
      *nl = '\0';
      if (count_listed(strtol(p, NULL, 10), pgid, anchor_pid, count) != 0) return -1;
      p = nl + 1;
    }
    have = strlen(p);
    memmove(buf, p, have);
  }
  buf[have] = '\0';
  return have > 0 ? count_listed(strtol(buf, NULL, 10), pgid, anchor_pid, count) : 0;
}

/* Walks the cgroup directory `dir` (taken) and those below it; 0, -1 where any part cannot be read, or -2 once
 * `deadline` (CLOCK_MONOTONIC ms) has passed, checked as each directory is entered, so the walk stops within
 * one cgroup's list of it. A cgroup removed during the walk has nothing left to list. */
static int cgroup_walk(int dir, int pgid, int anchor_pid, int* count, int64_t deadline) {
  if (now_ms() >= deadline) {
    close(dir);
    return -2;
  }
  int procs = openat(dir, "cgroup.procs", O_RDONLY | O_CLOEXEC);
  if (procs < 0 && errno != ENOENT && errno != ENODEV) {
    close(dir);
    return -1;
  }
  if (procs >= 0) {
    int rc = count_procs(procs, pgid, anchor_pid, count);
    close(procs);
    if (rc != 0) {
      close(dir);
      return -1;
    }
  }
  DIR* d = fdopendir(dir);
  if (d == NULL) {
    close(dir);
    return -1;
  }
  int rc = 0;
  for (;;) {
    errno = 0;
    struct dirent* e = readdir(d);
    if (e == NULL) {
      if (errno != 0 && errno != ENOENT && errno != ENODEV) rc = -1;
      break;
    }
    if (e->d_type != DT_DIR || strcmp(e->d_name, ".") == 0 || strcmp(e->d_name, "..") == 0) continue;
    int sub = openat(dirfd(d), e->d_name, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (sub < 0) {
      if (errno == ENOENT || errno == ENODEV) continue;
      rc = -1;
      break;
    }
    int walked = cgroup_walk(sub, pgid, anchor_pid, count, deadline);
    if (walked != 0) {
      rc = walked;
      break;
    }
  }
  closedir(d);
  return rc;
}

/* The count from the cgroup hierarchy: 0 with *count set, -1 where it cannot be made whole, -2 past `deadline`. */
static int cgroup_count(int pgid, int anchor_pid, int* count, int64_t deadline) {
  char point[PATH_MAX];
  if (cgroup_mount(point, sizeof point) != 0) return -1;
  int dir = open(point, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
  if (dir < 0) return -1;
  *count = 0;
  return cgroup_walk(dir, pgid, anchor_pid, count, deadline);
}

/* Whether /proc names every process of this pid namespace to this process: it is this namespace's
 * (/proc/self is this process), the topmost mount at /proc is proc (statfs, and the last mountinfo entry
 * there), and it hides none (hidepid unset, 0 or off). Under any other hidepid it is not trusted, whatever
 * this process holds: an LSM decides after the capability that hidepid asks for (kernel/ptrace.c,
 * __ptrace_may_access), and what it hides cannot be told from what is shown. */
static int proc_complete(void) {
  char self[32];
  ssize_t n = readlink("/proc/self", self, sizeof self - 1);
  if (n <= 0) return 0;
  self[n] = '\0';
  if (atoi(self) != getpid()) return 0;
  struct statfs s;
  if (statfs("/proc", &s) != 0 || s.f_type != EMILE_PROC_MAGIC) return 0;
  FILE* f = fopen("/proc/self/mountinfo", "re");
  if (f == NULL) return 0;
  /* hidepid is shown as a number (Linux 5.4) or a name (5.8): 0 and off hide nothing. */
  int whole = 0;
  char* line = NULL;
  size_t cap = 0;
  while (getline(&line, &cap, f) != -1) {
    char *root, *point, *type, *options;
    /* A line this cannot read could be a mount over /proc. */
    if (mount_fields(line, &root, &point, &type, &options) != 0) {
      whole = 0;
      break;
    }
    if (strcmp(point, "/proc") != 0) continue;
    char* opt = strcmp(type, "proc") == 0 ? strstr(options, "hidepid=") : NULL;
    if (strcmp(type, "proc") != 0) whole = 0;
    else if (opt == NULL) whole = 1;
    else whole = strncmp(opt + 8, "0", 1) == 0 || strncmp(opt + 8, "off", 3) == 0;
  }
  free(line);
  fclose(f);
  return whole;
}

/* The count from /proc, zombies included: 0 with *count set, -1 where /proc does not show every process or a
 * process's record cannot be read for any reason but its ending, -2 past `deadline`. */
static int proc_count(int pgid, int anchor_pid, int* count, int64_t deadline) {
  if (!proc_complete()) return -1;
  DIR* d = opendir("/proc");
  if (d == NULL) return -1;
  int rc = 0;
  *count = 0;
  struct dirent* e;
  while ((e = readdir(d)) != NULL) {
    if (now_ms() >= deadline) {
      rc = -2;
      break;
    }
    char* end;
    long pid = strtol(e->d_name, &end, 10);
    if (*end != '\0' || pid <= 0 || pid == anchor_pid) continue;
    char path[64];
    snprintf(path, sizeof path, "%s/stat", e->d_name);
    int fd = openat(dirfd(d), path, O_RDONLY | O_CLOEXEC);
    if (fd < 0) {
      if (errno == ENOENT || errno == ESRCH) continue; /* ended since the listing */
      rc = -1;
      break;
    }
    char buf[512];
    ssize_t n = read(fd, buf, sizeof buf - 1);
    int read_errno = errno;
    close(fd);
    if (n < 0 && read_errno != ESRCH) {
      rc = -1;
      break;
    }
    if (n <= 0) continue; /* ended between the open and the read */
    buf[n] = '\0';
    /* "pid (comm) state ppid pgrp ...": comm may hold ')' and spaces, so the fields follow the last ')'. */
    char* close_paren = strrchr(buf, ')');
    char state;
    int ppid, group;
    if (close_paren == NULL || sscanf(close_paren + 1, " %c %d %d", &state, &ppid, &group) != 3) {
      rc = -1;
      break;
    }
    if (group == pgid) (*count)++;
  }
  closedir(d);
  return rc;
}

int emile_child_group_members(int pgid, int anchor, int pidfd, int anchor_pid, int64_t budget_ms) {
  int held = number_held(anchor, pidfd);
  if (held <= 0) return held < 0 ? held : -ECHILD;
  int64_t deadline = budget_ms < 0 ? INT64_MAX : now_ms() + budget_ms;
  int count = 0;
  int rc = cgroup_count(pgid, anchor_pid, &count, deadline);
  if (rc == -1) rc = proc_count(pgid, anchor_pid, &count, deadline);
  if (rc == -2) return -ETIMEDOUT;
  if (rc != 0) return -EACCES;
  /* Still held once counted, so held throughout: a reaping is never undone, and while either is unreaped
   * no other group can take the number. */
  held = number_held(anchor, pidfd);
  if (held <= 0) return held < 0 ? held : -ECHILD;
  return count;
}

int emile_child_release_anchor(int anchor) {
  siginfo_t info;
  memset(&info, 0, sizeof info);
  /* The anchor exited at its creation. A tracer that follows the child's clones holds its exit until it
   * waits; the keeper then reaps it, so the release never waits on a tracer. */
  if (waitid(P_PIDFD, (id_t)anchor, &info, WEXITED | WNOHANG | __WALL) == 0 && info.si_pid == 0) {
    /* Its slot was reserved at its creation, and the keeper runs: the hand-off cannot fail. */
    (void)keep(anchor, __WALL);
    return 0;
  }
  int rc = info.si_pid != 0 || errno == ECHILD ? 0 : -errno;
  close(anchor);
  pthread_mutex_lock(&table);
  if (rc == 0 && nanchors > 0) nanchors--;
  pthread_mutex_unlock(&table);
  return rc;
}

int emile_child_reap(int pidfd) {
  siginfo_t info;
  memset(&info, 0, sizeof info);
  if (waitid(P_PIDFD, (id_t)pidfd, &info, WEXITED | WNOHANG) == 0) {
    if (info.si_pid == 0) return -EAGAIN; /* still running, or a tracer holds its exit */
    own_reaped(pidfd);
    return 0;
  }
  if (errno != ECHILD) return -errno;
  own_reaped(pidfd); /* another reaper took it */
  return 0;
}

/* The kernel's record of a child's exit, kept for a pidfd after the child is reaped, whoever reaped it
 * (Linux 6.15: fs/pidfs.c, pidfs_exit, recorded in release_task, kernel/exit.c), read with
 * PIDFD_GET_INFO. Its first published layout (64 bytes) is defined here, so the build needs no particular
 * kernel or glibc header; the kernel takes any size from that one up (fs/pidfs.c, extensible_ioctl_valid). */
typedef struct emile_pidfd_info {
  uint64_t mask, cgroupid;
  uint32_t pid, tgid, ppid, ruid, rgid, euid, egid, suid, sgid, fsuid, fsgid;
  int32_t exit_code;
} emile_pidfd_info;
_Static_assert(sizeof(emile_pidfd_info) == 64, "PIDFD_INFO_SIZE_VER0");
#define EMILE_PIDFD_INFO_EXIT (UINT64_C(1) << 3)
#define EMILE_PIDFD_GET_INFO _IOWR(0xFF, 11, emile_pidfd_info)

int emile_child_status(int pidfd, int* wstatus) {
  siginfo_t info;
  memset(&info, 0, sizeof info);
  /* Reaped as it is read: nothing names the child by its number afterwards (an Own child's group is
   * named through the pidfd, or kept by its anchor). */
  if (waitid(P_PIDFD, (id_t)pidfd, &info, WEXITED | WNOHANG) == 0) {
    if (info.si_pid == 0) return 0;
    own_reaped(pidfd);
    *wstatus = info.si_code == CLD_EXITED ? (info.si_status & 0xff) << 8
                                          : (info.si_status & 0x7f) | (info.si_code == CLD_DUMPED ? 0x80 : 0);
    return 1;
  }
  if (errno != ECHILD) return -errno;
  own_reaped(pidfd); /* another reaper took it */
  emile_pidfd_info pi;
  memset(&pi, 0, sizeof pi);
  pi.mask = EMILE_PIDFD_INFO_EXIT;
  if (ioctl(pidfd, EMILE_PIDFD_GET_INFO, &pi) == 0) {
    if (pi.mask & EMILE_PIDFD_INFO_EXIT) {
      *wstatus = pi.exit_code;
      return 1;
    }
    return 0; /* reaped elsewhere, its exit not yet recorded: read again */
  }
  /* ENOTTY or EINVAL: no PIDFD_GET_INFO (before 6.13); ESRCH: no exit record for a reaped child (6.13, 6.14). */
  return -ECHILD;
}

/* Sends `sig` to the managed child `pidfd` names alone, which a reused pid cannot be: 0 or a negated errno. */
int emile_child_pidfd_signal(int pidfd, int sig) {
  return syscall(SYS_pidfd_send_signal, pidfd, sig, NULL, 0) == 0 ? 0 : -errno;
}
