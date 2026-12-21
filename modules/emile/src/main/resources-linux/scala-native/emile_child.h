/* Linux child creation for emile: a child placed in its own process group or session, sent a
 * chosen signal when this process dies, and named by a pidfd from the moment it exists. */
#ifndef EMILE_CHILD_H
#define EMILE_CHILD_H

#ifdef __cplusplus
extern "C" {
#endif

enum {
  EMILE_SPAWN_GROUP = 1 << 0,   /* the child leads a new process group (setpgid(0, 0)) */
  EMILE_SPAWN_SESSION = 1 << 1, /* the child leads a new session (setsid()); excludes GROUP */
  EMILE_SPAWN_SETUID = 1 << 2,
  EMILE_SPAWN_SETGID = 1 << 3,
  /* With GROUP: the group's anchor, a zombie child of this process left in the group before the child's
   * program runs, so the group's number stays the group's until emile_child_release_anchor. For a kernel
   * that cannot signal a group through its leader's pidfd (before Linux 6.9). Refused with -ENOTSUP where a
   * child's clone runs on a copy of this process (QEMU user mode), which cannot make one. */
  EMILE_SPAWN_ANCHOR = 1 << 4
};

typedef struct emile_spawn_request {
  const char* file;       /* resolved through PATH when it holds no '/' */
  char* const* argv;      /* NULL-terminated; argv[0] is what the child sees as its name */
  char* const* envp;      /* NULL-terminated */
  const char* cwd;        /* NULL: inherit */
  const int* fds;         /* child descriptor i takes fds[i]; -1 for 0..2 means /dev/null */
  int nfds;
  int flags;
  int parent_death_signal; /* 0: none */
  unsigned uid, gid;
} emile_spawn_request;

/* The step of a child's creation that failed, in the order they are taken: creating the process,
 * then the child's own steps. */
enum {
  EMILE_STEP_CREATE = 1,        /* creating the process: the keeper's start, or clone itself */
  EMILE_STEP_SESSION = 2,       /* setsid */
  EMILE_STEP_GROUP = 3,         /* setpgid */
  EMILE_STEP_ANCHOR = 4,        /* the group's anchor */
  EMILE_STEP_DESCRIPTORS = 5,   /* placing the child's descriptors, /dev/null included */
  EMILE_STEP_DIRECTORY = 6,     /* chdir to the working directory */
  EMILE_STEP_CREDENTIALS = 7,   /* setgid, setuid */
  EMILE_STEP_PARENT_DEATH = 8,  /* the parent-death signal, and this process still its parent */
  EMILE_STEP_SIGNALS = 9,       /* the signal handlers and mask */
  EMILE_STEP_EXEC = 10          /* the program */
};

/* What a creation returns: the child, and the anchor of its group where one was asked for; where it
 * failed, the step that failed. */
typedef struct emile_child_ids {
  int pid;
  int pidfd;      /* close-on-exec */
  int anchor_pid; /* -1 without EMILE_SPAWN_ANCHOR */
  int anchor;     /* the anchor's pidfd, close-on-exec; -1 without EMILE_SPAWN_ANCHOR */
  int step;       /* on failure, an EMILE_STEP_*; on success 0 */
} emile_child_ids;

#include <stdint.h>

/* Creates the child on emile's keeper thread, which lives as long as the process, and returns
 * once the child has executed its program or failed to. 0 with *ids set, or a negated errno with
 * ids->step set (every other field unspecified): from the
 * child's set-up or exec, from clone itself, or from the keeper's start (a kernel before 5.4, or a thread,
 * a probe child, memory, an epoll instance or an eventfd refused), which the next call tries again. */
int emile_spawn(const emile_spawn_request* request, emile_child_ids* ids);

/* What a child does first: every signal from 1 to SIGRTMAX back to its default, the real-time ones
 * included, so no handler of the parent's runs between the child's unmask and its exec. Exposed for
 * the stub's case. */
void emile_child_default_signals(void);

/* Hands the keeper a child's pidfd: the keeper reaps the child the moment it exits (or, while a tracer
 * holds its exit, or where its epoll did not take the pidfd, at a re-check 1 ms doubling to 100 ms after),
 * closes the pidfd, and frees the token. Returns the token (> 0), which names the child for
 * emile_child_signal until it is reaped. For a child emile created it does not fail: its slot was reserved
 * at the creation. For any other pidfd, a negated errno is possible, and the pidfd is then still the caller's. */
int64_t emile_child_keep(int pidfd);

/* Sends `sig` to the kept child `token` names: 0, -ESRCH once it has been reaped, or a negated errno. */
int emile_child_signal(int64_t token, int sig);

/* 1 where the kernel signals a process group through its leader's pidfd (Linux 6.9), else 0. */
int emile_child_group_by_pidfd(void);

/* Sends `sig` to the process group the child `pidfd` leads, through the pidfd (Linux 6.9): 0, -ESRCH once
 * no process is left in the group, -EINVAL on an earlier kernel. It reaches the members still in the group
 * whoever reaped the leader, and never a group that took the number. */
int emile_child_signal_group(int pidfd, int sig);

/* Sends `sig` to process group `pgid` by its number while the number is the group's: while the group's
 * anchor (`anchor`, its pidfd) or its leader (`pidfd`) is unreaped. 0 (the anchor's zombie is in the group,
 * so 0 says nothing of the rest); -ECHILD where neither is (another wait with __WALL took the anchor, and the
 * leader is reaped), when nothing is sent; or a negated errno. */
int emile_child_signal_group_anchored(int anchor, int pidfd, int pgid, int sig);

/* 1 while the leader `pidfd` names (pid `pgid`) runs and is in its group `pgid`, so the group holds a process
 * other than its anchor and needs no count; 0 once it has ended or left the group; or a negated errno. */
int emile_child_group_leads(int pidfd, int pgid);

/* The processes in group `pgid` other than the anchor `anchor_pid`, counted while the number is the group's
 * (its anchor or its leader unreaped, as above, checked once the count is made). Read from the cgroup
 * hierarchy this process sees, each listed process asked its group (getpgid), which no hidepid hides: a
 * member that has ended and is not yet reaped is not listed. Where that hierarchy is not mounted from its
 * root, topmost at its point with nothing mounted below it, or any part of it cannot be read, read from
 * /proc where /proc shows this process every process of its pid namespace (zombies included). -ECHILD
 * where the number may no longer be the group's; -EACCES where neither source can be read whole;
 * -ETIMEDOUT once the count has run `budget_ms` (negative: no limit); another negated errno. */
int emile_child_group_members(int pgid, int anchor, int pidfd, int anchor_pid, int64_t budget_ms);

/* Reaps the anchor and closes its pidfd: 0, also where another wait took it first. An anchor whose exit a
 * tracer holds goes to the keeper (its slot reserved at its creation), which reaps it once it can; the call
 * does not wait. */
int emile_child_release_anchor(int anchor);

/* Reaps the exited child `pidfd` names: 0, also where another reaper took it first; -EAGAIN while it
 * cannot be reaped yet (still running, or a tracer holds its exit); or another negated errno. */
int emile_child_reap(int pidfd);

/* The exit status of the child `pidfd` names, reaping it: 1 with *wstatus set as wait(2) encodes it once
 * the child has ended (reaped by this call, or by another reaper with the kernel's exit record); 0 while
 * it has not, while a reaping elsewhere is recording it, or while a tracer holds its exit;
 * -ECHILD where another reaper took the status first (this process ignores SIGCHLD or sets SA_NOCLDWAIT,
 * or another wait reaped the child) on a kernel that keeps no exit record for a pidfd (before 6.15);
 * another negated errno otherwise. */
int emile_child_status(int pidfd, int* wstatus);

/* Adoption, for a process that adopts orphans: a pid namespace's first process, or a subreaper. On (1): this
 * process becomes a subreaper (PR_SET_CHILD_SUBREAPER), and the keeper reaps every exited child of this
 * process that emile did not create, never one emile did, whose status stays emile's to read; off (0): the
 * keeper stops, and the subreaper setting is put back as it was. 0 or a negated errno. */
int emile_child_adopt(int on);

/* Asks the keeper to reap what this process adopted (adoption on): called on each SIGCHLD. Async-signal-safe. */
void emile_child_adopted(void);

/* Sends `sig` to the managed child `pidfd` names alone: 0 or a negated errno. */
int emile_child_pidfd_signal(int pidfd, int sig);

#ifdef __cplusplus
}
#endif

#endif /* EMILE_CHILD_H */
