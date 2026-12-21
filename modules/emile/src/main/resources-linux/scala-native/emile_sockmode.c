/* A Unix socket's mode, set after its bind through the bound file rather than its path: a directory
 * another user can write lets the path become a symlink between the bind and a chmod by path, which
 * would then change whatever the link names. The path is opened O_PATH | O_NOFOLLOW; the file must be
 * a socket this process owns; the mode is set through that descriptor - fchmodat2 with AT_EMPTY_PATH
 * from Linux 6.6, else /proc/self/fd/<fd>. Ownership is checked through the descriptor first, so an
 * EPERM from fchmodat2 is a seccomp filter's that predates the call, never the file's, and the /proc
 * route carries any real refusal. Nothing process-wide changes. */
#if !defined(_GNU_SOURCE)
#define _GNU_SOURCE 1
#endif
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <unistd.h>

#ifndef SYS_fchmodat2
#define SYS_fchmodat2 452
#endif

/* 0, or a negated errno: ENOTSOCK for anything but a socket at the path, EPERM for another owner's, and
 * where neither route exists (before 6.6 with no /proc) the /proc route's ENOENT. */
int emile_socket_mode(const char* path, unsigned int mode) {
  int fd = open(path, O_PATH | O_NOFOLLOW | O_CLOEXEC);
  if (fd < 0) return -errno;
  struct stat st;
  int rc = 0;
  if (fstat(fd, &st) != 0) rc = -errno;
  else if (!S_ISSOCK(st.st_mode)) rc = -ENOTSOCK;
  else if (st.st_uid != geteuid()) rc = -EPERM;
  else {
    long r = syscall(SYS_fchmodat2, fd, "", (mode_t)mode, AT_EMPTY_PATH);
    if (r != 0 && (errno == ENOSYS || errno == EPERM)) {
      char proc[64];
      snprintf(proc, sizeof proc, "/proc/self/fd/%d", fd);
      r = chmod(proc, (mode_t)mode);
    }
    if (r != 0) rc = -errno;
  }
  close(fd);
  return rc;
}
