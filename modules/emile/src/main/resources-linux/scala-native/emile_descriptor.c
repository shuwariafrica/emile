/* What an inherited descriptor is, read from the kernel: whether it is a socket, and a socket's address
 * family, type, protocol and whether it listens. Linux: SO_DOMAIN and SO_PROTOCOL (2.6.32) and
 * SO_ACCEPTCONN, below emile's 5.4 floor. */
#if !defined(_GNU_SOURCE)
#define _GNU_SOURCE 1
#endif

#include "emile_descriptor.h"

#include <errno.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <sys/stat.h>

int emile_descriptor_kind(int fd, int* family, int* type, int* protocol, int* listening) {
  struct stat st;
  if (fstat(fd, &st) != 0) return -errno;
  if (!S_ISSOCK(st.st_mode)) return 0;
  socklen_t n = sizeof *family;
  if (getsockopt(fd, SOL_SOCKET, SO_DOMAIN, family, &n) != 0) return -errno;
  n = sizeof *type;
  if (getsockopt(fd, SOL_SOCKET, SO_TYPE, type, &n) != 0) return -errno;
  n = sizeof *protocol;
  if (getsockopt(fd, SOL_SOCKET, SO_PROTOCOL, protocol, &n) != 0) return -errno;
  n = sizeof *listening;
  if (getsockopt(fd, SOL_SOCKET, SO_ACCEPTCONN, listening, &n) != 0) return -errno;
  return 1;
}

int emile_descriptor_takes_tcp(int fd, const int* options, int n) {
  for (int i = 0; i < n; i++) {
    int value;
    socklen_t len = sizeof value;
    if (getsockopt(fd, IPPROTO_TCP, options[i], &value, &len) == 0) continue;
    if (errno == EOPNOTSUPP || errno == ENOPROTOOPT) return options[i]; /* MPTCP's refusals, by kernel */
    return -errno;
  }
  return 0;
}
