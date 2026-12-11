/* The index of the interface named `name`, for a link-local literal's zone, on Linux: SIOCGIFINDEX on
 * an AF_UNIX socket of emile's own (as glibc's if_nametoindex asks), so a lookup that fails (descriptors
 * exhausted) is told apart from a name that names no interface, which if_nametoindex does not do (glibc
 * 2.43 answers ENOENT for "lo" with no descriptor left), and a unit whose address families exclude
 * AF_INET still resolves its zones. Returns 0 and the index, or a negated errno: -ENODEV where no
 * interface has the name. */
#if !defined(_GNU_SOURCE)
#define _GNU_SOURCE 1
#endif
#include <errno.h>
#include <net/if.h>
#include <string.h>
#include <sys/ioctl.h>
#include <sys/socket.h>
#include <unistd.h>

int emile_zone_index(const char* name, unsigned int* index) {
  size_t n = strlen(name);
  if (n == 0 || n >= IFNAMSIZ) return -ENODEV;
  int fd = socket(AF_UNIX, SOCK_DGRAM | SOCK_CLOEXEC, 0);
  if (fd < 0) return -errno;
  struct ifreq r;
  memset(&r, 0, sizeof r);
  memcpy(r.ifr_name, name, n);
  int rc = ioctl(fd, SIOCGIFINDEX, &r);
  int e = errno;
  close(fd);
  if (rc < 0) return -e;
  *index = (unsigned int)r.ifr_ifindex;
  return 0;
}
