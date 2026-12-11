/* An IPv6 multicast group's membership and the sending interface, set on a socket's descriptor by
 * interface index. libuv reads an IPv6 interface only as text through if_nametoindex, which answers an
 * index, or a name no interface has, as 0 - the kernel's choice - with no error. Each returns 0 or a
 * negated errno. */
#if !defined(_GNU_SOURCE)
#define _GNU_SOURCE 1
#endif
#include <errno.h>
#include <netinet/in.h>
#include <string.h>
#include <sys/socket.h>

/* Join (join != 0) or drop the any-source membership of `group` (16 bytes) on interface `index`. */
int emile_mcast6_membership(int fd, const unsigned char* group, unsigned int index, int join) {
  struct ipv6_mreq m;
  memset(&m, 0, sizeof m);
  memcpy(&m.ipv6mr_multiaddr, group, 16);
  m.ipv6mr_interface = index;
  int option = join ? IPV6_ADD_MEMBERSHIP : IPV6_DROP_MEMBERSHIP;
  return setsockopt(fd, IPPROTO_IPV6, option, &m, sizeof m) == 0 ? 0 : -errno;
}

/* Join or leave the membership of `group` from `source` (16 bytes each) on interface `index` (RFC 3678). */
int emile_mcast6_source(int fd, const unsigned char* group, const unsigned char* source, unsigned int index, int join) {
  struct group_source_req r;
  memset(&r, 0, sizeof r);
  r.gsr_interface = index;
  struct sockaddr_in6* g = (struct sockaddr_in6*)&r.gsr_group;
  struct sockaddr_in6* s = (struct sockaddr_in6*)&r.gsr_source;
  g->sin6_family = AF_INET6;
  s->sin6_family = AF_INET6;
  memcpy(&g->sin6_addr, group, 16);
  memcpy(&s->sin6_addr, source, 16);
  int option = join ? MCAST_JOIN_SOURCE_GROUP : MCAST_LEAVE_SOURCE_GROUP;
  return setsockopt(fd, IPPROTO_IPV6, option, &r, sizeof r) == 0 ? 0 : -errno;
}

/* The interface, by index, an IPv6 socket's multicast datagrams leave by. */
int emile_mcast6_interface(int fd, unsigned int index) {
  return setsockopt(fd, IPPROTO_IPV6, IPV6_MULTICAST_IF, &index, sizeof index) == 0 ? 0 : -errno;
}
