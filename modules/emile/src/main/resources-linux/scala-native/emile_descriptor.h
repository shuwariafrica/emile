/* What an inherited descriptor is (Linux). */
#ifndef EMILE_DESCRIPTOR_H
#define EMILE_DESCRIPTOR_H

/* 1 for a socket, with its address family (AF_*), its type (SOCK_*), its protocol within the family (an
 * IPPROTO_* for IPv4 and IPv6; 0 for a Unix socket) and whether it listens (0 or 1); 0 for any other
 * descriptor (a pipe or FIFO, a file, a device); or a negated errno (EBADF: not open). The descriptor is
 * only read: its flags and state are left as they were. */
int emile_descriptor_kind(int fd, int* family, int* type, int* protocol, int* listening);

/* Whether the listening socket `fd` takes each of the `n` SOL_TCP options in `options`: those emile sets on
 * every connection it accepts (TCP_NODELAY where TCPOptions asks for it; TCP_KEEPIDLE, TCP_KEEPINTVL and
 * TCP_KEEPCNT where it asks for keep-alive). Read with getsockopt, which an MPTCP socket answers as its
 * setsockopt does for each of these (net/mptcp/sockopt.c, Linux 5.15 to 7.2); nothing is set. 0 when every
 * one is taken; the first option refused (EOPNOTSUPP, or ENOPROTOOPT); or a negated errno. */
int emile_descriptor_takes_tcp(int fd, const int* options, int n);

#endif /* EMILE_DESCRIPTOR_H */
