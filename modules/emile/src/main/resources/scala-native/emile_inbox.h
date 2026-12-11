/* The post entry of an emile CInbox - the crossing an embedding host's C posts a message through.
 * The pointer to pass is what `CInbox.unsafeHandle` yields on the Scala side. */
#ifndef EMILE_INBOX_H
#define EMILE_INBOX_H

#include <stddef.h>

#ifdef __cplusplus
extern "C" {
#endif

/* Allocated and freed by emile; the host only ever holds the pointer. */
typedef struct emile_inbox emile_inbox;

enum {
  EMILE_INBOX_ACCEPTED = 0, /* queued, and the owning loop woken */
  EMILE_INBOX_FULL = 1,     /* no room right now - retry shortly, once the loop has drained */
  EMILE_INBOX_OVERSIZE = 2, /* longer than the inbox's maxMessage - it will never fit */
  EMILE_INBOX_CLOSED = 3    /* the inbox is closing or closed - stop posting */
};

/* Copies `len` bytes from `p` into the ring. Safe from ANY thread, including one the Scala Native
 * runtime never created or registered, and executes no Scala. The host must stop posting before the
 * inbox's resource releases: the close refuses late posts, but a host still posting after release
 * holds a pointer to freed memory. A runtime that shuts down with the inbox still open closes it
 * and keeps its memory, so a post after that answers EMILE_INBOX_CLOSED. */
int emile_inbox_post(emile_inbox* q, const unsigned char* p, size_t len);

#ifdef __cplusplus
}
#endif

#endif /* EMILE_INBOX_H */
