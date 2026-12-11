/* The CInbox crossing: a bounded, length-prefixed byte ring a host thread posts into and the owning
 * libuv loop drains. It is C on both sides on purpose - a thread the Scala Native runtime did not
 * create must never execute Scala, so the whole post path, including the wake, stays below it. */
/* Portable across the OS families through libuv's own primitives; glibc and musl hide
 * pthread_rwlock_t (which uv/unix.h typedefs) without a feature-test macro, and Scala Native
 * compiles C with none set. */
#if !defined(_WIN32) && !defined(_GNU_SOURCE)
#define _GNU_SOURCE 1
#endif
#if defined(__APPLE__) && !defined(_DARWIN_C_SOURCE)
#define _DARWIN_C_SOURCE 1
#endif
#include "emile_inbox.h"
#include <uv.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>

#define HDR ((size_t)sizeof(uint32_t))
#define PAD_SENTINEL 0xFFFFFFFFu

struct emile_inbox {
  uv_mutex_t m;
  atomic_int active; /* posters between entering a post and finishing its wake, for close quiescence */
  int closed;
  size_t cap, head, tail, used; /* byte ring; head=read, tail=write */
  unsigned char* data;
  void* async;
  size_t max_msg;
};

/* `data` is the ring's `cap` bytes, which Scala owns and keeps until after emile_inbox_free: the
 * loop lends views of it, so it is memory the collector manages. */
emile_inbox* emile_inbox_create(void* async, unsigned char* data, size_t cap, size_t max_msg) {
  emile_inbox* q = (emile_inbox*)calloc(1, sizeof(emile_inbox));
  if (!q) return NULL;
  if (uv_mutex_init(&q->m) != 0) {
    free(q);
    return NULL;
  }
  q->data = data;
  q->cap = cap;
  q->async = async;
  q->max_msg = max_msg;
  return q;
}

/* Contiguous space from tail with pad-on-wrap: if the message does not fit before the physical
 * end, the remainder is padding and writing restarts at offset 0. When the remainder holds a
 * header, a PAD_SENTINEL marks it; when it is smaller than a header (< HDR bytes), no marker fits -
 * the READER detects that case geometrically (see emile_inbox_peek). */
static int enqueue_locked(emile_inbox* q, const unsigned char* p, size_t len) {
  size_t need = HDR + len;
  size_t to_end = q->cap - q->tail;
  size_t pad = (need > to_end) ? to_end : 0;
  if (q->used + need + pad > q->cap) return EMILE_INBOX_FULL;
  if (pad) {
    if (to_end >= HDR) memcpy(q->data + q->tail, &(uint32_t){PAD_SENTINEL}, HDR);
    q->used += pad;
    q->tail = 0;
  }
  uint32_t l32 = (uint32_t)len;
  memcpy(q->data + q->tail, &l32, HDR);
  memcpy(q->data + q->tail + HDR, p, len);
  q->tail = (q->tail + need) % q->cap;
  q->used += need;
  return EMILE_INBOX_ACCEPTED;
}

/* The host's entry, from any thread. Each refusal code says something different about what to do
 * next, which is why they are distinct - see emile_inbox.h. */
int emile_inbox_post(emile_inbox* q, const unsigned char* p, size_t len) {
  if (len > q->max_msg) return EMILE_INBOX_OVERSIZE;
  atomic_fetch_add(&q->active, 1);
  uv_mutex_lock(&q->m);
  int r = q->closed ? EMILE_INBOX_CLOSED : enqueue_locked(q, p, len);
  uv_mutex_unlock(&q->m);
  /* The wake stays inside the window emile_inbox_close waits out: the release frees the wake
   * handle next, and a poster still about to send would be writing into freed memory. */
  if (r == EMILE_INBOX_ACCEPTED) uv_async_send(q->async);
  atomic_fetch_sub(&q->active, 1);
  return r;
}

/* Loop-side: yields a borrowed contiguous view of the next message (skipping pad) WITHOUT
 * advancing, so the consumer reads it in place. 1 = a message is present, with *out and *len set
 * (a zero *len is a legitimate empty message); 0 = the ring is empty. */
int emile_inbox_peek(emile_inbox* q, const unsigned char** out, size_t* len) {
  uv_mutex_lock(&q->m);
  for (;;) {
    if (q->used == 0) {
      uv_mutex_unlock(&q->m);
      return 0;
    }
    size_t to_end = q->cap - q->head;
    if (to_end < HDR) { /* sub-header remainder: geometric pad, no marker fits */
      q->head = 0;
      q->used -= to_end;
      continue;
    }
    uint32_t l32;
    memcpy(&l32, q->data + q->head, HDR);
    if (l32 == PAD_SENTINEL) {
      q->head = 0;
      q->used -= to_end;
      continue;
    }
    *out = q->data + q->head + HDR;
    *len = (size_t)l32;
    uv_mutex_unlock(&q->m);
    return 1;
  }
}

/* Releases the message the matching peek returned; call once the borrowed view is consumed. */
void emile_inbox_advance(emile_inbox* q, size_t len) {
  uv_mutex_lock(&q->m);
  size_t need = HDR + len;
  q->head = (q->head + need) % q->cap;
  q->used -= need;
  uv_mutex_unlock(&q->m);
}

/* Owner-side close: refuse new posts, then await the posters already inside one, their wakes
 * included, so no thread is touching the struct or the wake handle when they are freed. */
void emile_inbox_close(emile_inbox* q) {
  uv_mutex_lock(&q->m);
  q->closed = 1;
  uv_mutex_unlock(&q->m);
  while (atomic_load(&q->active) != 0) uv_sleep(0);
}

void emile_inbox_free(emile_inbox* q) {
  uv_mutex_destroy(&q->m);
  free(q);
}
