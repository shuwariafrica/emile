/* Test-only drivers for the Inbox crossing: foreign posters that execute no Scala, and the single
 * post entries the refusal rows need. Compiled only into the test binary - it lives under the test
 * configuration's resources, which never reach the published artefact. */
#if !defined(_WIN32) && !defined(_GNU_SOURCE)
#define _GNU_SOURCE 1
#endif
#if defined(__APPLE__) && !defined(_DARWIN_C_SOURCE)
#define _DARWIN_C_SOURCE 1
#endif
#include <uv.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>

int emile_inbox_post(void* q, const unsigned char* p, size_t len);
void emile_inbox_close(void* q);

/* Mirrors EMILE_INBOX_ACCEPTED from the shipped emile_inbox.h, which is not on this translation
 * unit's include path: a test's native code is copied from its own directory, the shipped header
 * from the main artefact's. */
#define TEST_INBOX_ACCEPTED 0

typedef struct {
  void* q;
  unsigned id;
  size_t count;
  int retry; /* 0 = stop at the first refusal, which is how a poster observes a close */
  atomic_ulong* accepted;
  atomic_ulong* refused;
} poster_args;

/* Each message is [poster id][4-byte sequence], so the drain can prove exactly-once delivery and
 * per-poster ordering. A retrying poster keeps the storm going against a ring that fills; a
 * non-retrying one stops the moment it is refused, which is the only way a poster may observe a
 * close - it must not touch the inbox after release. */
static void poster_main(void* arg) {
  poster_args* a = (poster_args*)arg;
  unsigned char msg[5];
  for (uint32_t i = 0; i < a->count; i++) {
    msg[0] = (unsigned char)(a->id & 0xFF);
    memcpy(msg + 1, &i, 4);
    while (emile_inbox_post(a->q, msg, 5) != TEST_INBOX_ACCEPTED) {
      atomic_fetch_add(a->refused, 1);
      if (!a->retry) {
        free(a);
        return;
      }
      uv_sleep(0);
    }
    atomic_fetch_add(a->accepted, 1);
  }
  free(a);
}

static atomic_ulong g_accepted;
static atomic_ulong g_refused;

/* The thread handle is heap-held so the Scala side carries one opaque pointer on every platform
 * (uv_thread_t is an integer on Unix and a HANDLE on Windows). */
uv_thread_t* emile_inbox_test_start_poster(void* q, unsigned id, size_t count, int retry) {
  poster_args* a = (poster_args*)malloc(sizeof(poster_args));
  a->q = q;
  a->id = id;
  a->count = count;
  a->retry = retry;
  a->accepted = &g_accepted;
  a->refused = &g_refused;
  uv_thread_t* t = (uv_thread_t*)malloc(sizeof(uv_thread_t));
  uv_thread_create(t, poster_main, a);
  return t;
}

void emile_inbox_test_join(uv_thread_t* t) {
  uv_thread_join(t);
  free(t);
}

unsigned long emile_inbox_test_accepted(void) { return atomic_load(&g_accepted); }
unsigned long emile_inbox_test_refused(void) { return atomic_load(&g_refused); }
void emile_inbox_test_reset(void) {
  atomic_store(&g_accepted, 0);
  atomic_store(&g_refused, 0);
}

/* Close the inbox to further posts without freeing it - the owner's half of the quiescence
 * contract, which the shipped release runs as its first step. Idempotent. */
void emile_inbox_test_close(void* q) { emile_inbox_close(q); }

/* One post of `len` bytes, returning the post code verbatim - the oversize, full, and closed rows
 * each assert a different one. */
int emile_inbox_test_post(void* q, size_t len) {
  unsigned char* buf = (unsigned char*)calloc(1, len ? len : 1);
  int r = emile_inbox_post(q, buf, len);
  free(buf);
  return r;
}
