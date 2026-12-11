#ifndef EMILE_UTIMENS_H
#define EMILE_UTIMENS_H
#include <stddef.h>
#include <stdint.h>
#include <uv.h>
/* A time's kind: a given instant, now, or left as it is. */
enum { EMILE_TIME_AT = 0, EMILE_TIME_NOW = 1, EMILE_TIME_OMIT = 2 };
/* One setting of a file's times; the request's own memory, rooted by its holder until the final
 * callback. `path` NULL means the descriptor `fd`. */
typedef struct emile_utimens_request {
  const char* path;
  int fd;
  int access_kind, modify_kind;
  int64_t access_seconds, modify_seconds;
  long access_nanos, modify_nanos;
  int result; /* 0, or a negated errno */
} emile_utimens_request;
void emile_utimens_work(uv_work_t* w);

/* The threadpool job: the work first, so the job is the work's address; the work's data slot is emile's token. */
typedef struct emile_utimens_job {
  uv_work_t work;
  emile_utimens_request request;
} emile_utimens_job;
size_t emile_utimens_job_size(void);
int emile_utimens_submit(uv_loop_t* loop, emile_utimens_job* job, const char* path, int fd, int access_kind,
                         int64_t access_seconds, long access_nanos, int modify_kind, int64_t modify_seconds,
                         long modify_nanos, uv_after_work_cb done);
/* libuv's status first (UV_ECANCELED where the job was cancelled before it ran), then the work's own. */
int emile_utimens_result(const emile_utimens_job* job, int status);
#endif
