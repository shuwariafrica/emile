/* Targets: C11 on Linux with libuv. A file's access and modification times set to the nanosecond:
 * emile's own threadpool work calls utimensat (a path) or futimens (a descriptor) with each time's
 * seconds and nanoseconds, UTIME_NOW for "now" and UTIME_OMIT for "leave it". libuv's uv_fs_utime, uv_fs_futime and uv_fs_lutime take seconds as a double, which
 * holds about 2^53 and so loses nanoseconds a stat reads back. */
#if !defined(_GNU_SOURCE)
#define _GNU_SOURCE 1
#endif
#include <errno.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <uv.h>

#include "emile_utimens.h"

void emile_utimens_work(uv_work_t* w) {
  emile_utimens_request* r = &((emile_utimens_job*)w)->request;
  struct timespec ts[2];
  ts[0].tv_sec = r->access_seconds;
  ts[0].tv_nsec = r->access_kind == EMILE_TIME_AT ? r->access_nanos : r->access_kind == EMILE_TIME_NOW ? UTIME_NOW : UTIME_OMIT;
  ts[1].tv_sec = r->modify_seconds;
  ts[1].tv_nsec = r->modify_kind == EMILE_TIME_AT ? r->modify_nanos : r->modify_kind == EMILE_TIME_NOW ? UTIME_NOW : UTIME_OMIT;
  int rc = r->path != NULL ? utimensat(AT_FDCWD, r->path, ts, 0) : futimens(r->fd, ts);
  r->result = rc == 0 ? 0 : -errno;
}

size_t emile_utimens_job_size(void) { return sizeof(emile_utimens_job); }

int emile_utimens_submit(uv_loop_t* loop, emile_utimens_job* job, const char* path, int fd, int access_kind,
                         int64_t access_seconds, long access_nanos, int modify_kind, int64_t modify_seconds,
                         long modify_nanos, uv_after_work_cb done) {
  emile_utimens_request* r = &job->request;
  r->path = path;
  r->fd = fd;
  r->access_kind = access_kind;
  r->access_seconds = access_seconds;
  r->access_nanos = access_nanos;
  r->modify_kind = modify_kind;
  r->modify_seconds = modify_seconds;
  r->modify_nanos = modify_nanos;
  return uv_queue_work(loop, &job->work, emile_utimens_work, done);
}

int emile_utimens_result(const emile_utimens_job* job, int status) { return status < 0 ? status : job->request.result; }
