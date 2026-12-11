#ifndef EMILE_STATFS_H
#define EMILE_STATFS_H
#include <stddef.h>
#include <stdint.h>
#include <uv.h>

/* The record FileSystemInfo reads: the kernel's statfs fields, each as uint64. */
typedef struct emile_statfs_info {
  uint64_t f_type, f_bsize, f_blocks, f_bfree, f_bavail, f_files, f_ffree, f_frsize;
} emile_statfs_info;

/* A request: the uv_work_t first, so the request is the work's address; the path (C text the caller
 * keeps alive until done runs); the result or a negated errno. */
typedef struct emile_statfs_request {
  uv_work_t work;
  const char* path;
  int error;
  emile_statfs_info info;
} emile_statfs_request;

size_t emile_statfs_request_size(void);
void emile_statfs_work(uv_work_t* req);
int emile_statfs_submit(uv_loop_t* loop, emile_statfs_request* r, const char* path, uv_after_work_cb done);

/* What the after-work callback reads first: libuv's status (UV_ECANCELED where the request was cancelled
 * before it ran, and its record never written), then the work's own result. 0 when the record holds the
 * kernel's fields, else a negated errno. */
int emile_statfs_result(const emile_statfs_request* r, int status);

/* The record, once emile_statfs_result has answered 0. */
const emile_statfs_info* emile_statfs_record(const emile_statfs_request* r);
#endif
