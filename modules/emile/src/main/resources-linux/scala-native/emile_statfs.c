/* FS.statfs on Linux: statfs(2) run as libuv threadpool work, its fields copied into a record emile
 * owns. uv_fs_statfs fills a uv_statfs_t whose layout changed at 1.52.0 (f_frsize added) and, below
 * it, leaves the eighth field unwritten; this reads every field from the kernel's own struct, so the
 * record is whole on every libuv at or above emile's floor (1.51). It copies the eight fields
 * FileSystemInfo reads. */
#if !defined(_GNU_SOURCE)
#define _GNU_SOURCE 1
#endif
#include "emile_statfs.h"

#include <errno.h>
#include <sys/vfs.h>

size_t emile_statfs_request_size(void) { return sizeof(emile_statfs_request); }

/* The work callback: runs on a libuv threadpool thread, C only. */
void emile_statfs_work(uv_work_t* req) {
  emile_statfs_request* r = (emile_statfs_request*)req;
  struct statfs buf;
  if (statfs(r->path, &buf) != 0) {
    r->error = -errno;
    return;
  }
  r->error = 0;
  r->info.f_type = (uint64_t)buf.f_type;
  r->info.f_bsize = (uint64_t)buf.f_bsize;
  r->info.f_blocks = (uint64_t)buf.f_blocks;
  r->info.f_bfree = (uint64_t)buf.f_bfree;
  r->info.f_bavail = (uint64_t)buf.f_bavail;
  r->info.f_files = (uint64_t)buf.f_files;
  r->info.f_ffree = (uint64_t)buf.f_ffree;
  r->info.f_frsize = (uint64_t)buf.f_frsize;
}

int emile_statfs_result(const emile_statfs_request* r, int status) { return status < 0 ? status : r->error; }

const emile_statfs_info* emile_statfs_record(const emile_statfs_request* r) { return &r->info; }

int emile_statfs_submit(uv_loop_t* loop, emile_statfs_request* r, const char* path, uv_after_work_cb done) {
  r->path = path;
  return uv_queue_work(loop, &r->work, emile_statfs_work, done);
}
