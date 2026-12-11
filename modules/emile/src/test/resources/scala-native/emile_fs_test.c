/* Test-only: the kernel's own statfs(2) reading, against which FS.statfs's record is compared.
 * Compiled only into the test binary. */
#if defined(__linux__)
#include <stdint.h>
#include <sys/vfs.h>

/* Writes f_type, f_bsize, f_blocks and f_frsize of the filesystem holding `path` to out[0..3]. */
int emile_fs_test_statfs(const char* path, uint64_t* out) {
  struct statfs buf;
  if (statfs(path, &buf) != 0) return -1;
  out[0] = (uint64_t)buf.f_type;
  out[1] = (uint64_t)buf.f_bsize;
  out[2] = (uint64_t)buf.f_blocks;
  out[3] = (uint64_t)buf.f_frsize;
  return 0;
}
#endif
