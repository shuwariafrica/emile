/* The loop a request runs on, read from the request's public members by the compiler rather than
 * from offsets described in Scala. A request's callback finds its poller through this loop. */
#if !defined(_GNU_SOURCE)
#define _GNU_SOURCE 1
#endif
#include <stddef.h>
#include <uv.h>

/* The loop `req` was submitted on; NULL for a request type emile does not submit. */
uv_loop_t* emile_req_loop(uv_req_t* req) {
  switch (req->type) {
    case UV_CONNECT: return ((uv_connect_t*)req)->handle->loop;
    case UV_WRITE: return ((uv_write_t*)req)->handle->loop;
    case UV_SHUTDOWN: return ((uv_shutdown_t*)req)->handle->loop;
    case UV_UDP_SEND: return ((uv_udp_send_t*)req)->handle->loop;
    case UV_FS: return ((uv_fs_t*)req)->loop;
    case UV_WORK: return ((uv_work_t*)req)->loop;
    case UV_GETADDRINFO: return ((uv_getaddrinfo_t*)req)->loop;
    case UV_GETNAMEINFO: return ((uv_getnameinfo_t*)req)->loop;
    case UV_RANDOM: return ((uv_random_t*)req)->loop;
    default: return NULL;
  }
}
