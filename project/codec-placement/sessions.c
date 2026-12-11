/* Each call of established sessions at every level of every codec, the measurement the placement
 * table is fitted from. Per setting, one session: a first call that builds the encoder's state (the
 * call the placement rule sends to the lane), 30 messages of m bytes for m in {64, 1024, 4096}, each
 * an update then a flush (a WebSocket or RPC peer's calls), then 512 KiB of 4 KiB updates, a flush
 * and a finish (a streamed response). One line per call, the format fit.py reads:
 * codec level kind input pending produced nanos
 * where pending is what the session had taken since its encoder last produced output. */
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#include <brotli/encode.h>
#include <zlib-ng.h>
#include <zstd.h>

static long long ns(void) {
  struct timespec t;
  clock_gettime(CLOCK_MONOTONIC, &t);
  return t.tv_sec * 1000000000LL + t.tv_nsec;
}

#define TOTAL (512 * 1024)
static unsigned char input[TOTAL];
static unsigned char out[1 << 20];
static const int sizes[] = {64, 1024, 4096};

static void line(const char* codec, int level, const char* kind, long in, long pending, long produced, long long t) {
  printf("%s %d %s %ld %ld %ld %lld\n", codec, level, kind, in, pending, produced, t);
}

static void brotli(int q) {
  BrotliEncoderState* s = BrotliEncoderCreateInstance(NULL, NULL, NULL);
  BrotliEncoderSetParameter(s, BROTLI_PARAM_QUALITY, (uint32_t)q);
  long pending = 0;
  for (int k = -1; k < 3 * 30; k++) {
    long m = k < 0 ? 64 : sizes[k / 30];
    for (int op = 0; op < 2; op++) {
      BrotliEncoderOperation o = op == 0 ? BROTLI_OPERATION_PROCESS : BROTLI_OPERATION_FLUSH;
      size_t in_n = op == 0 ? (size_t)m : 0;
      const uint8_t* next_in = input;
      size_t avail_out = sizeof out;
      uint8_t* next_out = out;
      long long t0 = ns();
      long drained = 0;
      while (1) {
        BrotliEncoderCompressStream(s, o, &in_n, &next_in, &avail_out, &next_out, NULL);
        if (avail_out == 0) {
          drained += (long)sizeof out;
          avail_out = sizeof out;
          next_out = out;
        }
        if (in_n == 0 && !BrotliEncoderHasMoreOutput(s)) break;
      }
      long long t = ns() - t0;
      long produced = drained + (long)(sizeof out - avail_out);
      long added = op == 0 ? m : 0;
      line("brotli", q, op == 0 ? "update" : "flush", added, pending, produced, t);
      pending = produced > 0 ? 0 : pending + added;
    }
  }
  for (int k = 0; k <= TOTAL / 4096 + 1; k++) {
    BrotliEncoderOperation o = k < TOTAL / 4096 ? BROTLI_OPERATION_PROCESS : k == TOTAL / 4096 ? BROTLI_OPERATION_FLUSH : BROTLI_OPERATION_FINISH;
    size_t in_n = k < TOTAL / 4096 ? 4096 : 0;
    const uint8_t* next_in = input + (k < TOTAL / 4096 ? (size_t)k * 4096 : 0);
    size_t avail_out = sizeof out;
    uint8_t* next_out = out;
    long long t0 = ns();
    long drained = 0;
    while (1) {
      BrotliEncoderCompressStream(s, o, &in_n, &next_in, &avail_out, &next_out, NULL);
      if (avail_out == 0) {
        drained += (long)sizeof out;
        avail_out = sizeof out;
        next_out = out;
      }
      if (in_n == 0 && !BrotliEncoderHasMoreOutput(s)) break;
    }
    long long t = ns() - t0;
    long produced = drained + (long)(sizeof out - avail_out);
    long added = k < TOTAL / 4096 ? 4096 : 0;
    line("brotli", q, o == BROTLI_OPERATION_PROCESS ? "update" : o == BROTLI_OPERATION_FLUSH ? "flush" : "finish", added, pending, produced, t);
    pending = produced > 0 ? 0 : pending + added;
  }
  BrotliEncoderDestroyInstance(s);
}

static void zstd(int level) {
  ZSTD_CCtx* c = ZSTD_createCCtx();
  ZSTD_CCtx_setParameter(c, ZSTD_c_compressionLevel, level);
  long pending = 0;
  for (int k = -1; k < 3 * 30; k++) {
    long m = k < 0 ? 64 : sizes[k / 30];
    for (int op = 0; op < 2; op++) {
      ZSTD_EndDirective d = op == 0 ? ZSTD_e_continue : ZSTD_e_flush;
      ZSTD_inBuffer in = {input, op == 0 ? (size_t)m : 0, 0};
      ZSTD_outBuffer o = {out, sizeof out, 0};
      long long t0 = ns();
      size_t rem;
      do rem = ZSTD_compressStream2(c, &o, &in, d);
      while ((d != ZSTD_e_continue && rem != 0) || in.pos < in.size);
      long long t = ns() - t0;
      long added = (long)in.size;
      line("zstd", level, op == 0 ? "update" : "flush", added, pending, (long)o.pos, t);
      pending = o.pos > 0 ? 0 : pending + added;
    }
  }
  for (int k = 0; k <= TOTAL / 4096 + 1; k++) {
    ZSTD_EndDirective d = k < TOTAL / 4096 ? ZSTD_e_continue : k == TOTAL / 4096 ? ZSTD_e_flush : ZSTD_e_end;
    ZSTD_inBuffer in = {input + (k < TOTAL / 4096 ? (size_t)k * 4096 : 0), k < TOTAL / 4096 ? 4096 : 0, 0};
    ZSTD_outBuffer o = {out, sizeof out, 0};
    long long t0 = ns();
    size_t rem;
    long drained = 0;
    do {
      rem = ZSTD_compressStream2(c, &o, &in, d);
      if (o.pos == o.size) {
        drained += (long)o.pos;
        o.pos = 0;
      }
    } while ((d != ZSTD_e_continue && rem != 0) || in.pos < in.size);
    long long t = ns() - t0;
    long added = (long)in.size;
    line("zstd", level, d == ZSTD_e_continue ? "update" : d == ZSTD_e_flush ? "flush" : "finish", added, pending, drained + (long)o.pos, t);
    pending = drained + (long)o.pos > 0 ? 0 : pending + added;
  }
  ZSTD_freeCCtx(c);
}

static void deflate(int level) {
  zng_stream z;
  memset(&z, 0, sizeof z);
  zng_deflateInit(&z, level);
  long pending = 0;
  for (int k = -1; k < 3 * 30; k++) {
    long m = k < 0 ? 64 : sizes[k / 30];
    for (int op = 0; op < 2; op++) {
      int flush = op == 0 ? Z_NO_FLUSH : Z_SYNC_FLUSH;
      z.next_in = input;
      z.avail_in = op == 0 ? (uint32_t)m : 0;
      long added = (long)z.avail_in, produced = 0;
      long long t0 = ns();
      do {
        z.next_out = out;
        z.avail_out = sizeof out;
        zng_deflate(&z, flush);
        produced += (long)(sizeof out - z.avail_out);
      } while (z.avail_out == 0);
      long long t = ns() - t0;
      line("deflate", level, op == 0 ? "update" : "flush", added, pending, produced, t);
      pending = produced > 0 ? 0 : pending + added;
    }
  }
  for (int k = 0; k <= TOTAL / 4096 + 1; k++) {
    int flush = k < TOTAL / 4096 ? Z_NO_FLUSH : k == TOTAL / 4096 ? Z_SYNC_FLUSH : Z_FINISH;
    z.next_in = input + (k < TOTAL / 4096 ? (size_t)k * 4096 : 0);
    z.avail_in = k < TOTAL / 4096 ? 4096 : 0;
    long added = (long)z.avail_in, produced = 0;
    long long t0 = ns();
    do {
      z.next_out = out;
      z.avail_out = sizeof out;
      zng_deflate(&z, flush);
      produced += (long)(sizeof out - z.avail_out);
    } while (z.avail_out == 0);
    long long t = ns() - t0;
    line("deflate", level, flush == Z_NO_FLUSH ? "update" : flush == Z_SYNC_FLUSH ? "flush" : "finish", added, pending, produced, t);
    pending = produced > 0 ? 0 : pending + added;
  }
  zng_deflateEnd(&z);
}

int main(void) {
  uint32_t s = 777;
  for (size_t i = 0; i < sizeof input; i++) {
    s = s * 1103515245u + 12345u;
    input[i] = (i % 97 < 80) ? (unsigned char)("the quick brown fox jumps over the lazy dog "[i % 44]) : (unsigned char)(s >> 24);
  }
  for (int q = 0; q <= 11; q++) brotli(q);
  for (int l = -5; l <= 22; l++)
    if (l != 0) zstd(l);
  for (int l = 0; l <= 9; l++) deflate(l);
  return 0;
}
