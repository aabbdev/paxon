// Copyright (c) 2025 Stateless Limited
// 
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
// 
//     http://www.apache.org/licenses/LICENSE-2.0
// 
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// paxon.c — CASPaxos single binary: acceptor + CLI (kv/cfg/dump)
// - Big-endian wire, UDP
// - HLC folded into ballots
// - effective_promise = max(promise, accepted.ballot)
// - Atomic WriteBatch on ACCEPT
// - Read-only fast path + fallback Phase-1
// - Joint reconfiguration (OldOnly / Joint / NewOnly)
// - Seed bootstrap for acceptor (learn 'c' config on startup if CF_SYS empty)
// - Namespaces: NS_CFG='c' (single config key), NS_DATA='d' (user keys)
//
// Build (macOS/Homebrew):
//   clang -std=c11 -O2 paxon.c -o paxon \
//     -I/opt/homebrew/include -L/opt/homebrew/lib \
//     -lrocksdb -lsnappy -llz4 -lzstd -lbz2 -lz -lpthread -lc++
//
// Build (Linux):
//   gcc -std=c11 -O2 paxon.c -o paxon \
//     -lrocksdb -lz -lbz2 -lsnappy -llz4 -lzstd -lpthread -ldl
//
// Usage:
//   Acceptors:
//     ./paxon acceptor --db db1 --bind 127.0.0.1:9000 [--seed 127.0.0.1:9001 ...]
//   CLI (uses UDP directly):
//     ./paxon kv set <key> <value> <seed1> [seed..]
//     ./paxon kv get <key>         <seed1> [seed..]
//     ./paxon cfg set "<cfg_text>" <seed1> [seed..]
//     ./paxon cfg get              <seed1> [seed..]
//   Dump local RocksDB (debug):
//     ./paxon dump --db db1
//
// Config value (human-readable), replicated under key {'c'}:
//   epoch=2
//   phase=joint
//   old=127.0.0.1:9000,127.0.0.1:9001
//   new=127.0.0.1:9001,127.0.0.1:9002
//
// Notes:
// - CF_STATE holds promise (p:<key>) and accepted (a:<key>) rows.
// - CF_SYS mirrors the chosen config ("cfg") for quick restarts.

#define _GNU_SOURCE
#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <stdarg.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#if defined(__APPLE__)
#include <sys/event.h>
#include <sys/time.h>
#else
#include <sys/epoll.h>
#endif
#include <sys/socket.h>
#include <sys/types.h>
#include <time.h>
#include <unistd.h>
#include <rocksdb/c.h>

// ---------- namespaces ----------
#define NS_CFG 'c'  // single-byte config key
#define NS_DATA 'd' // user keys = 'd' + user_key

// ---------- logging ----------
static void die(const char *fmt, ...)
{
  va_list ap;
  va_start(ap, fmt);
  vfprintf(stderr, fmt, ap);
  va_end(ap);
  fprintf(stderr, "\n");
  exit(1);
}
static void info(const char *fmt, ...)
{
  va_list ap;
  va_start(ap, fmt);
  vfprintf(stdout, fmt, ap);
  va_end(ap);
  fprintf(stdout, "\n");
}

// ---------- big-endian helpers ----------
static inline void be16enc(uint8_t *p, uint16_t v)
{
  p[0] = v >> 8;
  p[1] = v;
}
static inline void be32enc(uint8_t *p, uint32_t v)
{
  p[0] = v >> 24;
  p[1] = v >> 16;
  p[2] = v >> 8;
  p[3] = v;
}
static inline void be64enc(uint8_t *p, uint64_t v)
{
  for (int i = 7; i >= 0; i--)
    p[7 - i] = (uint8_t)(v >> (i * 8));
}
static inline uint16_t be16dec(const uint8_t *p) { return (uint16_t)p[0] << 8 | p[1]; }
static inline uint32_t be32dec(const uint8_t *p) { return ((uint32_t)p[0] << 24) | ((uint32_t)p[1] << 16) | ((uint32_t)p[2] << 8) | p[3]; }
static inline uint64_t be64dec(const uint8_t *p)
{
  uint64_t v = 0;
  for (int i = 0; i < 8; i++)
    v = (v << 8) | p[i];
  return v;
}

// ---------- HLC ----------
typedef struct
{
  uint64_t physical_ms;
  uint32_t logical;
} hlc_t;
static uint64_t now_ms(void)
{
  struct timespec ts;
  clock_gettime(CLOCK_REALTIME, &ts);
  return (uint64_t)ts.tv_sec * 1000ULL + (uint64_t)ts.tv_nsec / 1000000ULL;
}
static void hlc_tick(hlc_t *h)
{
  uint64_t pt = now_ms();
  if (pt > h->physical_ms)
  {
    h->physical_ms = pt;
    h->logical = 0;
  }
  else
    h->logical++;
}
static void hlc_merge(hlc_t *h, uint64_t r_phys, uint32_t r_log)
{
  uint64_t pt = now_ms(), t = pt;
  if (h->physical_ms > t)
    t = h->physical_ms;
  if (r_phys > t)
    t = r_phys;
  uint32_t l = 0;
  if (t == h->physical_ms && t == r_phys)
    l = (h->logical > r_log ? h->logical : r_log) + 1;
  else if (t == h->physical_ms)
    l = h->logical + 1;
  else if (t == r_phys)
    l = r_log + 1;
  h->physical_ms = t;
  h->logical = l;
}

// ---------- wire ----------
enum
{
  MSG_PREPARE = 1,
  MSG_PROMISE = 2,
  MSG_ACCEPT = 3,
  MSG_ACCEPTED = 4,
  MSG_REJECT = 5,
  MSG_READ = 6,
  MSG_READ_RSP = 7
};
enum
{
  REJ_BALLOT = 1,
  REJ_EPOCH = 2,
  REJ_AGE = 3
};
enum
{
  MF_OLD = 1 << 0,
  MF_NEW = 1 << 1
};
enum
{
  PH_OLDONLY = 0,
  PH_JOINT = 1,
  PH_NEWONLY = 2
};

typedef struct
{
  uint8_t msg_type, reserved; // reserved: membership flags | phase<<4
  uint16_t key_len;
  uint32_t value_len;
  uint64_t epoch, proposer_id, proposer_age;
  uint64_t hlc_physical_ms;
  uint32_t hlc_logical;
} header_t;
static const size_t HEADER_WIRE = 44;
static size_t header_enc(uint8_t *buf, const header_t *h)
{
  buf[0] = h->msg_type;
  buf[1] = h->reserved;
  be16enc(buf + 2, h->key_len);
  be32enc(buf + 4, h->value_len);
  be64enc(buf + 8, h->epoch);
  be64enc(buf + 16, h->proposer_id);
  be64enc(buf + 24, h->proposer_age);
  be64enc(buf + 32, h->hlc_physical_ms);
  be32enc(buf + 40, h->hlc_logical);
  return HEADER_WIRE;
}
static bool header_dec(const uint8_t *buf, size_t n, header_t *h)
{
  if (n < HEADER_WIRE)
    return false;
  h->msg_type = buf[0];
  h->reserved = buf[1];
  h->key_len = be16dec(buf + 2);
  h->value_len = be32dec(buf + 4);
  h->epoch = be64dec(buf + 8);
  h->proposer_id = be64dec(buf + 16);
  h->proposer_age = be64dec(buf + 24);
  h->hlc_physical_ms = be64dec(buf + 32);
  h->hlc_logical = be32dec(buf + 40);
  return true;
}
static uint8_t phase_from_reserved(uint8_t r) { return (r >> 4) & 0x3; }
static uint8_t reserved_from(uint8_t phase, uint8_t flags) { return (uint8_t)((phase & 0x3) << 4) | (flags & (MF_OLD | MF_NEW)); }

typedef struct
{
  uint64_t epoch, counter, proposer_id;
} ballot_t;
static void ballot_enc(uint8_t *o, const ballot_t *b)
{
  be64enc(o + 0, b->epoch);
  be64enc(o + 8, b->counter);
  be64enc(o + 16, b->proposer_id);
}
static void ballot_dec(const uint8_t *i, ballot_t *b)
{
  b->epoch = be64dec(i + 0);
  b->counter = be64dec(i + 8);
  b->proposer_id = be64dec(i + 16);
}
static int ballot_cmp(const ballot_t *a, const ballot_t *b)
{
  if (a->epoch != b->epoch)
    return (a->epoch < b->epoch) ? -1 : 1;
  if (a->counter != b->counter)
    return (a->counter < b->counter) ? -1 : 1;
  if (a->proposer_id != b->proposer_id)
    return (a->proposer_id < b->proposer_id) ? -1 : 1;
  return 0;
}
static uint64_t counter_from_hlc(const hlc_t *h) { return (h->physical_ms << 16) | (uint64_t)(h->logical & 0xFFFFu); }
static void bump_after(ballot_t *b, const ballot_t *o)
{
  if (ballot_cmp(b, o) <= 0)
    b->counter = o->counter + 1;
}
static void fold_hlc(ballot_t *b, const hlc_t *h, const ballot_t *floor)
{
  uint64_t c = counter_from_hlc(h);
  if (c <= floor->counter)
    c = floor->counter + 1;
  b->counter = c;
}

// ---------- RocksDB wrappers ----------
typedef struct
{
  rocksdb_t *db;
  rocksdb_options_t *opts;
  rocksdb_readoptions_t *ro;
  rocksdb_writeoptions_t *wo_sync, *wo_nosync;
  rocksdb_column_family_handle_t *cf_state, *cf_sys;
} rdb_t;
static const char *CF_STATE = "state", *CF_SYS = "sys";
static char *RERR = NULL;
static void rdb_check()
{
  if (RERR)
  {
    die("RocksDB error: %s", RERR);
  }
}
static void ensure_cf(rocksdb_t *db, const char *name)
{
  rocksdb_options_t *o = rocksdb_options_create();
  rocksdb_column_family_handle_t *h = rocksdb_create_column_family(db, o, name, &RERR);
  if (RERR)
  {
    free(RERR);
    RERR = NULL;
  }
  if (h)
    rocksdb_column_family_handle_destroy(h);
  rocksdb_options_destroy(o);
}
static rdb_t *rdb_open(const char *path)
{
  rdb_t *r = calloc(1, sizeof(*r));
  r->opts = rocksdb_options_create();
  rocksdb_options_set_create_if_missing(r->opts, 1);
  rocksdb_options_set_create_missing_column_families(r->opts, 1);
  rocksdb_t *tmp = rocksdb_open(r->opts, path, &RERR);
  rdb_check();
  ensure_cf(tmp, CF_STATE);
  ensure_cf(tmp, CF_SYS);
  rocksdb_close(tmp);
  size_t ncf = 0;
  char **names = rocksdb_list_column_families(r->opts, path, &ncf, &RERR);
  rdb_check();
  rocksdb_options_t **cfopts = calloc(ncf, sizeof(*cfopts));
  rocksdb_column_family_handle_t **handles = calloc(ncf, sizeof(*handles));
  for (size_t i = 0; i < ncf; i++)
    cfopts[i] = rocksdb_options_create();
  r->db = rocksdb_open_column_families(r->opts, path, (int)ncf, (const char *const *)names, (const rocksdb_options_t *const *)cfopts, handles, &RERR);
  rdb_check();
  for (size_t i = 0; i < ncf; i++)
  {
    if (!strcmp(names[i], CF_STATE))
      r->cf_state = handles[i];
    else if (!strcmp(names[i], CF_SYS))
      r->cf_sys = handles[i];
    else
      rocksdb_column_family_handle_destroy(handles[i]);
    rocksdb_options_destroy(cfopts[i]);
  }
  rocksdb_list_column_families_destroy(names, ncf);
  free(cfopts);
  free(handles);
  r->ro = rocksdb_readoptions_create();
  r->wo_sync = rocksdb_writeoptions_create();
  rocksdb_writeoptions_set_sync(r->wo_sync, 1);
  r->wo_nosync = rocksdb_writeoptions_create();
  rocksdb_writeoptions_set_sync(r->wo_nosync, 0);
  return r;
}
static void rdb_close(rdb_t *r)
{
  if (!r)
    return;
  if (r->cf_state)
    rocksdb_column_family_handle_destroy(r->cf_state);
  if (r->cf_sys)
    rocksdb_column_family_handle_destroy(r->cf_sys);
  if (r->db)
    rocksdb_close(r->db);
  if (r->ro)
    rocksdb_readoptions_destroy(r->ro);
  if (r->wo_sync)
    rocksdb_writeoptions_destroy(r->wo_sync);
  if (r->wo_nosync)
    rocksdb_writeoptions_destroy(r->wo_nosync);
  if (r->opts)
    rocksdb_options_destroy(r->opts);
  free(r);
}

// CF_STATE keys: p:<rawkey> and a:<rawkey>
static void mk_pkey(const uint8_t *k, uint16_t n, char **out, size_t *ln)
{
  *ln = 2 + n;
  *out = malloc(*ln);
  (*out)[0] = 'p';
  (*out)[1] = ':';
  memcpy((*out) + 2, k, n);
}
static void mk_akey(const uint8_t *k, uint16_t n, char **out, size_t *ln)
{
  *ln = 2 + n;
  *out = malloc(*ln);
  (*out)[0] = 'a';
  (*out)[1] = ':';
  memcpy((*out) + 2, k, n);
}

static bool load_promise(rdb_t *r, const uint8_t *k, uint16_t n, ballot_t *out)
{
  char *pk;
  size_t pl;
  mk_pkey(k, n, &pk, &pl);
  size_t vlen = 0;
  char *v = rocksdb_get_cf(r->db, r->ro, r->cf_state, pk, pl, &vlen, &RERR);
  free(pk);
  if (RERR)
  {
    free(RERR);
    RERR = NULL;
    return false;
  }
  bool ok = false;
  if (v && vlen == 24)
  {
    ballot_dec((uint8_t *)v, out);
    ok = true;
  }
  if (v)
    free(v);
  return ok;
}
static void store_promise_async(rdb_t *r, const uint8_t *k, uint16_t n, const ballot_t *b)
{
  char *pk;
  size_t pl;
  mk_pkey(k, n, &pk, &pl);
  uint8_t buf[24];
  ballot_enc(buf, b);
  rocksdb_put_cf(r->db, r->wo_nosync, r->cf_state, pk, pl, (char *)buf, 24, &RERR);
  free(pk);
  rdb_check();
}
static bool load_accepted(rdb_t *r, const uint8_t *k, uint16_t n, ballot_t *b, uint8_t **val, uint32_t *vlen)
{
  char *ak;
  size_t al;
  mk_akey(k, n, &ak, &al);
  size_t rawlen = 0;
  char *raw = rocksdb_get_cf(r->db, r->ro, r->cf_state, ak, al, &rawlen, &RERR);
  free(ak);
  if (RERR)
  {
    free(RERR);
    RERR = NULL;
    return false;
  }
  if (!raw || rawlen < 28)
  {
    if (raw)
      free(raw);
    return false;
  }
  ballot_dec((uint8_t *)raw, b);
  uint32_t len = be32dec((uint8_t *)raw + 24);
  if (rawlen < 28 + len)
  {
    free(raw);
    return false;
  }
  *vlen = len;
  *val = malloc(len);
  memcpy(*val, raw + 28, len);
  free(raw);
  return true;
}
static void accept_atomic(rdb_t *r, const uint8_t *k, uint16_t n, const ballot_t *b, const uint8_t *v, uint32_t vlen)
{
  char *pk;
  size_t pl;
  mk_pkey(k, n, &pk, &pl);
  char *ak;
  size_t al;
  mk_akey(k, n, &ak, &al);
  rocksdb_writebatch_t *wb = rocksdb_writebatch_create();
  uint8_t pbuf[24];
  ballot_enc(pbuf, b);
  rocksdb_writebatch_put_cf(wb, r->cf_state, pk, pl, (char *)pbuf, 24);
  size_t outlen = 24 + 4 + vlen;
  uint8_t *abuf = malloc(outlen);
  ballot_enc(abuf, b);
  be32enc(abuf + 24, vlen);
  memcpy(abuf + 28, v, vlen);
  rocksdb_writebatch_put_cf(wb, r->cf_state, ak, al, (char *)abuf, outlen);
  rocksdb_write(r->db, r->wo_sync, wb, &RERR);
  rocksdb_writebatch_destroy(wb);
  free(abuf);
  free(pk);
  free(ak);
  rdb_check();
}

// ---------- UDP & poller ----------
#if defined(__APPLE__)
typedef struct
{
  int kq, fd;
} poller_t;
static int poller_init(poller_t *p, int fd)
{
  p->fd = fd;
  p->kq = kqueue();
  if (p->kq < 0)
    return -1;
  struct kevent ev;
  EV_SET(&ev, fd, EVFILT_READ, EV_ADD, 0, 0, NULL);
  return kevent(p->kq, &ev, 1, NULL, 0, NULL);
}
static int poller_wait(poller_t *p, int to_ms)
{
  struct kevent ev;
  struct timespec ts, *tsp = NULL;
  if (to_ms >= 0)
  {
    ts.tv_sec = to_ms / 1000;
    ts.tv_nsec = (to_ms % 1000) * 1000000;
    tsp = &ts;
  }
  return kevent(p->kq, NULL, 0, &ev, 1, tsp);
}
#else
typedef struct
{
  int ep, fd;
} poller_t;
static int poller_init(poller_t *p, int fd)
{
  p->fd = fd;
  p->ep = epoll_create1(0);
  if (p->ep < 0)
    return -1;
  struct epoll_event ev = {.events = EPOLLIN, .data.fd = fd};
  return epoll_ctl(p->ep, EPOLL_CTL_ADD, fd, &ev);
}
static int poller_wait(poller_t *p, int to_ms)
{
  struct epoll_event ev;
  return epoll_wait(p->ep, &ev, 1, to_ms);
}
#endif
static int make_udp_socket(const char *ip, uint16_t port)
{
  int fd = socket(AF_INET, SOCK_DGRAM, 0);
  if (fd < 0)
    die("socket: %s", strerror(errno));
  int yes = 1;
  setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes));
  int fl = fcntl(fd, F_GETFL, 0);
  if (fl == -1)
    die("fcntl");
  if (fcntl(fd, F_SETFL, fl | O_NONBLOCK) == -1)
    die("fcntl set");
  struct sockaddr_in sa = {0};
  sa.sin_family = AF_INET;
  sa.sin_port = htons(port);
  if (inet_pton(AF_INET, ip, &sa.sin_addr) != 1)
    die("inet_pton");
  if (bind(fd, (struct sockaddr *)&sa, sizeof(sa)) < 0)
    die("bind: %s", strerror(errno));
  return fd;
}
static int open_sock_client(void)
{
  int fd = socket(AF_INET, SOCK_DGRAM, 0);
  if (fd < 0)
  {
    perror("socket");
    exit(1);
  }
  struct timeval tv = {.tv_sec = 1, .tv_usec = 0};
  setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
  return fd;
}

// ---------- Config ----------
#define CONFIG_SYS_KEY "cfg"
typedef struct
{
  uint64_t epoch;
  uint8_t phase;
  uint8_t member_flags;
} config_t;
static bool cfg_load_sys(rdb_t *r, char **out, size_t *n)
{
  size_t vlen = 0;
  char *v = rocksdb_get_cf(r->db, r->ro, r->cf_sys, CONFIG_SYS_KEY, (size_t)strlen(CONFIG_SYS_KEY), &vlen, &RERR);
  if (RERR)
  {
    free(RERR);
    RERR = NULL;
    return false;
  }
  if (!v)
    return false;
  *out = v;
  *n = vlen;
  return true;
}
static void cfg_store_sys(rdb_t *r, const char *raw, size_t n)
{
  rocksdb_put_cf(r->db, r->wo_sync, r->cf_sys, CONFIG_SYS_KEY, (size_t)strlen(CONFIG_SYS_KEY), (char *)raw, n, &RERR);
  rdb_check();
}
static bool cfg_parse_and_apply(const char *text, size_t n, const char *self_addr, config_t *cfg)
{
  char *s = malloc(n + 1);
  memcpy(s, text, n);
  s[n] = '\0';
  uint64_t epoch = cfg->epoch;
  uint8_t phase = cfg->phase;
  uint8_t m = 0;
  char *old = NULL, *newv = NULL, *line = strtok(s, "\n");
  while (line)
  {
    if (!strncmp(line, "epoch=", 6))
      epoch = strtoull(line + 6, NULL, 10);
    else if (!strncmp(line, "phase=", 6))
    {
      const char *ph = line + 6;
      if (!strcmp(ph, "old"))
        phase = PH_OLDONLY;
      else if (!strcmp(ph, "joint"))
        phase = PH_JOINT;
      else if (!strcmp(ph, "new"))
        phase = PH_NEWONLY;
    }
    else if (!strncmp(line, "old=", 4))
      old = line + 4;
    else if (!strncmp(line, "new=", 4))
      newv = line + 4;
    line = strtok(NULL, "\n");
  }
  if (old && strstr(old, self_addr))
    m |= MF_OLD;
  if (newv && strstr(newv, self_addr))
    m |= MF_NEW;
  if (m == 0 && !old && !newv)
    m = cfg->member_flags;
  cfg->epoch = epoch;
  cfg->phase = phase;
  cfg->member_flags = m;
  free(s);
  return true;
}

// ---------- Replies ----------
static void send_promise(int fd, const struct sockaddr_in *cli, const uint8_t *key, uint16_t klen,
                         const ballot_t *promised, bool has_acc, const ballot_t *acc_b,
                         const uint8_t *acc_v, uint32_t acc_vlen, const header_t *req, const config_t *cfg, hlc_t *hlc)
{
  uint8_t buf[2000];
  size_t off = 0;
  header_t h = *req;
  hlc_tick(hlc);
  h.msg_type = MSG_PROMISE;
  h.key_len = klen;
  h.value_len = has_acc ? acc_vlen : 0;
  h.epoch = cfg->epoch;
  h.reserved = reserved_from(cfg->phase, cfg->member_flags);
  h.hlc_physical_ms = hlc->physical_ms;
  h.hlc_logical = hlc->logical;
  off += header_enc(buf + off, &h);
  memcpy(buf + off, key, klen);
  off += klen;
  uint8_t b24[24];
  ballot_enc(b24, promised);
  memcpy(buf + off, b24, 24);
  off += 24;
  buf[off++] = has_acc ? 1 : 0;
  if (has_acc)
  {
    ballot_enc(b24, acc_b);
    memcpy(buf + off, b24, 24);
    off += 24;
    be32enc(buf + off, acc_vlen);
    off += 4;
    memcpy(buf + off, acc_v, acc_vlen);
    off += acc_vlen;
  }
  sendto(fd, buf, off, 0, (const struct sockaddr *)cli, sizeof(*cli));
}
static void send_accepted(int fd, const struct sockaddr_in *cli, const uint8_t *key, uint16_t klen,
                          const ballot_t *b, const header_t *req, const config_t *cfg, hlc_t *hlc)
{
  uint8_t buf[800];
  size_t off = 0;
  header_t h = *req;
  hlc_tick(hlc);
  h.msg_type = MSG_ACCEPTED;
  h.key_len = klen;
  h.value_len = 0;
  h.epoch = cfg->epoch;
  h.reserved = reserved_from(cfg->phase, cfg->member_flags);
  h.hlc_physical_ms = hlc->physical_ms;
  h.hlc_logical = hlc->logical;
  off += header_enc(buf + off, &h);
  memcpy(buf + off, key, klen);
  off += klen;
  uint8_t b24[24];
  ballot_enc(b24, b);
  memcpy(buf + off, b24, 24);
  off += 24;
  sendto(fd, buf, off, 0, (const struct sockaddr *)cli, sizeof(*cli));
}
static void send_reject(int fd, const struct sockaddr_in *cli, const uint8_t *key, uint16_t klen,
                        uint32_t reason, const ballot_t *floor, uint64_t cur_epoch,
                        const header_t *req, const config_t *cfg, hlc_t *hlc)
{
  uint8_t buf[800];
  size_t off = 0;
  header_t h = *req;
  hlc_tick(hlc);
  h.msg_type = MSG_REJECT;
  h.key_len = klen;
  h.value_len = 0;
  h.epoch = cfg->epoch;
  h.reserved = reserved_from(cfg->phase, cfg->member_flags);
  h.hlc_physical_ms = hlc->physical_ms;
  h.hlc_logical = hlc->logical;
  off += header_enc(buf + off, &h);
  memcpy(buf + off, key, klen);
  off += klen;
  be32enc(buf + off, reason);
  off += 4;
  uint8_t fb[24] = {0};
  if (floor)
    ballot_enc(fb, floor);
  memcpy(buf + off, fb, 24);
  off += 24;
  be64enc(buf + off, cur_epoch);
  off += 8;
  sendto(fd, buf, off, 0, (const struct sockaddr *)cli, sizeof(*cli));
}
static void send_read_rsp(int fd, const struct sockaddr_in *cli, const uint8_t *key, uint16_t klen,
                          bool has_acc, const ballot_t *acc_b, const uint8_t *acc_v, uint32_t acc_vlen,
                          const header_t *req, const config_t *cfg, hlc_t *hlc)
{
  uint8_t buf[2000];
  size_t off = 0;
  header_t h = *req;
  hlc_tick(hlc);
  h.msg_type = MSG_READ_RSP;
  h.key_len = klen;
  h.value_len = has_acc ? acc_vlen : 0;
  h.epoch = cfg->epoch;
  h.reserved = reserved_from(cfg->phase, cfg->member_flags);
  h.hlc_physical_ms = hlc->physical_ms;
  h.hlc_logical = hlc->logical;
  off += header_enc(buf + off, &h);
  memcpy(buf + off, key, klen);
  off += klen;
  buf[off++] = has_acc ? 1 : 0;
  if (has_acc)
  {
    uint8_t b24[24];
    ballot_enc(b24, acc_b);
    memcpy(buf + off, b24, 24);
    off += 24;
    be32enc(buf + off, acc_vlen);
    off += 4;
    memcpy(buf + off, acc_v, acc_vlen);
    off += acc_vlen;
  }
  sendto(fd, buf, off, 0, (const struct sockaddr *)cli, sizeof(*cli));
}

// ---------- acceptor core ----------
static void compute_floor(rdb_t *r, const uint8_t *key, uint16_t klen,
                          bool *has_p, ballot_t *promised, bool *has_acc, ballot_t *acc_b,
                          uint8_t **acc_v, uint32_t *acc_vlen, ballot_t *floor)
{
  *has_p = load_promise(r, key, klen, promised);
  *has_acc = load_accepted(r, key, klen, acc_b, acc_v, acc_vlen);
  *floor = (ballot_t){0};
  if (*has_p)
    *floor = *promised;
  if (*has_acc && ballot_cmp(acc_b, floor) > 0)
    *floor = *acc_b;
}

static void maybe_apply_config_on_accept(rdb_t *r, const char *self_addr, const uint8_t *key, uint16_t klen, const uint8_t *val, uint32_t vlen, config_t *cfg)
{
  if (klen >= 1 && key[0] == NS_CFG)
  {
    cfg_store_sys(r, (const char *)val, vlen);
    cfg_parse_and_apply((const char *)val, vlen, self_addr, cfg);
    info("[cfg] applied epoch=%llu phase=%u member_flags=%u", (unsigned long long)cfg->epoch, cfg->phase, cfg->member_flags);
  }
}

static void on_prepare(int fd, rdb_t *r, const struct sockaddr_in *cli, const header_t *hdr, const uint8_t *pkt, size_t pklen, const config_t *cfg, hlc_t *hlc)
{
  if (hdr->epoch != cfg->epoch)
  {
    send_reject(fd, cli, pkt + HEADER_WIRE, hdr->key_len, REJ_EPOCH, NULL, cfg->epoch, hdr, cfg, hlc);
    return;
  }
  if (pklen < HEADER_WIRE + hdr->key_len + 24)
    return;
  const uint8_t *key = pkt + HEADER_WIRE, *bptr = key + hdr->key_len;
  ballot_t req_b;
  ballot_dec(bptr, &req_b);
  bool has_p = false, has_acc = false;
  ballot_t promised = {0}, acc_b = {0};
  uint8_t *acc_v = NULL;
  uint32_t acc_vlen = 0;
  ballot_t floor = {0};
  compute_floor(r, key, hdr->key_len, &has_p, &promised, &has_acc, &acc_b, &acc_v, &acc_vlen, &floor);
  if (ballot_cmp(&req_b, &floor) <= 0)
  {
    send_reject(fd, cli, key, hdr->key_len, REJ_BALLOT, &floor, cfg->epoch, hdr, cfg, hlc);
    if (acc_v)
      free(acc_v);
    return;
  }
  store_promise_async(r, key, hdr->key_len, &req_b);
  send_promise(fd, cli, key, hdr->key_len, &req_b, has_acc, &acc_b, acc_v, acc_vlen, hdr, cfg, hlc);
  if (acc_v)
    free(acc_v);
}
static void on_accept(int fd, rdb_t *r, const struct sockaddr_in *cli, const header_t *hdr, const uint8_t *pkt, size_t pklen, config_t *cfg, hlc_t *hlc, const char *self_addr)
{
  if (hdr->epoch != cfg->epoch)
  {
    send_reject(fd, cli, pkt + HEADER_WIRE, hdr->key_len, REJ_EPOCH, NULL, cfg->epoch, hdr, cfg, hlc);
    return;
  }
  if (pklen < HEADER_WIRE + hdr->key_len + 24)
    return;
  const uint8_t *key = pkt + HEADER_WIRE;
  const uint8_t *p = key + hdr->key_len;
  ballot_t b;
  ballot_dec(p, &b);
  p += 24;
  if (pklen < HEADER_WIRE + hdr->key_len + 24 + hdr->value_len)
    return;
  bool has_p = false, has_acc = false;
  ballot_t promised = {0}, acc_b = {0};
  uint8_t *tmp = NULL;
  uint32_t tmp_len = 0;
  ballot_t floor = {0};
  compute_floor(r, key, hdr->key_len, &has_p, &promised, &has_acc, &acc_b, &tmp, &tmp_len, &floor);
  if (tmp)
    free(tmp);
  if (ballot_cmp(&b, &floor) < 0)
  {
    send_reject(fd, cli, key, hdr->key_len, REJ_BALLOT, &floor, cfg->epoch, hdr, cfg, hlc);
    return;
  }
  accept_atomic(r, key, hdr->key_len, &b, p, hdr->value_len);
  maybe_apply_config_on_accept(r, self_addr, key, hdr->key_len, p, hdr->value_len, cfg);
  send_accepted(fd, cli, key, hdr->key_len, &b, hdr, cfg, hlc);
}
static void on_read(int fd, rdb_t *r, const struct sockaddr_in *cli, const header_t *hdr, const uint8_t *pkt, size_t pklen, const config_t *cfg, hlc_t *hlc)
{
  if (hdr->epoch != cfg->epoch)
  {
    send_reject(fd, cli, pkt + HEADER_WIRE, hdr->key_len, REJ_EPOCH, NULL, cfg->epoch, hdr, cfg, hlc);
    return;
  }
  if (pklen < HEADER_WIRE + hdr->key_len)
    return;
  const uint8_t *key = pkt + HEADER_WIRE;
  ballot_t acc_b = {0};
  uint8_t *acc_v = NULL;
  uint32_t acc_vlen = 0;
  bool has_acc = load_accepted(r, key, hdr->key_len, &acc_b, &acc_v, &acc_vlen);
  send_read_rsp(fd, cli, key, hdr->key_len, has_acc, &acc_b, acc_v, acc_vlen, hdr, cfg, hlc);
  if (acc_v)
    free(acc_v);
}
static void handle_packet(int fd, rdb_t *r, const uint8_t *pkt, size_t pklen, const struct sockaddr_in *cli, config_t *cfg, hlc_t *hlc, const char *self_addr)
{
  header_t h;
  if (!header_dec(pkt, pklen, &h))
    return;
  hlc_merge(hlc, h.hlc_physical_ms, h.hlc_logical);
  switch (h.msg_type)
  {
  case MSG_PREPARE:
    on_prepare(fd, r, cli, &h, pkt, pklen, cfg, hlc);
    break;
  case MSG_ACCEPT:
    on_accept(fd, r, cli, &h, pkt, pklen, cfg, hlc, self_addr);
    break;
  case MSG_READ:
    on_read(fd, r, cli, &h, pkt, pklen, cfg, hlc);
    break;
  default:
    break;
  }
}

// ---------- tiny helpers ----------
typedef struct
{
  struct sockaddr_in sa;
  uint8_t flags;
} peer_t;
typedef struct
{
  peer_t *arr;
  int n;
} peers_t;
static int quorum(int n) { return n / 2 + 1; }
static int count_flags(peers_t P, uint8_t mask)
{
  int c = 0;
  for (int i = 0; i < P.n; i++)
    if (P.arr[i].flags & mask)
      c++;
  return c;
}
static int find_peer(peers_t P, const struct sockaddr_in *from)
{
  for (int i = 0; i < P.n; i++)
    if (P.arr[i].sa.sin_addr.s_addr == from->sin_addr.s_addr && P.arr[i].sa.sin_port == from->sin_port)
      return i;
  return -1;
}
static char *build_ns_key(char ns, const char *user /*may be NULL*/, size_t *out_len)
{
  size_t n = user ? strlen(user) : 0;
  char *s = malloc(n + 1);
  s[0] = ns;
  if (n)
    memcpy(s + 1, user, n);
  if (out_len)
    *out_len = n + 1;
  return s;
}

// ---------- shared client ops (read_fast / prepare) ----------
typedef struct
{
  uint64_t epoch;
  uint8_t phase;
} membership_state_t;
typedef struct
{
  bool has;
  ballot_t b;
  uint8_t *v;
  uint32_t vlen;
} optread_t;

static void send_all(int fd, peers_t P, const uint8_t *buf, size_t len)
{
  for (int i = 0; i < P.n; i++)
    sendto(fd, buf, len, 0, (struct sockaddr *)&P.arr[i].sa, sizeof(P.arr[i].sa));
}

static bool read_fast(int fd, peers_t P, const char *raw_key, membership_state_t *ms, optread_t *out)
{
  size_t klen = strlen(raw_key);
  uint8_t pkt[1024];
  header_t h = {0};
  hlc_t hlc = {.physical_ms = now_ms(), .logical = 0};
  h.msg_type = MSG_READ;
  h.key_len = (uint16_t)klen;
  h.value_len = 0;
  h.epoch = ms->epoch ? ms->epoch : 1;
  h.proposer_id = (uint64_t)getpid();
  h.proposer_age = 0;
  hlc_tick(&hlc);
  h.hlc_physical_ms = hlc.physical_ms;
  h.hlc_logical = hlc.logical;
  size_t off = 0;
  off += header_enc(pkt + off, &h);
  memcpy(pkt + off, raw_key, klen);
  off += klen;
  send_all(fd, P, pkt, off);

  int hitsOld = 0, hitsNew = 0;
  int qOld = quorum(count_flags(P, MF_OLD)), qNew = quorum(count_flags(P, MF_NEW));
  ballot_t best = (ballot_t){0};
  uint8_t *bestv = NULL;
  uint32_t bestlen = 0;
  for (int i = 0; i < P.n; i++)
  {
    uint8_t buf[2048];
    struct sockaddr_in from;
    socklen_t slen = sizeof(from);
    ssize_t rd = recvfrom(fd, buf, sizeof(buf), 0, (struct sockaddr *)&from, &slen);
    if (rd < 0)
      continue;
    header_t rh;
    if (!header_dec(buf, rd, &rh))
      continue;
    if (rh.msg_type == MSG_REJECT)
    {
      size_t p = HEADER_WIRE + rh.key_len;
      if (p + 4 + 24 + 8 <= (size_t)rd)
      {
        uint32_t reason = be32dec(buf + p);
        p += 4;
        uint64_t cur_epoch = be64dec(buf + p + 24);
        if (reason == REJ_EPOCH)
        {
          ms->epoch = cur_epoch;
          return false;
        }
      }
    }
    else if (rh.msg_type == MSG_READ_RSP)
    {
      int idx = find_peer(P, &from);
      uint8_t flags = (idx >= 0) ? P.arr[idx].flags : (rh.reserved & (MF_OLD | MF_NEW));
      if (flags & MF_OLD)
        hitsOld++;
      if (flags & MF_NEW)
        hitsNew++;
      size_t p = HEADER_WIRE + rh.key_len;
      if (p + 1 > (size_t)rd)
        continue;
      uint8_t has = buf[p++];
      if (!has)
        continue;
      ballot_t ab;
      ballot_dec(buf + p, &ab);
      p += 24;
      uint32_t vlen = be32dec(buf + p);
      p += 4;
      if (p + vlen > (size_t)rd)
        continue;
      if (ballot_cmp(&ab, &best) > 0)
      {
        free(bestv);
        bestv = malloc(vlen);
        memcpy(bestv, buf + p, vlen);
        bestlen = vlen;
        best = ab;
      }
      ms->phase = phase_from_reserved(rh.reserved);
      ms->epoch = rh.epoch ? rh.epoch : ms->epoch;
    }
  }
  bool ok = false;
  if (ms->phase == PH_OLDONLY)
    ok = (hitsOld >= qOld);
  else if (ms->phase == PH_NEWONLY)
    ok = (hitsNew >= qNew);
  else
    ok = (hitsOld >= qOld && hitsNew >= qNew);
  if (!ok)
  {
    free(bestv);
    return false;
  }
  out->has = bestlen > 0;
  out->b = best;
  out->v = bestv;
  out->vlen = bestlen;
  return true;
}

typedef struct
{
  int old_hits, new_hits;
  ballot_t adopted_b;
  uint8_t *adopted_v;
  uint32_t adopted_vlen;
  ballot_t max_conf;
  int rej_epoch;
} prep_res_t;

static bool phase1_prepare(int fd, peers_t P, const char *raw_key, ballot_t b1, membership_state_t *ms, prep_res_t *out)
{
  memset(out, 0, sizeof(*out));
  size_t klen = strlen(raw_key);
  uint8_t pkt[1024], b24[24];
  header_t h = {0};
  hlc_t hlc = {.physical_ms = now_ms(), .logical = 0};
  h.msg_type = MSG_PREPARE;
  h.key_len = (uint16_t)klen;
  h.value_len = 0;
  h.epoch = ms->epoch ? ms->epoch : 1;
  h.proposer_id = b1.proposer_id;
  h.proposer_age = 0;
  hlc_tick(&hlc);
  h.hlc_physical_ms = hlc.physical_ms;
  h.hlc_logical = hlc.logical;
  size_t off = 0;
  off += header_enc(pkt + off, &h);
  memcpy(pkt + off, raw_key, klen);
  off += klen;
  ballot_enc(b24, &b1);
  memcpy(pkt + off, b24, 24);
  off += 24;
  send_all(fd, P, pkt, off);

  int qOld = quorum(count_flags(P, MF_OLD)), qNew = quorum(count_flags(P, MF_NEW));
  for (int i = 0; i < P.n; i++)
  {
    uint8_t buf[2048];
    struct sockaddr_in from;
    socklen_t slen = sizeof(from);
    ssize_t rd = recvfrom(fd, buf, sizeof(buf), 0, (struct sockaddr *)&from, &slen);
    if (rd < 0)
      continue;
    header_t rh;
    if (!header_dec(buf, rd, &rh))
      continue;
    uint8_t flags = (find_peer(P, &from) >= 0) ? P.arr[find_peer(P, &from)].flags : (rh.reserved & (MF_OLD | MF_NEW));
    if (rh.msg_type == MSG_PROMISE)
    {
      if (flags & MF_OLD)
        out->old_hits++;
      if (flags & MF_NEW)
        out->new_hits++;
      size_t p = HEADER_WIRE + rh.key_len;
      p += 24;
      if (p + 1 > (size_t)rd)
        continue;
      uint8_t has = buf[p++];
      if (has)
      {
        ballot_t ab;
        ballot_dec(buf + p, &ab);
        p += 24;
        uint32_t vlen = be32dec(buf + p);
        p += 4;
        if (p + vlen > (size_t)rd)
          continue;
        if (ballot_cmp(&ab, &out->adopted_b) > 0)
        {
          free(out->adopted_v);
          out->adopted_v = malloc(vlen);
          memcpy(out->adopted_v, buf + p, vlen);
          out->adopted_vlen = vlen;
          out->adopted_b = ab;
        }
      }
      ms->phase = phase_from_reserved(rh.reserved);
      ms->epoch = rh.epoch ? rh.epoch : ms->epoch;
    }
    else if (rh.msg_type == MSG_REJECT)
    {
      size_t p = HEADER_WIRE + rh.key_len;
      if (p + 4 + 24 + 8 <= (size_t)rd)
      {
        uint32_t reason = be32dec(buf + p);
        p += 4;
        ballot_t cb;
        ballot_dec(buf + p, &cb);
        p += 24;
        uint64_t cur_epoch = be64dec(buf + p);
        if (reason == REJ_EPOCH)
        {
          out->rej_epoch = 1;
          ms->epoch = cur_epoch;
        }
        if (ballot_cmp(&cb, &out->max_conf) > 0)
          out->max_conf = cb;
      }
    }
  }
  if (ms->phase == PH_OLDONLY)
    return out->old_hits >= qOld;
  if (ms->phase == PH_NEWONLY)
    return out->new_hits >= qNew;
  return (out->old_hits >= qOld && out->new_hits >= qNew);
}

// ---------- client ops (1-RTT accept; kv/cfg wrappers) ----------
static bool accept_phase(int fd, peers_t P, const char *raw_key, const uint8_t *val, uint32_t vlen, ballot_t b, membership_state_t *ms)
{
  size_t klen = strlen(raw_key);
  uint8_t pkt[2048], b24[24];
  header_t h = {0};
  hlc_t hlc = {.physical_ms = now_ms(), .logical = 0};
  h.msg_type = MSG_ACCEPT;
  h.key_len = (uint16_t)klen;
  h.value_len = vlen;
  h.epoch = ms->epoch ? ms->epoch : 1;
  h.proposer_id = b.proposer_id;
  h.proposer_age = 0;
  hlc_tick(&hlc);
  h.hlc_physical_ms = hlc.physical_ms;
  h.hlc_logical = hlc.logical;
  size_t off = 0;
  off += header_enc(pkt + off, &h);
  memcpy(pkt + off, raw_key, klen);
  off += klen;
  ballot_enc(b24, &b);
  memcpy(pkt + off, b24, 24);
  off += 24;
  memcpy(pkt + off, val, vlen);
  off += vlen;
  send_all(fd, P, pkt, off);
  int accOld = 0, accNew = 0;
  int qOld = quorum(count_flags(P, MF_OLD)), qNew = quorum(count_flags(P, MF_NEW));
  ballot_t maxc = (ballot_t){0};
  int rejEpoch = 0;
  for (int i = 0; i < P.n; i++)
  {
    uint8_t buf[1024];
    struct sockaddr_in from;
    socklen_t slen = sizeof(from);
    ssize_t rd = recvfrom(fd, buf, sizeof(buf), 0, (struct sockaddr *)&from, &slen);
    if (rd < 0)
      continue;
    header_t rh;
    if (!header_dec(buf, rd, &rh))
      continue;
    int idx = find_peer(P, &from);
    uint8_t flags = (idx >= 0) ? P.arr[idx].flags : (rh.reserved & (MF_OLD | MF_NEW));
    if (rh.msg_type == MSG_ACCEPTED)
    {
      if (flags & MF_OLD)
        accOld++;
      if (flags & MF_NEW)
        accNew++;
      ms->phase = phase_from_reserved(rh.reserved);
      ms->epoch = rh.epoch ? rh.epoch : ms->epoch;
    }
    else if (rh.msg_type == MSG_REJECT)
    {
      size_t p = HEADER_WIRE + rh.key_len;
      if (p + 4 + 24 + 8 <= (size_t)rd)
      {
        uint32_t reason = be32dec(buf + p);
        p += 4;
        ballot_t cb;
        ballot_dec(buf + p, &cb);
        p += 24;
        uint64_t cur_epoch = be64dec(buf + p);
        if (reason == REJ_EPOCH)
        {
          rejEpoch = 1;
          ms->epoch = cur_epoch;
        }
        if (ballot_cmp(&cb, &maxc) > 0)
          maxc = cb;
      }
    }
  }
  bool ok = false;
  if (ms->phase == PH_OLDONLY)
    ok = (accOld >= qOld);
  else if (ms->phase == PH_NEWONLY)
    ok = (accNew >= qNew);
  else
    ok = (accOld >= qOld && accNew >= qNew);
  if (!ok && rejEpoch)
    return false;
  return ok;
}

static ballot_t zbal(void)
{
  ballot_t z = {0};
  return z;
}

// learn config (epoch/phase) from 'c'
static bool fetch_config(int fd, peers_t *P, membership_state_t *ms)
{
  char cfgk[2] = {NS_CFG, '\0'};
  optread_t or = {0};
  if (!read_fast(fd, *P, cfgk, ms, &or))
  {
    ballot_t floor = zbal();
    ballot_t b = {.epoch = ms->epoch ? ms->epoch : 1, .proposer_id = (uint64_t)getpid()};
    hlc_t h = {.physical_ms = now_ms(), .logical = 0};
    fold_hlc(&b, &h, &floor);
    prep_res_t pr = {0};
    if (!phase1_prepare(fd, *P, cfgk, b, ms, &pr))
    {
      if (pr.adopted_v)
        free(pr.adopted_v);
      return false;
    }
    if (pr.adopted_vlen == 0)
    {
      if (pr.adopted_v)
        free(pr.adopted_v);
      return false;
    }
    free(pr.adopted_v); // epoch/phase gleaned from headers already
  }
  else
  {
    if (or.v)
      free(or.v);
  }
  return true;
}

// cache of floors (client-side) — minimal
typedef struct
{
  char *key;
  ballot_t floor;
} cache_entry_t;
static cache_entry_t *CACHE = NULL;
static size_t CN = 0, CCAP = 0;
static ballot_t cache_get(const char *k)
{
  for (size_t i = 0; i < CN; i++)
    if (!strcmp(CACHE[i].key, k))
      return CACHE[i].floor;
  return zbal();
}
static void cache_bump(const char *k, const ballot_t *b)
{
  for (size_t i = 0; i < CN; i++)
    if (!strcmp(CACHE[i].key, k))
    {
      if (ballot_cmp(b, &CACHE[i].floor) > 0)
        CACHE[i].floor = *b;
      return;
    }
  if (CN == CCAP)
  {
    CCAP = CCAP ? CCAP * 2 : 16;
    CACHE = realloc(CACHE, CCAP * sizeof(*CACHE));
  }
  CACHE[CN].key = strdup(k);
  CACHE[CN].floor = *b;
  CN++;
}

// KV ops
static void kv_set(peers_t *P, int fd, const char *user_key, const char *value)
{
  size_t n;
  char *raw = build_ns_key(NS_DATA, user_key, &n);
  membership_state_t ms = {.epoch = 1, .phase = PH_OLDONLY};
  fetch_config(fd, P, &ms);
  ballot_t floor = cache_get(raw);
  hlc_t hlc = {.physical_ms = now_ms(), .logical = 0};
  ballot_t b_try = {.epoch = ms.epoch, .proposer_id = (uint64_t)getpid()};
  hlc_tick(&hlc);
  fold_hlc(&b_try, &hlc, &floor);
  if (accept_phase(fd, *P, raw, (const uint8_t *)value, (uint32_t)strlen(value), b_try, &ms))
  {
    printf("1-RTT: accepted\n");
    cache_bump(raw, &b_try);
    free(raw);
    return;
  }
  // fallback
  for (int rounds = 3; rounds > 0; rounds--)
  {
    prep_res_t pr = {0};
    if (!phase1_prepare(fd, *P, raw, b_try, &ms, &pr))
    {
      if (pr.rej_epoch)
        fetch_config(fd, P, &ms);
      if (pr.max_conf.counter || pr.max_conf.epoch || pr.max_conf.proposer_id)
      {
        bump_after(&b_try, &pr.max_conf);
        cache_bump(raw, &pr.max_conf);
      }
      else
        b_try.counter++;
      if (pr.adopted_v)
        free(pr.adopted_v);
      continue;
    }
    const uint8_t *chosen = (pr.adopted_vlen > 0) ? pr.adopted_v : (const uint8_t *)value;
    uint32_t clen = (pr.adopted_vlen > 0) ? pr.adopted_vlen : (uint32_t)strlen(value);
    ballot_t b2 = b_try;
    b2.counter++;
    for (int a = 3; a > 0; a--)
    {
      if (accept_phase(fd, *P, raw, chosen, clen, b2, &ms))
      {
        printf("accepted\n");
        cache_bump(raw, &b2);
        if (pr.adopted_v)
          free(pr.adopted_v);
        free(raw);
        return;
      }
      b2.counter++;
    }
    if (pr.adopted_v)
      free(pr.adopted_v);
  }
  fprintf(stderr, "SET failed\n");
  free(raw);
}
static void kv_get(peers_t *P, int fd, const char *user_key)
{
  size_t n;
  char *raw = build_ns_key(NS_DATA, user_key, &n);
  membership_state_t ms = {.epoch = 1, .phase = PH_OLDONLY};
  fetch_config(fd, P, &ms);
  optread_t or = {0};
  if (read_fast(fd, *P, raw, &ms, &or))
  {
    if (or.has)
    {
      printf("Value: %.*s\n", (int)or.vlen, or.v);
      free(or.v);
      free(raw);
      return;
    }
    else
    {
      printf("No value\n");
      free(raw);
      return;
    }
  }
  // fallback
  ballot_t floor = cache_get(raw);
  ballot_t b = {.epoch = ms.epoch, .proposer_id = (uint64_t)getpid()};
  hlc_t h = {.physical_ms = now_ms(), .logical = 0};
  fold_hlc(&b, &h, &floor);
  prep_res_t pr = {0};
  if (!phase1_prepare(fd, *P, raw, b, &ms, &pr))
  {
    if (pr.adopted_v)
      free(pr.adopted_v);
    fprintf(stderr, "GET failed\n");
    free(raw);
    return;
  }
  if (pr.adopted_vlen > 0)
  {
    printf("Value: %.*s\n", (int)pr.adopted_vlen, pr.adopted_v);
    cache_bump(raw, &pr.adopted_b);
  }
  else
    printf("No value\n");
  if (pr.adopted_v)
    free(pr.adopted_v);
  free(raw);
}

// CFG ops use key 'c'
static void cfg_set_cli(peers_t *P, int fd, const char *cfg_text)
{
  char k[2] = {NS_CFG, '\0'};
  membership_state_t ms = {.epoch = 1, .phase = PH_OLDONLY};
  fetch_config(fd, P, &ms);
  ballot_t floor = zbal();
  hlc_t hlc = {.physical_ms = now_ms(), .logical = 0};
  ballot_t b_try = {.epoch = ms.epoch, .proposer_id = (uint64_t)getpid()};
  hlc_tick(&hlc);
  fold_hlc(&b_try, &hlc, &floor);
  if (accept_phase(fd, *P, k, (const uint8_t *)cfg_text, (uint32_t)strlen(cfg_text), b_try, &ms))
  {
    printf("config accepted\n");
    return;
  }
  for (int rounds = 3; rounds > 0; rounds--)
  {
    prep_res_t pr = {0};
    if (!phase1_prepare(fd, *P, k, b_try, &ms, &pr))
    {
      if (pr.rej_epoch)
        fetch_config(fd, P, &ms);
      if (pr.max_conf.counter || pr.max_conf.epoch || pr.max_conf.proposer_id)
        bump_after(&b_try, &pr.max_conf);
      else
        b_try.counter++;
      if (pr.adopted_v)
        free(pr.adopted_v);
      continue;
    }
    const uint8_t *chosen = (pr.adopted_vlen > 0) ? pr.adopted_v : (const uint8_t *)cfg_text;
    uint32_t clen = (pr.adopted_vlen > 0) ? pr.adopted_vlen : (uint32_t)strlen(cfg_text);
    ballot_t b2 = b_try;
    b2.counter++;
    for (int a = 3; a > 0; a--)
    {
      if (accept_phase(fd, *P, k, chosen, clen, b2, &ms))
      {
        printf("config accepted\n");
        if (pr.adopted_v)
          free(pr.adopted_v);
        return;
      }
      b2.counter++;
    }
    if (pr.adopted_v)
      free(pr.adopted_v);
  }
  fprintf(stderr, "config set failed\n");
}
static void cfg_get_cli(peers_t *P, int fd)
{
  char k[2] = {NS_CFG, '\0'};
  membership_state_t ms = {.epoch = 1, .phase = PH_OLDONLY};
  fetch_config(fd, P, &ms);
  optread_t or = {0};
  if (read_fast(fd, *P, k, &ms, &or))
  {
    if (or.has)
    {
      printf("%.*s\n", (int)or.vlen, or.v);
      free(or.v);
      return;
    }
    else
    {
      printf("(empty)\n");
      return;
    }
  }
  ballot_t floor = zbal();
  ballot_t b = {.epoch = ms.epoch, .proposer_id = (uint64_t)getpid()};
  hlc_t h = {.physical_ms = now_ms(), .logical = 0};
  fold_hlc(&b, &h, &floor);
  prep_res_t pr = {0};
  if (!phase1_prepare(fd, *P, k, b, &ms, &pr))
  {
    if (pr.adopted_v)
      free(pr.adopted_v);
    fprintf(stderr, "cfg get failed\n");
    return;
  }
  if (pr.adopted_vlen > 0)
  {
    printf("%.*s\n", (int)pr.adopted_vlen, pr.adopted_v);
  }
  else
    printf("(empty)\n");
  if (pr.adopted_v)
    free(pr.adopted_v);
}

// ---------- acceptor bootstrap from seeds (read 'c') ----------
static void acceptor_bootstrap_from_seeds(rdb_t *r, const char *self_addr, peers_t seeds, config_t *cfg)
{
  if (seeds.n <= 0)
    return;
  int fd = open_sock_client();
  membership_state_t ms = {.epoch = cfg->epoch ? cfg->epoch : 1, .phase = cfg->phase};
  if (!fetch_config(fd, &seeds, &ms))
  {
    close(fd);
    return;
  }
  // fetch full value text:
  char k[2] = {NS_CFG, '\0'};
  optread_t or = {0};
  if (read_fast(fd, seeds, k, &ms, &or) && or.has)
  {
    cfg_store_sys(r, (const char *)or.v, or.vlen);
    cfg_parse_and_apply((const char *)or.v, or.vlen, self_addr, cfg);
    info("[bootstrap] learned cfg epoch=%llu phase=%u", (unsigned long long)cfg->epoch, cfg->phase);
    free(or.v);
  }
  close(fd);
}

// ---------- dump (debug) ----------
static void dump_db(const char *path)
{
  rdb_t *r = rdb_open(path);
  rocksdb_iterator_t *it = rocksdb_create_iterator_cf(r->db, r->ro, r->cf_state);
  rocksdb_iter_seek_to_first(it);
  while (rocksdb_iter_valid(it))
  {
    size_t klen = 0;
    const char *k = rocksdb_iter_key(it, &klen);
    size_t vlen = 0;
    const char *v = rocksdb_iter_value(it, &vlen);
    printf("key=%.*s\n", (int)klen, k);
    if (klen >= 2 && k[0] == 'a' && k[1] == ':')
    {
      if (vlen >= 28)
      {
        ballot_t b;
        ballot_dec((const uint8_t *)v, &b);
        uint32_t len = be32dec((const uint8_t *)v + 24);
        printf("  [ACCEPTED] ballot=(%llu,%llu,%llu) vlen=%u\n",
               (unsigned long long)b.epoch, (unsigned long long)b.counter, (unsigned long long)b.proposer_id, len);
        if (28 + len <= vlen)
          printf("  value='%.*s'\n", (int)len, v + 28);
      }
    }
    else if (klen >= 2 && k[0] == 'p' && k[1] == ':')
    {
      if (vlen == 24)
        printf("  [PROMISE] raw ballot len=24\n");
    }
    rocksdb_iter_next(it);
  }
  rocksdb_iter_destroy(it);

  size_t n = 0;
  char *cfg = rocksdb_get_cf(r->db, r->ro, r->cf_sys, CONFIG_SYS_KEY, (size_t)strlen(CONFIG_SYS_KEY), &n, &RERR);
  if (RERR)
  {
    free(RERR);
    RERR = NULL;
  }
  if (cfg)
  {
    printf("\n[CF_SYS cfg]\n%.*s\n", (int)n, cfg);
    free(cfg);
  }
  rdb_close(r);
}

// ---------- main ----------
static void usage(const char *p)
{
  fprintf(stderr,
          "Usage:\n"
          "  %s acceptor --db <path> --bind <ip:port> [--seed ip:port ...]\n"
          "  %s kv set <key> <value> <seed1> [seed..]\n"
          "  %s kv get <key>         <seed1> [seed..]\n"
          "  %s cfg set \"<cfg_text>\" <seed1> [seed..]\n"
          "  %s cfg get               <seed1> [seed..]\n"
          "  %s dump --db <path>\n",
          p, p, p, p, p, p);
}

int main(int argc, char **argv)
{
  if (argc < 2)
  {
    usage(argv[0]);
    return 1;
  }
  const char *mode = argv[1];

  // -------- acceptor mode --------
  if (!strcmp(mode, "acceptor"))
  {
    const char *db = "./paxon.db";
    const char *ip = "0.0.0.0";
    uint16_t port = 9000;
    peers_t seeds = {0};
    // parse args
    for (int i = 2; i < argc; i++)
    {
      if (!strcmp(argv[i], "--db") && i + 1 < argc)
        db = argv[++i];
      else if (!strcmp(argv[i], "--bind") && i + 1 < argc)
      {
        const char *s = argv[++i];
        const char *c = strrchr(s, ':');
        if (!c)
          die("--bind ip:port");
        static char ipb[64];
        size_t n = (size_t)(c - s);
        if (n >= sizeof(ipb))
          die("ip too long");
        memcpy(ipb, s, n);
        ipb[n] = '\0';
        ip = strdup(ipb);
        unsigned long p = strtoul(c + 1, NULL, 10);
        if (!p || p > 65535)
          die("port");
        port = (uint16_t)p;
      }
      else if (!strcmp(argv[i], "--seed") && i + 1 < argc)
      {
        // count remaining seeds quickly
        int start = i + 1, cnt = 0;
        while (start + cnt < argc && argv[start + cnt][0] != '-')
          cnt++;
        if (cnt == 0)
          die("--seed needs at least one ip:port");
        seeds.arr = calloc(cnt, sizeof(peer_t));
        seeds.n = cnt;
        for (int j = 0; j < cnt; j++)
        {
          char *s = strdup(argv[start + j]);
          char *c = strrchr(s, ':');
          if (!c)
            die("bad seed");
          *c = '\0';
          seeds.arr[j].sa.sin_family = AF_INET;
          inet_pton(AF_INET, s, &seeds.arr[j].sa.sin_addr);
          seeds.arr[j].sa.sin_port = htons(atoi(c + 1));
          seeds.arr[j].flags = MF_OLD | MF_NEW;
          free(s);
        }
        i += cnt;
      }
      else
      {
        usage(argv[0]);
        return 2;
      }
    }

    rdb_t *r = rdb_open(db);
    int udp = make_udp_socket(ip, port);
    config_t cfg = {.epoch = 1, .phase = PH_OLDONLY, .member_flags = MF_OLD};
    char *raw = NULL;
    size_t rn = 0;
    char self_addr[96];
    snprintf(self_addr, sizeof(self_addr), "%s:%u", ip, port);
    if (cfg_load_sys(r, &raw, &rn))
    {
      cfg_parse_and_apply(raw, rn, self_addr, &cfg);
      free(raw);
    }
    else if (seeds.n > 0)
    {
      acceptor_bootstrap_from_seeds(r, self_addr, seeds, &cfg);
    }
    hlc_t hlc = {.physical_ms = now_ms(), .logical = 0};
    info("Acceptor %s:%u epoch=%llu phase=%u member_flags=%u db=%s",
         ip, port, (unsigned long long)cfg.epoch, cfg.phase, cfg.member_flags, db);

    poller_t poll;
    if (poller_init(&poll, udp) < 0)
      die("poller_init: %s", strerror(errno));
    uint8_t buf[2500];
    for (;;)
    {
      int n = poller_wait(&poll, -1);
      if (n < 0)
      {
        if (errno == EINTR)
          continue;
        die("poller_wait: %s", strerror(errno));
      }
      if (n == 0)
        continue;
      struct sockaddr_in cli;
      socklen_t slen = sizeof(cli);
      ssize_t rd = recvfrom(udp, buf, sizeof(buf), 0, (struct sockaddr *)&cli, &slen);
      if (rd < 0)
      {
        if (errno == EAGAIN || errno == EWOULDBLOCK)
          continue;
        perror("recvfrom");
        continue;
      }
      handle_packet(udp, r, buf, (size_t)rd, &cli, &cfg, &hlc, self_addr);
    }
    // unreachable
    rdb_close(r);
    close(udp);
    if (seeds.arr)
      free(seeds.arr);
    return 0;
  }

  // -------- dump mode --------
  if (!strcmp(mode, "dump"))
  {
    const char *db = NULL;
    for (int i = 2; i < argc; i++)
    {
      if (!strcmp(argv[i], "--db") && i + 1 < argc)
        db = argv[++i];
    }
    if (!db)
    {
      usage(argv[0]);
      return 2;
    }
    dump_db(db);
    return 0;
  }

  // -------- CLI modes --------
  if (!strcmp(mode, "kv") || !strcmp(mode, "cfg"))
  {
    if (argc < 3)
    {
      usage(argv[0]);
      return 2;
    }
    const char *op = argv[2];
    int fd = open_sock_client();

    // collect seeds from the tail
    int first_seed_index = 0;
    peers_t P = {0};

    if (!strcmp(mode, "kv"))
    {
      if (!strcmp(op, "set"))
      {
        if (argc < 6)
        {
          usage(argv[0]);
          return 2;
        }
        const char *key = argv[3], *val = argv[4];
        first_seed_index = 5;
        int cnt = argc - first_seed_index;
        if (cnt <= 0)
          die("need seeds");
        P.arr = calloc(cnt, sizeof(peer_t));
        P.n = cnt;
        for (int i = 0; i < cnt; i++)
        {
          char *s = strdup(argv[first_seed_index + i]);
          char *c = strrchr(s, ':');
          if (!c)
            die("bad seed");
          *c = '\0';
          P.arr[i].sa.sin_family = AF_INET;
          inet_pton(AF_INET, s, &P.arr[i].sa.sin_addr);
          P.arr[i].sa.sin_port = htons(atoi(c + 1));
          P.arr[i].flags = MF_OLD | MF_NEW;
          free(s);
        }
        kv_set(&P, fd, key, val);
      }
      else if (!strcmp(op, "get"))
      {
        if (argc < 5)
        {
          usage(argv[0]);
          return 2;
        }
        const char *key = argv[3];
        first_seed_index = 4;
        int cnt = argc - first_seed_index;
        if (cnt <= 0)
          die("need seeds");
        P.arr = calloc(cnt, sizeof(peer_t));
        P.n = cnt;
        for (int i = 0; i < cnt; i++)
        {
          char *s = strdup(argv[first_seed_index + i]);
          char *c = strrchr(s, ':');
          if (!c)
            die("bad seed");
          *c = '\0';
          P.arr[i].sa.sin_family = AF_INET;
          inet_pton(AF_INET, s, &P.arr[i].sa.sin_addr);
          P.arr[i].sa.sin_port = htons(atoi(c + 1));
          P.arr[i].flags = MF_OLD | MF_NEW;
          free(s);
        }
        kv_get(&P, fd, key);
      }
      else
      {
        usage(argv[0]);
        return 2;
      }
    }
    else
    { // cfg
      if (!strcmp(op, "set"))
      {
        if (argc < 5)
        {
          usage(argv[0]);
          return 2;
        }
        const char *cfg_text = argv[3];
        first_seed_index = 4;
        int cnt = argc - first_seed_index;
        if (cnt <= 0)
          die("need seeds");
        P.arr = calloc(cnt, sizeof(peer_t));
        P.n = cnt;
        for (int i = 0; i < cnt; i++)
        {
          char *s = strdup(argv[first_seed_index + i]);
          char *c = strrchr(s, ':');
          if (!c)
            die("bad seed");
          *c = '\0';
          P.arr[i].sa.sin_family = AF_INET;
          inet_pton(AF_INET, s, &P.arr[i].sa.sin_addr);
          P.arr[i].sa.sin_port = htons(atoi(c + 1));
          P.arr[i].flags = MF_OLD | MF_NEW;
          free(s);
        }
        cfg_set_cli(&P, fd, cfg_text);
      }
      else if (!strcmp(op, "get"))
      {
        if (argc < 4)
        {
          usage(argv[0]);
          return 2;
        }
        first_seed_index = 3;
        int cnt = argc - first_seed_index;
        if (cnt <= 0)
          die("need seeds");
        P.arr = calloc(cnt, sizeof(peer_t));
        P.n = cnt;
        for (int i = 0; i < cnt; i++)
        {
          char *s = strdup(argv[first_seed_index + i]);
          char *c = strrchr(s, ':');
          if (!c)
            die("bad seed");
          *c = '\0';
          P.arr[i].sa.sin_family = AF_INET;
          inet_pton(AF_INET, s, &P.arr[i].sa.sin_addr);
          P.arr[i].sa.sin_port = htons(atoi(c + 1));
          P.arr[i].flags = MF_OLD | MF_NEW;
          free(s);
        }
        cfg_get_cli(&P, fd);
      }
      else
      {
        usage(argv[0]);
        return 2;
      }
    }

    if (P.arr)
      free(P.arr);
    close(fd);
    return 0;
  }

  usage(argv[0]);
  return 2;
}
