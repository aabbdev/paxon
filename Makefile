# Paxon — CASPaxos single-binary (acceptor + CLI)
# ------------------------------------------------
# Targets:
#   make            # build (auto-detect macOS/Linux link flags)
#   make debug      # build with -O0 -g
#   make clean
#   make install    # install to $(PREFIX)/bin (default: /usr/local)
#   make uninstall
#
# Convenience run targets (override vars on the command line):
#   make run-acceptor BIND=127.0.0.1:9000 DB=./db1 SEEDS="127.0.0.1:9001 127.0.0.1:9002"
#   make kv-set KEY=foo VAL=bar SEEDS="127.0.0.1:9000 127.0.0.1:9001 127.0.0.1:9002"
#   make kv-get KEY=foo SEEDS="127.0.0.1:9000 127.0.0.1:9001 127.0.0.1:9002"
#   make cfg-set CFG='epoch=1\nphase=old\nold=127.0.0.1:9000,127.0.0.1:9001' SEEDS="127.0.0.1:9000 127.0.0.1:9001"
#   make cfg-get SEEDS="127.0.0.1:9000 127.0.0.1:9001"

# ---- Toolchain ----
CC      ?= cc
CSTD    ?= -std=c11
WARN    ?= -Wall -Wextra -Werror=implicit-function-declaration -Wno-unused-parameter
OPT     ?= -O2
CFLAGS  ?= $(CSTD) $(WARN) $(OPT)

# Allow users to point to a non-standard RocksDB install:
#   make ROCKSDB_PREFIX=/opt/homebrew
ifdef ROCKSDB_PREFIX
  INCLUDES += -I$(ROCKSDB_PREFIX)/include
  LDFLAGS  += -L$(ROCKSDB_PREFIX)/lib
endif

# Try common Homebrew prefixes automatically on macOS
UNAME_S := $(shell uname -s)
ifeq ($(UNAME_S),Darwin)
  ifneq ($(wildcard /opt/homebrew/include/rocksdb/c.h),)
    INCLUDES += -I/opt/homebrew/include
    LDFLAGS  += -L/opt/homebrew/lib
  else ifneq ($(wildcard /usr/local/include/rocksdb/c.h),)
    INCLUDES += -I/usr/local/include
    LDFLAGS  += -L/usr/local/lib
  endif
endif

# Link libs differ slightly by platform
ifeq ($(UNAME_S),Darwin)
  LIBS += -lrocksdb -lsnappy -llz4 -lzstd -lbz2 -lz -lpthread -lc++
else
  LIBS += -lrocksdb -lz -lbz2 -lsnappy -llz4 -lzstd -lpthread -ldl
endif

# Output
BIN     := paxon
SRC     := paxon.c
OBJ     := $(SRC:.c=.o)

PREFIX  ?= /usr/local

.PHONY: all clean debug install uninstall run-acceptor kv-set kv-get cfg-set cfg-get

all: $(BIN)

debug: CFLAGS := $(CSTD) $(WARN) -O0 -g
debug: clean $(BIN)

$(BIN): $(OBJ)
	$(CC) $(CFLAGS) $(INCLUDES) -o $@ $^ $(LDFLAGS) $(LIBS)

%.o: %.c
	$(CC) $(CFLAGS) $(INCLUDES) -c -o $@ $<

clean:
	rm -f $(OBJ) $(BIN)

install: $(BIN)
	install -d $(DESTDIR)$(PREFIX)/bin
	install -m 0755 $(BIN) $(DESTDIR)$(PREFIX)/bin/$(BIN)

uninstall:
	rm -f $(DESTDIR)$(PREFIX)/bin/$(BIN)

# --------------- Convenience runners ---------------

# Acceptors
# Usage:
#   make run-acceptor BIND=127.0.0.1:9000 DB=./db1 SEEDS="127.0.0.1:9001 127.0.0.1:9002"
BIND  ?= 127.0.0.1:9000
DB    ?= ./paxon.db
SEEDS ?=
# Expand to "--seed <list...>" if SEEDS not empty
ifneq ($(strip $(SEEDS)),)
  SEED_FLAGS := --seed $(SEEDS)
endif

run-acceptor: $(BIN)
	./$(BIN) acceptor --db "$(DB)" --bind "$(BIND)" $(SEED_FLAGS)

# KV ops
#   make kv-set KEY=foo VAL=bar SEEDS="ip1:port ip2:port"
kv-set: $(BIN)
	@if [ -z "$(KEY)" ] || [ -z "$(VAL)" ] || [ -z "$(SEEDS)" ]; then \
	  echo "Usage: make kv-set KEY=<k> VAL=<v> SEEDS=\"ip:port ...\""; exit 2; fi
	./$(BIN) kv set "$(KEY)" "$(VAL)" $(SEEDS)

#   make kv-get KEY=foo SEEDS="ip1:port ip2:port"
kv-get: $(BIN)
	@if [ -z "$(KEY)" ] || [ -z "$(SEEDS)" ]; then \
	  echo "Usage: make kv-get KEY=<k> SEEDS=\"ip:port ...\""; exit 2; fi
	./$(BIN) kv get "$(KEY)" $(SEEDS)

# Config ops
#   make cfg-set CFG='epoch=1\nphase=old\nold=127.0.0.1:9000,127.0.0.1:9001' SEEDS="..."
cfg-set: $(BIN)
	@if [ -z "$(CFG)" ] || [ -z "$(SEEDS)" ]; then \
	  echo "Usage: make cfg-set CFG='<cfg_text>' SEEDS=\"ip:port ...\""; exit 2; fi
	./$(BIN) cfg set "$(CFG)" $(SEEDS)

#   make cfg-get SEEDS="ip:port ..."
cfg-get: $(BIN)
	@if [ -z "$(SEEDS)" ]; then \
	  echo "Usage: make cfg-get SEEDS=\"ip:port ...\""; exit 2; fi
	./$(BIN) cfg get $(SEEDS)
