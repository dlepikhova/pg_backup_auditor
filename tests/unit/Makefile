# Makefile for unit tests

# Compiler settings
CC = clang
CFLAGS = -std=c11 -Wall -Wextra -Werror -g
CFLAGS += -I../../include
# Header dependency tracking: recompile when included headers change
CFLAGS += -MMD -MP
# Suppress warning from libcheck headers about GNU extensions
CFLAGS += -Wno-gnu-zero-variadic-macro-arguments

# Coverage support
ifeq ($(COVERAGE),1)
    CFLAGS += --coverage
    LDFLAGS_COVERAGE = --coverage
endif

# Sanitizer support; any UB report fails the run.
# ASan hangs during runtime init on recent macOS with Apple clang,
# so macOS defaults to UBSan only; Linux runs ASan + UBSan.
ifeq ($(shell uname -s),Darwin)
    SANITIZERS ?= undefined
else
    SANITIZERS ?= address,undefined
endif
ifeq ($(SANITIZE),1)
    CFLAGS += -fsanitize=$(SANITIZERS) -fno-sanitize-recover=undefined -fno-omit-frame-pointer
    LDFLAGS_COVERAGE += -fsanitize=$(SANITIZERS)
endif

# Libraries
LDFLAGS = -lcheck -lm -lpthread $(LDFLAGS_COVERAGE)

# Check if pkg-config is available for libcheck
PKG_CONFIG := $(shell which pkg-config 2>/dev/null)
ifneq ($(PKG_CONFIG),)
    CHECK_CFLAGS := $(shell pkg-config --cflags check 2>/dev/null)
    CHECK_LDFLAGS := $(shell pkg-config --libs check 2>/dev/null)
    ifneq ($(CHECK_CFLAGS),)
        CFLAGS += $(CHECK_CFLAGS)
        LDFLAGS = $(CHECK_LDFLAGS) $(LDFLAGS_COVERAGE)
    endif
endif

# Source files from main project
COMMON_SRCS = ../../src/common/string_utils.c \
              ../../src/common/logging.c \
              ../../src/common/file_utils.c \
              ../../src/common/crc32c.c \
              ../../src/common/xlog.c \
              ../../src/common/ini_parser.c \
              ../../src/common/sha256.c \
              ../../src/common/sha1.c \
              ../../src/common/arg_parser.c \
              ../../src/common/backup_chain.c \
              ../../src/common/wal_archive_group.c \
              ../../src/common/backup_time.c \
              ../../src/scanner/fs_scanner.c \
              ../../src/adapters/adapter_registry.c \
              ../../src/adapters/pg_basebackup.c \
              ../../src/adapters/pg_probackup.c \
              ../../src/adapters/pgbackrest.c \
              ../../src/cli/cmd_audit.c \
              ../../src/cli/cmd_help.c \
              ../../src/validator/backup_validator.c \
              ../../src/validator/wal_validator.c \
              ../../src/validator/pg_probackup_validator.c \
              ../../src/validator/pg_basebackup_validator.c \
              ../../src/validator/pgbackrest_validator.c

# Test source files
TEST_SRCS = test_runner.c \
            test_string_utils.c \
            test_adapter_registry.c \
            test_anomaly_detection.c \
            test_pg_basebackup.c \
            test_pgbackrest.c \
            test_sorting.c \
            test_xlog.c \
            test_ini_parser.c \
            test_wal_validator.c \
            test_backup_validator.c \
            test_fs_scanner.c \
            test_pg_probackup.c \
            test_crc32c.c \
            test_pg_basebackup_validator.c \
            test_pg_probackup_validator.c \
            test_pgbackrest_validator.c \
            test_file_utils.c \
            test_arg_parser.c \
            test_backup_chain.c

# Object files
COMMON_OBJS = $(COMMON_SRCS:.c=.o)
TEST_OBJS = $(TEST_SRCS:.c=.o)

# Test executable
TEST_RUNNER = test_runner

.PHONY: all clean run

all: $(TEST_RUNNER)

$(TEST_RUNNER): $(TEST_OBJS) $(COMMON_OBJS)
	$(CC) -o $@ $^ $(LDFLAGS)

%.o: %.c
	$(CC) $(CFLAGS) -c -o $@ $<

clean:
	rm -f $(TEST_OBJS) $(COMMON_OBJS) $(TEST_RUNNER)
	rm -f $(TEST_OBJS:.o=.d) $(COMMON_OBJS:.o=.d)

run: $(TEST_RUNNER)
	./$(TEST_RUNNER)

# Include auto-generated dependency files (created by -MMD -MP)
-include $(TEST_OBJS:.o=.d)
-include $(COMMON_OBJS:.o=.d)
