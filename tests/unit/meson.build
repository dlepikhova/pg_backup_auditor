# Unit tests

# Common source files needed for tests
test_common_sources = files(
  '../../src/common/string_utils.c',
  '../../src/common/logging.c',
  '../../src/common/file_utils.c',
  '../../src/common/crc32c.c',
  '../../src/common/xlog.c',
  '../../src/common/ini_parser.c',
  '../../src/common/sha256.c',
  '../../src/common/sha1.c',
  '../../src/common/arg_parser.c',
  '../../src/common/backup_chain.c',
  '../../src/common/wal_archive_group.c',
  '../../src/common/backup_time.c',
  '../../src/scanner/fs_scanner.c',
  '../../src/adapters/adapter_registry.c',
  '../../src/adapters/pg_basebackup.c',
  '../../src/adapters/pg_probackup.c',
  '../../src/adapters/pgbackrest.c',
  '../../src/cli/cmd_audit.c',
  '../../src/cli/cmd_help.c',
  '../../src/validator/backup_validator.c',
  '../../src/validator/wal_validator.c',
  '../../src/validator/pg_probackup_validator.c',
  '../../src/validator/pg_basebackup_validator.c',
  '../../src/validator/pgbackrest_validator.c',
)

# Test sources
test_sources = files(
  'test_runner.c',
  'test_string_utils.c',
  'test_adapter_registry.c',
  'test_anomaly_detection.c',
  'test_pg_basebackup.c',
  'test_pgbackrest.c',
  'test_sorting.c',
  'test_xlog.c',
  'test_ini_parser.c',
  'test_wal_validator.c',
  'test_backup_validator.c',
  'test_fs_scanner.c',
  'test_pg_probackup.c',
  'test_crc32c.c',
  'test_pg_basebackup_validator.c',
  'test_pg_probackup_validator.c',
  'test_pgbackrest_validator.c',
  'test_file_utils.c',
  'test_arg_parser.c',
  'test_backup_chain.c',
)

# Build test runner
test_runner = executable('test_runner',
  test_sources + test_common_sources,
  include_directories: inc_dirs,
  c_args: c_args,
  # Same warnings as the Makefile test build (-Wall -Wextra): libcheck's
  # ck_assert macros use GNU variadic extensions rejected by -Wpedantic
  override_options: ['warning_level=2'],
  dependencies: [check_dep, deps],
)

# Register test
test('unit tests', test_runner)
