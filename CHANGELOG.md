# Changelog

All notable changes to pg_backup_auditor are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/).

## [Unreleased]

### Fixed

- pg_probackup statuses DONE, MERGING, MERGED, DELETING and DELETED are now recognized. Previously they were reported as OK, so a backup with an interrupted merge was counted as restorable.
- A backup whose status or type cannot be read from tool metadata is now reported as UNKNOWN and flagged by `check`, instead of being treated as an OK FULL backup.
- `check --backup-id` with an ID that does not exist now fails with `Backup not found` and exit code 1 instead of reporting `Result: OK`.
- `check` now exits with code 2 when no backup was eligible for validation (previously 0).
- `--no-color` was rejected by every command (exit code 4). It is now accepted anywhere on the command line, and colors are off automatically when output is not a terminal, so scripts no longer receive escape codes.
- Meson build from a clean clone failed at `meson setup`: `meson.build` installed `docs/DEVELOPER.md`, which is not part of the repository.
- pgBackRest backups with page checksum errors are now detected. The flag is read from `"backup-error":true` in `backup.info`, where pgBackRest records it; the previous check looked for a `backup-error=y` line in `backup.manifest`, which pgBackRest never writes. Such backups are shown as WARNING and reported as an error by `check`.
- The WAL check between consecutive backups (`audit` Coverage, `check` WAL between backups) reported OK when fewer than two backups could be compared, i.e. when nothing was checked. It now reports NOT CHECKED with the number of backups found. Only completed backups (OK, DONE or WARNING) are compared; ERROR, CORRUPT, ORPHAN and RUNNING backups no longer split the range, which left their own LSN range unchecked. The WAL inside the LSN range of every backup between the first and the last is now checked as well, since recovery from an earlier backup replays it from the archive in both archive and stream mode; before, a missing segment there was not reported by `audit`. The OK line names the first and last backup compared, and the `check` note about stream backups no longer claims that their WAL is not archived.
- `pg_backup_auditor help` failed with `Unknown command`. It now prints the general usage, and `help COMMAND` prints the usage of that command.
- WAL segment names were computed wrongly for LSNs from 1/0 on, i.e. on any cluster that has written more than 4 GB of WAL: `check` reported every segment a backup needs as missing (`0000000100000000000002FE` instead of `0000000100000002000000FE`), reported missing segments between backups and an archive gap after every `...FF` segment, and `--level=full` reported page address mismatches in segment headers. Names now follow PostgreSQL for every WAL segment size, and `audit` uses the segment size of the archive instead of 16 MB.
- On a catalog with several instances or tools, `check` and `audit` used the WAL archive of the first backup found for every backup, and compared backups of different instances in the WAL check between backups. In a mixed catalog pgBackRest backups were checked against the pg_probackup archive. Each instance (pg_probackup instance, pgBackRest stanza) now has its own WAL archive and its own WAL section in the output; pgBackRest WAL is reported as NOT CHECKED. An explicit `--wal-archive` still applies to all backups.
- `check --level=checksums` did not check the files of pg_probackup backups: it expected a field that `backup_content.control` does not have, so every file was skipped. Files are now checked as `pg_probackup validate` does: each file written to the backup must exist with the recorded size and CRC-32C, compressed files included; in incremental backups files unchanged since the parent are skipped, but a missing file written to the backup is reported; files of external directories are checked too. `global/pg_control` is checked for presence and size only. For backups made by pg_probackup 2.0.22-2.0.24, which record CRC-32, the CRC is not compared and a warning says so.
- When the WAL archive of pg_probackup archive-mode backups was missing or could not be read, `check` and `audit` silently skipped WAL checks and reported OK, although such backups cannot be restored: the files are restored, but PostgreSQL fails at startup without WAL up to the stop LSN. `check --level=checksums` now reports `WAL archive not found` (or `cannot be read`) with the expected path for each such backup and for the archive; `audit` marks their chains BROKEN (a FULL backup) or WARNING (an incremental), shows the archive as NOT FOUND and names it in the verdict. A pg_probackup backup outside the catalog layout reports the archive location as unknown. An unreadable `--wal-archive` is an error too. The archive of stream backups is still checked only when `--wal-archive` is given.
- pgBackRest backups in the default configuration were reported as FAILED by `check --level=checksums`: files are compressed one by one (`PG_VERSION.gz`), but they were looked up without the extension and reported as missing, and at the default level `pg_control` and `PG_VERSION` were reported missing as well. Files of DIFF and INCR backups unchanged since a prior backup were looked up in the backup itself instead of the backup holding them. Files are now located as pgBackRest stores them: with the compression extension, in bundles (`repo-bundle`), as block incremental files (`repo-block`), or in the prior backup, and are checked against the SHA1 of the stored file, so no decompression is needed. A missing bundle is reported once. `info` now shows the compression of pgBackRest backups.
- Backup timestamps were read in the time zone of the auditing host and the zone written in the metadata was dropped, so on a host in another zone than the server the times were shifted, and with pg_basebackup start and end came from different clocks, which distorted durations, RPO gap, intervals and duration anomalies. The zone is now taken into account: the UTC offset of pg_probackup, the zone of pg_basebackup `START TIME` (numeric, `UTC`/`GMT`, or an abbreviation from PostgreSQL's `Default` set). An ambiguous or unknown abbreviation, or a missing zone, is reported with a warning.
- An incremental pg_basebackup backup (PostgreSQL 17+) required the WAL of its parent: `INCREMENTAL FROM LSN`, the start of the parent, was taken as the start of the backup's own WAL range, so `check --level=checksums` reported the parent's segments as missing. The backup now needs only the WAL from its own start to its stop LSN, as after `pg_combinebackup`.
- For tar-format pg_basebackup backups (`-Ft`), `backup_manifest` was looked up inside `base.tar`, while pg_basebackup writes it beside it: every such backup was reported with `backup_manifest does not contain Timeline or Start-LSN`, without a stop LSN and an end time. The manifest is now read beside `base.tar` (and still from inside the tar when there is none beside it).
- WAL inside tar-format pg_basebackup backups was not checked, while `check` reported `WAL not verified ... database/pg_wal/ missing`, a pg_probackup path, after trying to open `pg_wal.tar` as a directory; WAL fetched into `base.tar` (`-X fetch`) was shown as WAL mode `none`. Such WAL is now reported as `WAL not checked: it is inside pg_wal.tar` (or `base.tar`), and `-X fetch` backups are shown as `embedded`. Unpacking tar archives is planned together with decompression.
- `list` columns were shifted for backup IDs longer than 20 characters, such as pgBackRest differential and incremental labels. The BACKUP ID column now widens to the longest ID in the directory, tree indentation included.
- `check --backup-id` checked the WAL archives of all instances in the directory, so a gap or a missing archive of another instance was reported for the selected backup and changed the exit code. Only the archive of the selected backup is checked now. When the same ID exists in several instances, each of these backups is checked; before, only the first one was.
- `audit` did not check that the WAL archive holds the WAL of each archive-mode backup itself, from its start to its stop LSN, and reported such a chain as restorable while `check` reported the missing segments. A FULL backup without its own WAL now makes the chain BROKEN, an incremental one DEGRADED, with the first missing segment shown under the chain status.
- `check` reported an error for an intact incremental backup whose parent has status CORRUPT, ORPHAN or another unusable status. The backup itself can still be restored with a good copy of the parent; it now gets the warning `Chain broken: parent backup ... cannot be restored from this catalog`.
- pg_basebackup backups taken with `-X none` keep an empty `pg_wal/`, and without `--wal-archive` it was taken as their WAL archive: `check` reported every segment the backup needs as missing and `audit` marked the chain BROKEN. Only an external archive is used now; without one, `check` reports `WAL not checked: no WAL archive found`.
- `audit` reported a pgBackRest chain as restorable when the directory of a backup was gone but `backup.info` still listed it. Such a FULL backup now makes the chain BROKEN, an incremental one DEGRADED, with `backup directory not found` under the chain status.
- `check --level=checksums` reported `Backup validation: passed` for a pg_basebackup backup without `backup_manifest`, although no file was checked. It now reports `File checksums not checked: no backup_manifest`. The `Total size` line of `list` uses the same size format as the rest of the output.
- WAL segments compressed by pg_probackup `archive-push --compress` (`<segment>.gz`, the only WAL compression pg_probackup supports) were not seen: `check --level=checksums` reported every segment as missing and `audit` marked the chains BROKEN. Such segments are now found; `check` reports `WAL headers not checked: N segments are compressed (.gz)`, as they are not decompressed. Partial files (`.partial`, `.gz.partial`) are still not taken as segments. At `--level=full` warnings of the archive-wide header check are shown and counted instead of being dropped.
- After a timeline switch, `check --level=full` reported `timeline mismatch (header=1, backup expects 2)` for the first segment of the new timeline and failed, although PostgreSQL restores from it: the segment starts with pages of the parent timeline. The expected timeline of such a segment is now taken from the timeline history file. If the header shows a switch and the history file is not in the archive, this is an error, `timeline switch from 1 to 2, 00000002.history not found, cannot be restored`.
- A plain-format pg_basebackup backup without `backup_label` cannot be restored, but was accepted when `backup_manifest` was present: `list` showed the time of the run as its start time and `audit` reported it as restorable. The same happened to the data directory of a standby made with `pg_basebackup -R`. `check` now reports `Missing backup_label`, the start time is left empty and the directory name is used as the ID. `audit` marks a pg_basebackup chain BROKEN when the backup lacks `backup_label`, `global/pg_control` or `base/` (an interrupted `pg_basebackup --no-clean` has no `pg_control`), with the missing file under the chain status. The README note that `pg_combinebackup` output has no `backup_label` was wrong and is removed: it has one and is checked as any other backup.

### Changed

- `check` skips MERGING and MERGED backups with a hint to rerun `pg_probackup merge`, and DELETING / DELETED backups, in addition to ERROR / CORRUPT.
- `audit` and `stat` treat OK, DONE and WARNING as usable backups. In `audit`, a FULL backup in any other status except RUNNING marks its chain BROKEN.
- `list --status` accepts the new statuses; `stat` STORAGE lists every status present in the catalog.
- README exit code table now matches the implementation (code 3 is not used).
- ROADMAP rewritten around milestones: correctness (v0.4.0), per-cluster foundation (v0.5.0), Barman, more backup tools and parallel checks (v0.6.0), cloud storage (v0.7.0). README links to it instead of keeping its own plan.
- Times are shown in one format in every command: the output starts with `Times are local to this host (ZONE)`, and every timestamp carries its UTC offset, including the START TIME and END TIME columns of `list`, which are 7 characters wider. README has a new Time zones section.
- A missing WAL segment between backups, or a gap in the WAL archive, is now a warning, not an error: every backup is still restorable, only point-in-time recovery across the gap is not possible. Previously `check` failed on the WAL between a FULL backup and its incremental, which their restore does not need. `check` reports `WAL between backups` (formerly `WAL restore chain`) and `WAL archive has gaps` as WARNING, `audit` reports Coverage as GAPS with verdict WARNING.
- `audit` reports anomalies (unusual size or duration) as NOTICE and no longer turns the verdict into WARNING because of them: a healthy catalog got WARNING and exit code 2 when one backup was twice as fast as the others. The verdict is followed by the number of notices.
- Durations are shown in the largest units that fit, with seconds below an hour (`12s`, `1m 5s`, `2h 10m`). `audit` rounded them to minutes, so short backups were reported as `took 0m (2.2x faster than avg 0m)`.
- Backup sizes read the same in every command. `audit` and `stat` add the WAL stored in backups to their totals and now show it apart (`12.0 MB (data 10.0 MB, WAL 2.0 MB)`), as `list` does in its SIZE and WAL SIZE columns; the `stat` column is called `Size (data + WAL)`. `list` printed sizes with two decimals and only in MB or GB; all commands now use one decimal in the largest unit that fits.

### Removed

- `audit` no longer prints the `Cleanup: ... of WAL segments can be safely removed` line. The estimate compared LSNs across clusters and timelines, counted every segment as 16 MB and could include the segment a backup starts in, so following it could delete WAL needed for restore. WAL cleanup advice will return once WAL is analyzed per cluster.

### Infrastructure

- CI split into a fast set run on every push (Ubuntu 24.04 + GCC, macOS + Clang, meson build, sanitizers, integration tests) and a full set for pull requests to `main`. The PostgreSQL version axis is dropped from CI: the code includes no PostgreSQL headers and the tests do not use a server.
- macOS CI moved from the retired `macos-14` runner image to `macos-26`, release builds to `macos-15`. Release binaries keep macOS 14 as the minimum version.
- New Makefile targets: `check-all` (Makefile and meson builds plus unit tests) and `test-sanitize`.
- CLI tests (pytest, `tests/cli`) run the built binary and check exit codes and messages; `make test-cli`, a `cli` test in meson, and a step in the fast CI set. Python and pytest are needed only for these tests.
- PostgreSQL is no longer a build dependency: `pg_config` and PostgreSQL include paths are removed from both the Makefile and meson builds. The code never included PostgreSQL headers. Meson setup previously failed on hosts where `pg_config` reports a server include directory that is not installed (for example the GitHub Ubuntu runner).

## [0.3.1] - 2026-06-22

### Fixed

- `audit` anomaly detection: entries with zero or negative duration (structurally invalid `end_time <= start_time` from broken `backup_label` timestamps) no longer pollute the per-(tool, type) baseline. They previously inflated the average duration to unrealistic values and caused legitimate short backups to display astronomical multipliers (`51742.8x faster than avg`).

### Changed

- README lead rewritten to open with the DBA's question ("Will your PostgreSQL backups actually restore?") instead of a tool-centric description. Adds an explicit "Read-only by design" paragraph so users can safely point the tool at a production catalog.
- New README section **How to** with eight task-shaped recipes: fleet health check, investigating a specific backup, finding the last valid backup before an incident, capacity planning, comparing timings before/after a PostgreSQL upgrade, seeing the shape of backup history, finding orphaned backups, full WAL archive validation.
- New README section **Historical Analysis** documenting what retrospective analysis the tool already provides and its stateless-by-design boundaries.
- Roadmap: added `--since` / `--before` time-range filters as a planned v0.4.0 feature.

### Infrastructure

- New release workflow (`.github/workflows/release.yml`): pre-built binaries for `linux-x86_64` and `macos-arm64` are attached automatically to every published GitHub release. Triggered on `release: published`; also supports `workflow_dispatch` for manual re-uploads or dry-runs against existing tags. Ubuntu 22.04 is used as the Linux build host so the resulting binary's glibc requirement is broad enough for most production servers.

## [0.3.0] - 2026-06-16

### Added

- **`stat` command**: aggregate statistics across the entire backup collection
  - Per-(tool, type, instance) table: count, average interval between backups, total/avg size, average duration, success rate
  - STORAGE section: counts and sizes by status; WAL archive volume per day per tool/instance (auto-detected pg_probackup archive path)
  - DATABASE GROWTH TREND section: net change between first and last FULL backup plus monthly rate; robust to intermediate WAL noise in stream-mode pg_basebackup; for capacity planning
  - INCREMENTAL EFFICIENCY section: average size of DELTA/PAGE/PTRACK/INCREMENTAL backups as % of FULL size
  - Command example: `pg_backup_auditor stat -B /backup`
- **Anomaly detection in `audit` command**: Identifies backups with unusual sizes or durations (3 new unit tests)
  - Size anomalies: backups >2x average (always enabled)
  - Duration anomalies: backups >2x faster/slower than average
  - Small backups: <0.5x average (optional via `--detect-size-small` flag)
  - Statistics calculated separately per (tool, type) combination
  - Anomalies reported with actual value, average, and multiplier
  - Command example: `pg_backup_auditor audit -B /backup --detect-size-small`
- **`*_from_string` helpers** for `BackupTool`, `BackupStatus`, `ValidationLevel`: case-insensitive parsing paired with the existing `*_to_string` converters
- **`parse_string_option` helper** in arg_parser: collapses the recurring "duplicate check + assign + set seen" boilerplate in CLI option handling
- **`src/common/backup_chain.c`**: shared chain-grouping module extracted from cmd_check and cmd_audit (eliminates ~280 lines of duplication)

### Changed

- `detect_anomalies()` signature updated: added `bool detect_size_small` parameter
- Test count: 247 (added 3 anomaly detection tests, previously 244)
- Logging initialization centralized in `pg_backup_auditor_init()` (removed redundant `log_init()` calls from each command)
- Exit codes unified to standard Unix convention: 0 = success, 1 = general error, 2 = validation failed, 4 = invalid arguments

### Fixed

- pg_probackup metadata parsing: added boundary check after `strncmp()` in `parse_control_line()` so keys like `timeline` no longer match prefixed values like `timelineid`
- Meson test build broken since May 2026: added missing `test_anomaly_detection.c` and its dependencies (`cmd_audit.c`, `cmd_help.c`, `arg_parser.c`) to `tests/unit/meson.build`

---

## [0.2.0] - 2026-04-16

### Added

- **Unit tests for CRC32C and structure validators** — added 13 new tests covering crc32c_update(), pg_basebackup/pg_probackup/pgbackrest structure validation, and file utilities (244 total tests)
- **`audit` command**: per-chain status, oldest/latest recovery point, RPO gap, orphaned backups, WAL archive coverage and size, disk usage, overall verdict (OK / WARNING / CRITICAL)
- **WAL mode in `list`**: new `WAL` column with tool-specific labels — `stream`/`archive` (pg_probackup), `embedded`/`none` (pg_basebackup, derived from `pg_wal/` presence), `archive` (pgBackRest)
- **WAL mode in `info`**: `WAL Mode` field in the POSTGRESQL section
- **WAL mode in `audit`**: per-chain WAL mode (`stream`, `archive`, or `mixed` if members differ)
- **`tool_version` for pgBackRest**: extracted from `backup.info` (`backrest-version` field)
- **PG version column in `list`**
- **Tree display in `list`**: backup chains shown with UTF-8 box-drawing (├─ / └─ / │); orphaned backups in a separate section
- **pg_basebackup 17+ incremental chain linking**: post-scan LSN matching — `INCREMENTAL FROM LSN` in `backup_label` matched against `start_lsn` of parent
- **`--no-recurse` / `-R`**: alias for `--max-depth=0`; directory header shows absolute path
- **`check`: chain-grouped output** — FULL backup with its incrementals displayed as a unit
- **`info`: new fields** — Parent Backup, Backup From (primary/standby), Compression
- **pg_probackup**: `from-replica` field parsed (`true` → standby, `false` → primary); `compress-alg` displayed (suppressed when `none`)
- **PG18 in CI matrix** (Ubuntu 22.04/24.04)

### Fixed

- Directory header showed raw relative path (e.g. `../backup`) — now resolved via `realpath()`
- Spurious `[WARNING] Failed to parse backup metadata` when scanning broad directories — demoted to debug
- `postgresql-server-dev` removed from CI — package pulled llvm/clang (~500 MB) as a hard dependency on Ubuntu 24, `--no-install-recommends` was ineffective
- **Code review fixes**:
  - CRC32C table duplication — extracted to `crc32c.c/crc32c.h`, removed from `file_utils.c` and `wal_validator.c`
  - `get_json_value()` returned pointer to static buffer — now uses caller-supplied buf/bufsize
  - `atoi()` in `ini_get_int()` doesn't handle overflow/non-numeric input — replaced with `strtol()` and proper error checking
  - `popen()` shell injection via tar filename — replaced with `fork()/execvp()` in `pg_basebackup tar_popen()`
  - WAL segment search O(n×m) — replaced with binary search in `segment_exists_in_archive()`
  - `stop_lsn` incorrectly set from `CHECKPOINT LOCATION` — now comes from `backup_manifest` End-LSN only
- **pg_basebackup enhancements**:
  - `backup_manifest` now extracted from tar archives (PG13+) for real `stop_lsn`
  - External WAL archive auto-detection via standard relative paths (../archive, ../wal_archive, etc.)

---

## [0.1.0] - 2026-04-06

First public release.

### Adapters

- **pg_basebackup**: plain and tar format detection (gz, bz2, xz, lz4); metadata from `backup_label`; `backup_manifest` self-checksum validation (SHA256 + CRC32C); `pg_combinebackup` output detected (listed with status ERROR — manifest-only parsing not yet implemented)
- **pg_probackup 2.5**: FULL, DELTA, PAGE, PTRACK backup types; archive and stream modes; metadata from `backup.control`; CRC32C per-file checksums from `backup_content.control`; chain validation (FULL → DELTA/PAGE/PTRACK)
- **pgBackRest**: FULL, DIFF, INCR types; metadata from `backup.manifest` (INI format) and `backup.info` (JSON); SHA1 per-file checksums from `[target:file]`; `backup-error` detection; chain validation via `backup-prior`

### Commands

- **`list`**: scan a backup directory tree, display backups grouped by subdirectory; filter by `--type` and `--status`; sort by `--sort-by` (start_time, end_time, name, size) with `--reverse`; global `--limit`; `--max-depth` recursion control; unknown option values produce an error
- **`check`**: validate backups at four cumulative levels — `basic` (structure + chain), `standard` (metadata consistency), `checksums` (per-file checksums + WAL), `full` (archive-wide WAL header scan); `--backup-id` to validate a single backup; `--wal-archive` for external WAL
- **`info`**: detailed output for a single backup — timing, storage, PostgreSQL metadata (LSN, timeline, WAL range, backup method)
- **`help`**: per-command usage with examples

### Validation

- **Structure checks** — per-tool required files and directories:
  - pg_basebackup: `base/`, `global/pg_control`, `PG_VERSION`, `backup_label`/`backup_manifest`; `pg_wal/` or `pg_wal.tar*` for stream backups
  - pg_probackup: `database/`, `database/database_map`, `database/global/pg_control`, `database/PG_VERSION` (FULL only), `database/backup_label` (archive mode), `database/pg_wal/` (stream mode)
  - pgBackRest: `backup.manifest`, `manifest.copy`, `pg_data/global/pg_control`, `pg_data/PG_VERSION`; `backup-error=y` flagged as error
- **Metadata checks**: backup_id presence, status, timestamps, LSN range (start ≤ stop), timeline
- **Checksum validation**: pg_basebackup SHA256/CRC32C from `backup_manifest`; pg_probackup CRC32C from `backup_content.control`; pgBackRest SHA1 from `backup.manifest [target:file]`
- **Chain validation**: incremental/differential backups verified against their parent; orphaned backups detected

### WAL

- Archive scanner: segment enumeration, LSN arithmetic, timeline handling
- Availability check: required segments present for backup LSN range
- Continuity check: no gaps in archive sequence
- Restore chain check: WAL bridges between consecutive backups
- Header validation: `xlp_magic`, `XLP_LONG_HEADER`, `xlp_tli`, `xlp_pageaddr`
- WAL segment size auto-detected from segment headers (1 MB – 1 GB)
- Stream backups scanned automatically (`database/pg_wal/`, `pg_wal/`, `pg_wal.tar*`)
- Auto-detection of WAL archive path for archive-mode backups

### Build and testing

- Makefile and Meson build systems
- CI: Ubuntu 22.04, Ubuntu 24.04, macOS 14; PostgreSQL 14–18 (PG18 Linux only); GCC and Clang; memory leak check with Valgrind
- 217 unit tests, 100% pass rate
- `--no-color` global flag

### Known Limitations

See [README — Known Limitations](README.md#known-limitations).

## [0.1.0-alpha] - 2026-01-08

Initial infrastructure: project structure, Makefile, logging, string and file utilities, adapter registry, fs_scanner, CLI skeleton (list, check, info), 25 unit tests.
