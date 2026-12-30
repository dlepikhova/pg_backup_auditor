# pg_backup_auditor

**Will your PostgreSQL backups actually restore?** See at a glance whether every backup across your fleet is healthy and recoverable — chains intact, checksums valid, WAL coverage in place — with one report across `pg_basebackup`, `pg_probackup`, and `pgBackRest`. No more switching between tool-specific outputs and home-grown scripts to answer the same question.

**Read-only by design.** pg_backup_auditor never writes to the backup catalog, manifests, WAL files, or status flags. Safe to point at production — it only reads what the backup tools have already written.

## Features

- **Three adapters**: pg_basebackup, pg_probackup 2.5, pgBackRest (more coming)
- **Backup listing** with filtering by tool/status, sorting, WAL mode column, tree display for chains
- **Detailed backup info**: timing, storage, PostgreSQL metadata (LSN, timeline, WAL mode)
- **Backup audit**: per-chain recovery points, RPO gap, orphaned backups, WAL coverage, disk usage
- **Backup statistics**: per-(tool, type) counts, average size/duration, success rate, average interval between backups; storage and WAL volume per day; database growth trend from FULL backups; incremental efficiency vs FULL
- **Backup validation** with 4 levels (basic → standard → checksums → full):
  - Level 1 (basic): on-disk structure — required files and directories, backup chain integrity
  - Level 2 (standard): metadata consistency — timestamps, LSN range, timeline, pg version
  - Level 3 (checksums): per-file checksums + WAL availability, continuity, WAL between backups, header validation
  - Level 4 (full): archive-wide WAL header scan (detects segment swaps outside backup LSN ranges)
- **Per-tool structure checks**:
  - pg_basebackup: `base/`, `global/pg_control`, `PG_VERSION`, `backup_label`/`backup_manifest`; `pg_wal/` or `pg_wal.tar*` (stream mode)
  - pg_probackup: `database/`, `database/database_map`, `database/global/pg_control`, `database/PG_VERSION` (FULL only), `database/backup_label` (archive mode), `database/pg_wal/` (stream mode)
  - pgBackRest: `backup.manifest`, `backup-error` detection, `pg_control` and `PG_VERSION` in the repository (compressed, bundled or in a prior backup), `manifest.copy`
- **Per-file checksum validation**:
  - pg_basebackup: SHA256 and CRC32C from `backup_manifest` + manifest self-checksum
  - pg_probackup: CRC32C from `backup_content.control`
  - pgBackRest: every file of `backup.manifest` `[target:file]` against its SHA1, as stored in the repository: compressed, bundled (`repo-bundle`), block incremental (`repo-block`), or in the prior backup a DIFF/INCR file refers to
- **Chain validation**: pg_probackup (FULL/DELTA/PAGE/PTRACK) and pgBackRest (FULL/DIFF/INCR)
- **STREAM backup WAL**: embedded `database/pg_wal/` and `pg_wal/` scanned automatically
- **WAL segment size** auto-detected from segment headers (1 MB – 1 GB)
- Colored output in a terminal; plain text when output goes to a pipe or file, or with `--no-color` (accepted anywhere on the command line)

## Quick Start

### Prerequisites

**Required:**
- C11-compatible compiler (GCC 7+, Clang 10+)
- macOS, Linux, or FreeBSD

**Optional:**
- Meson >= 0.55.0 + Ninja (alternative build system)
- zlib (compressed backup support)
- libcheck (`apt install check` / `brew install check`) — required for `make test`

### Build

**Makefile:**
```bash
make
```

**Meson:**
```bash
meson setup builddir
meson compile -C builddir
```

### Install

```bash
sudo make install PREFIX=/usr/local
# or
sudo meson install -C builddir
```

### Usage

```bash
# List all backups
pg_backup_auditor list --backup-dir=/var/lib/pgbackup

# Filter and sort
pg_backup_auditor list -B /var/lib/pgbackup \
  --type=pg_probackup --status=ok --sort-by=start_time --reverse

# Scan only the top-level directory, no subdirectories
pg_backup_auditor list -B /var/lib/pgbackup --no-recurse

# Show largest 10 backups
pg_backup_auditor list -B /var/lib/pgbackup --sort-by=size --reverse --limit=10

# Show detailed backup info
pg_backup_auditor info --backup-dir=/var/lib/pgbackup --backup-id=20240101-120000F
pg_backup_auditor info --backup-path=/var/lib/pgbackup/main/20240101-120000F

# Validate (standard level by default)
pg_backup_auditor check --backup-dir=/var/lib/pgbackup

# Full validation with WAL archive
pg_backup_auditor check -B /var/lib/pgbackup --wal-archive=/var/lib/wal --level=full

# Validate single backup
pg_backup_auditor check -B /var/lib/pgbackup --backup-id=20240101-120000F --level=checksums

# Audit backup strategy (recovery points, RPO, storage)
pg_backup_auditor audit --backup-dir=/var/lib/pgbackup

# Audit with WAL archive analysis
pg_backup_auditor audit -B /var/lib/pgbackup --wal-archive=/var/lib/wal

# Audit with detection of unusually small backups
pg_backup_auditor audit -B /var/lib/pgbackup --detect-size-small
```

## How to

### Check if all backups across the fleet are healthy

```bash
pg_backup_auditor audit -B /var/lib/pgbackup
```

Look at the Verdict line (OK / WARNING / CRITICAL) and CHAINS status. The Anomalies section lists backups with unusual size or duration as notices; they do not affect the verdict.

### Investigate a specific backup after a failed restore

```bash
pg_backup_auditor info  -B /var/lib/pgbackup -i 20260315-020000
pg_backup_auditor check -B /var/lib/pgbackup -i 20260315-020000 --level=checksums
```

`info` shows metadata; `check` with `--level=checksums` validates per-file integrity and WAL availability.

### Find the last valid backup before an incident

```bash
pg_backup_auditor list -B /var/lib/pgbackup --sort-by=start_time --reverse --status=ok
```

Newest OK backups first — scan down to the one just before the incident timestamp, then investigate it with `info` / `check` above. (A direct `--before=<date>` filter is planned for a future release.)

### Plan storage capacity for next quarter

```bash
pg_backup_auditor stat -B /var/lib/pgbackup
```

`DATABASE GROWTH TREND` shows net size change and monthly rate. `STORAGE > WAL Archive Volume` shows WAL bytes per day per instance.

### Compare backup timings before and after a PostgreSQL upgrade

Before the upgrade, save the current baseline:

```bash
pg_backup_auditor stat -B /var/lib/pgbackup > pre-upgrade.txt
```

After several new backups have run post-upgrade:

```bash
pg_backup_auditor stat -B /var/lib/pgbackup
```

Compare `Avg Duration` per (tool, type). A regression there often points to I/O or checksum overhead in the new PostgreSQL version. Make sure the `Interval` column shows the same cadence — otherwise you're comparing different schedules.

### See the shape of the backup history

```bash
pg_backup_auditor list -B /var/lib/pgbackup --sort-by=start_time
```

Tree display shows chains and their WAL mode (stream / archive / mixed).

### Find orphaned backups (incrementals whose FULL is gone)

```bash
pg_backup_auditor audit -B /var/lib/pgbackup
```

Look at the `Orphaned` section in the audit output.

### Validate the entire WAL archive, not just backup ranges

```bash
pg_backup_auditor check -B /var/lib/pgbackup --level=full
```

Level `full` scans every WAL segment in the archive (headers, CRC32C), catching segments swapped or corrupted outside individual backup LSN ranges.

## Commands

### `list`

Display all found backups with timing, storage, and PostgreSQL metadata.

```
pg_backup_auditor list --backup-dir=PATH [OPTIONS]
```

| Option | Description |
|--------|-------------|
| `--backup-dir=PATH, -B PATH` | Backup directory (required) |
| `--type=TYPE` | Filter: `auto`, `pg_basebackup`, `pg_probackup`, `pgbackrest` |
| `--status=STATUS` | Filter: `all`, `ok`, `done`, `warning`, `error`, `corrupt`, `orphan`, `running`, `merging`, `merged`, `deleting`, `deleted`, `unknown` |
| `--sort-by=FIELD` | Sort: `start_time` (default), `end_time`, `name`, `size` |
| `--reverse, -r` | Reverse sort order |
| `--limit=N, -n N` | Limit total output to N backups |
| `--max-depth=N, -d N` | Recursion depth (0 = current dir only, -1 = unlimited) |
| `--no-recurse, -R` | Scan only the specified directory (alias for `--max-depth=0`) |
| `--format=FORMAT, -f FORMAT` | Output format: `table` (only `table` is currently supported) |

### `check`

Validate backup consistency and WAL availability.

```
pg_backup_auditor check --backup-dir=PATH [OPTIONS]
```

| Option | Description |
|--------|-------------|
| `--backup-dir=PATH, -B PATH` | Backup directory (required) |
| `--backup-id=ID, -i ID` | Validate only specified backup and its WAL archive |
| `--wal-archive=PATH, -w PATH` | External WAL archive (for level 3+) |
| `--level=LEVEL, -l LEVEL` | Validation level (default: `standard`) |
| `--skip-wal` | Skip all WAL checks |

**Validation levels** (cumulative):

| Level | Name | Checks |
|-------|------|--------|
| 1 | `basic` | On-disk structure, backup chain integrity |
| 2 | `standard` | Timestamps, LSN range, timeline, pg version *(default)* |
| 3 | `checksums` | Per-file checksums, WAL availability, continuity, WAL between backups, header validation |
| 4 | `full` | All previous + archive-wide WAL header scan |

**Backup statuses.** Statuses come from the backup tool's own metadata. OK, DONE and WARNING are treated as usable, following pg_probackup, which restores and validates only OK and DONE backups. `check` skips ERROR, CORRUPT, DELETING and DELETED backups, and MERGING and MERGED backups with a hint to rerun `pg_probackup merge`. A status the tool does not recognize is shown as UNKNOWN and reported as a validation error.

### `info`

Show detailed information about a specific backup.

```
pg_backup_auditor info --backup-path=PATH
pg_backup_auditor info --backup-dir=PATH --backup-id=ID
```

### `audit`

Assess backup strategy: recovery points, RPO gap, orphaned backups, WAL coverage, storage capacity.

```
pg_backup_auditor audit --backup-dir=PATH [OPTIONS]
```

**Options:**

| Option | Description |
|--------|-------------|
| `--backup-dir=PATH, -B PATH` | Backup directory (required) |
| `--wal-archive=PATH` | External WAL archive for coverage analysis (optional) |
| `--detect-size-small, -s` | Enable detection of unusually small backups as anomalies (optional) |

**Output sections:**

| Section | Description |
|---------|-------------|
| **CHAINS** | Per-chain analysis: status (OK/WARNING/ERROR), WAL mode (stream/archive/mixed), oldest/latest recovery point, RPO gap between backups |
| **Orphaned** | Incremental/differential backups without a parent FULL backup — these cannot be used for recovery |
| **Anomalies** | Backups with unusual patterns (size, duration), shown as NOTICE: worth a look, but they do not affect the verdict. Size >2x average always reported; size <0.5x average only with `--detect-size-small` |
| **WAL** | Archive statistics: total segments, size, and whether WAL is present between consecutive completed backups (OK, DONE or WARNING). With fewer than two such backups the coverage is reported as NOT CHECKED. The archive of pg_probackup archive-mode backups is taken from the catalog (`wal/<instance>`); if it is absent or unreadable, the coverage is NOT FOUND and the chains with such backups are BROKEN, since they cannot be restored. For stream backups and pg_basebackup the archive is checked only with `--wal-archive` or when found next to the backup |
| **STORAGE** | Capacity summary: total backup size, disk usage, in-progress RUNNING backups |
| **Verdict** | Overall assessment: **OK** (healthy chains, good coverage), **WARNING** (chains are restorable, but there are RPO gaps or WAL gaps between backups, so point-in-time recovery is not possible across them), or **CRITICAL** (a chain cannot be restored) |

**RPO (Recovery Point Objective):**
- Time window between consecutive backups in a chain
- Example: FULL on Monday, INCR on Wednesday = 2-day RPO (lose 1 day of data in a restore)
- Larger RPO = higher risk of data loss; smaller RPO = more backup frequency overhead

**WAL modes:**
- `stream` — WAL embedded in backup (fastest recovery, no external archive needed)
- `archive` — WAL stored separately; without the archive the backup cannot be restored (pg_probackup: `wal/<instance>` in the catalog, otherwise `--wal-archive`)
- `mixed` — same chain contains both (not recommended; indicates inconsistent backup strategy)

### `stat`

Aggregate statistics across the entire backup collection: counts, sizes, frequency, growth trend, incremental efficiency.

```
pg_backup_auditor stat --backup-dir=PATH [OPTIONS]
```

**Options:**

| Option | Description |
|--------|-------------|
| `--backup-dir=PATH, -B PATH` | Backup directory (required) |
| `--wal-archive=PATH, -W PATH` | Path to WAL archive for pg_probackup (auto-detected from backup directory if omitted) |

**Output sections:**

| Section | Description |
|---------|-------------|
| **Statistics by group** | Per-(tool, type, instance) table: count, average interval between backups, total/avg size, avg duration, OK% |
| **STORAGE** | Total counts and sizes broken down by status (OK, DONE, WARNING, ERROR, CORRUPT, ORPHAN, RUNNING, MERGING, MERGED, DELETING, DELETED, UNKNOWN); WAL archive volume per day per tool/instance |
| **DATABASE GROWTH TREND** | Per tool/instance: net size change between the first and last FULL backup, plus a monthly rate. Intermediate fluctuations (e.g. stream-mode WAL noise) cancel out. Useful for capacity planning (e.g. "need +X GB/month") |
| **INCREMENTAL EFFICIENCY** | Average size of non-FULL backups as a percentage of FULL size: low % = efficient incrementals; high % = strategy issue |

**Interval column:** average time between consecutive backups within the group, computed as `(max_time − min_time) / (count − 1)`. Shown as `N/A` when fewer than 2 backups exist.

## Time zones

All commands show times in the local time zone of the host where the auditor runs. The output starts with the zone, e.g. `Times are local to this host (CET/CEST)`, and every timestamp carries its UTC offset (`2026-10-01 12:00:00 +02:00`), so it stays unambiguous across a daylight saving change and can be passed to `recovery_target_time` as is.

To see times in another zone, set `TZ` to an IANA zone name:

```
TZ=Asia/Tokyo pg_backup_auditor list -B /backups
```

A name the host's time zone database does not know is silently treated as UTC by the C library; the zone in the first line of the output shows which one was applied.

Timestamps are read from backup metadata together with their zone:

- **pg_probackup**: `start-time` / `end-time` in `backup.control` carry a UTC offset (`+00`).
- **pgBackRest**: Unix timestamps (`backup-timestamp-start` / `backup-timestamp-stop`), no zone involved.
- **pg_basebackup**: `START TIME` in `backup_label` is written in the server's `log_timezone`. `UTC`, `GMT` and numeric offsets (`+05`) are read exactly; letter abbreviations (`MSK`, `CEST`) are resolved with PostgreSQL's `Default` abbreviation set. An abbreviation with another meaning in PostgreSQL's alternative sets (`IST`) takes the `Default` meaning with a warning; an unknown abbreviation or no zone at all is read as local time of the auditing host, with a warning.

Durations, RPO gap, intervals and anomalies are computed from absolute time and do not depend on the zone of the auditing host.

## Historical Analysis

By design, pg_backup_auditor is a **stateless on-demand tool** — it maintains no database of its own, and each run is independent. Historical analysis works on whatever your backup catalog already retains, going back as far as your backup tool's retention policy keeps backups around.

### What you can look back at

- **`list`** — full catalog view with filtering by tool/status and sorting; see the shape of your backup history over the retained window
- **`info`** — deep dive into any past backup: LSN range, timeline, chain position, storage, timings, WAL mode
- **`audit`** — retrospective assessment across all chains:
  - Oldest and latest recovery points per chain
  - RPO gaps between consecutive backups
  - Orphaned backups (incrementals whose FULL is gone)
  - Size and duration anomalies against per-(tool, type) baseline
- **`stat`** — aggregate metrics over the retained history:
  - Backup counts, sizes, durations, success rate per (tool, type)
  - Average interval between backups
  - **Database growth trend**: net size change between the first and last FULL backup plus a monthly rate
  - **Incremental efficiency**: DELTA/PAGE/PTRACK/INCREMENTAL as % of FULL size
  - **WAL archive volume per day** per tool and instance

### Scope and boundaries

- **Bounded by retention.** Once your backup tool deletes a backup, it is gone — no auditor can bring it back. Deep-history analysis needs a matching retention policy.
- **No between-backup data.** The tool sees only what backups recorded. There is no continuous monitoring, no time-series metrics, no data about the periods between backups.
- **Independent runs.** Each invocation reads the catalog fresh. There is no persistent log to consult — if a fact was not visible at run time, it will not be available later.

For long-term trends beyond retention, or for real-time alerting, pair pg_backup_auditor with a general-purpose observability stack (metrics scraper + storage + dashboards). pg_backup_auditor itself intentionally stays focused on on-demand audit.

## Exit Codes

| Code | Meaning |
|------|---------|
| 0 | Success |
| 1 | General error: directory not found, no backups found, `--backup-id` not found |
| 2 | Validation failed: errors or warnings found, or no backup was eligible for validation |
| 4 | Invalid arguments |

## Supported Platforms

**Tier 1:** macOS 12+ (Intel/Apple Silicon), Ubuntu 20.04/22.04/24.04, Debian 11/12, RHEL/Rocky/AlmaLinux 8/9

**Tier 2:** FreeBSD 13/14, Arch Linux, openSUSE, Alpine

## Supported PostgreSQL Versions

Backups made by PostgreSQL **14, 15, 16, 17, 18** are supported. The auditor reads backup files directly and needs no PostgreSQL installation on the auditing host.

pg_basebackup and pg_probackup adapters work with the PostgreSQL version that created the backup, regardless of the version installed on the auditing host. pgBackRest backups are version-independent at the metadata level.

## Known Limitations

- **pgBackRest WAL**: pgBackRest stores WAL in subdirectories with hash-suffixed compressed filenames — this format cannot be scanned by the WAL validator. WAL checks are skipped for pgBackRest backups, and `check` and `audit` report the pgBackRest WAL archive as NOT CHECKED.
- **pg_basebackup tar format**: per-file checksums inside tar archives require unpacking and are not verified. The manifest self-checksum is still validated. WAL inside the backup (`pg_wal.tar` with `-X stream`, `base.tar` with `-X fetch`) is not checked either and `check` reports it as not checked; with `--wal-archive` the backup's WAL range is checked against that archive.
- **WAL inside the backup in `audit`**: `audit` does not read the WAL kept inside pg_probackup stream backups and pg_basebackup backups taken with `-X stream` or `-X fetch`; `check` verifies it. For archive-mode backups `audit` checks that the archive holds each backup's own WAL.
- **`tool_version`**: populated for pgBackRest (`backrest-version` from `backup.info`); not yet implemented for pg_basebackup and pg_probackup.
- **pg_basebackup incremental (PG17+)**: incremental backups created with `pg_basebackup --incremental` are detected and chain-linked via LSN; full chain validation is not yet implemented.
- **pg_combinebackup (PG17+)**: backups produced by `pg_combinebackup` have `backup_manifest` but no `backup_label`. Metadata parsing from `backup_manifest` is not yet implemented; these backups are listed with status ERROR.
- **pg_basebackup end time**: taken from the modification time of `backup_manifest` (of the backup directory if there is no manifest), not from `STOP TIME` in the backup history file, so a copied backup directory shows the time of the copy. Will be fixed.
- **`node_name`**: always reported as `localhost` for pg_basebackup backups. Extraction from the backup directory name or connection metadata is not yet implemented.
- **Compressed pg_probackup WAL**: segments stored as `.gz` by `archive-push --compress` are found, but not decompressed, so their headers are not read and `check --level=checksums` and `--level=full` report them as not checked. The WAL segment size is taken from segment headers: if every segment in the archive is compressed, 16 MB is assumed, and on a cluster with another segment size the segments are reported missing.
- **pg_probackup custom WAL location**: if `pg_probackup.conf` specifies a non-default WAL archive path, it is ignored. WAL validation always looks in the default location relative to the catalog; use `--wal-archive` to give another one.
- **Several instances in one catalog**: each instance (pg_probackup instance, pgBackRest stanza) is checked against its own WAL archive, unless `--wal-archive` is given, which applies to all backups. Instances of one cluster that share an archive (a primary and its standby) are still checked separately, and the parent of an incremental backup is looked up across the whole catalog, so it may be taken from another instance. Per-cluster analysis is planned (see [ROADMAP.md](ROADMAP.md)).
- **pg_probackup tablespace and database map**: entries in `tablespace_map` and `database_map` are not verified against the actual backup file tree.

## Roadmap

Planned work and its order: [ROADMAP.md](ROADMAP.md).

## Testing

```bash
# Before pushing: Makefile and meson builds plus unit tests
make check-all

# Unit tests only
make test

# CLI tests against the built binary (needs Python 3 + pytest)
python3 -m venv .venv && .venv/bin/pip install -r tests/requirements.txt
make test-cli PYTHON=.venv/bin/python

# Unit tests with sanitizers (ASan + UBSan on Linux, UBSan on macOS)
make test-sanitize
```

**273 unit tests, 100% passing.**

CI runs in two sets:
- **Fast** (`ci-fast.yml`, every push to any branch): Ubuntu 24.04 + GCC and macOS + Clang; Makefile and meson builds, CLI, unit and integration tests, sanitizers.
- **Full** (`ci-full.yml`, pull requests to `main` and pushes to `main`): Ubuntu 22.04/24.04 with GCC and Clang, Valgrind leak check, coverage report.

Test suite covers: WAL validator (availability, continuity, WAL between backups, headers, CRC32C, segment size, stream WAL), backup validator (structure, metadata, checksums for all three tools, chain validation), adapters (pg_basebackup, pg_probackup, pgBackRest — scan, metadata, WAL path), common utilities (string_utils, xlog, INI parser, fs_scanner).

## Documentation

- [Installation Guide](docs/INSTALL.md)
- [Meson Build Guide](docs/MESON_BUILD.md)

## License

GNU General Public License v3 or later (GPL-3.0-or-later).

## Author

Daria Lepikhova <daria.n.lepikhova@gmail.com>
