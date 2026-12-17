"""
Shared fixtures for CLI tests: run the built pg_backup_auditor binary
against small catalogs created in a temporary directory.

The binary is taken from PG_BACKUP_AUDITOR, or ./pg_backup_auditor in
the repository root when the variable is not set.
"""

import hashlib
import json
import os
import subprocess
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture(scope="session")
def auditor_bin():
    path = Path(os.environ.get("PG_BACKUP_AUDITOR", REPO_ROOT / "pg_backup_auditor"))
    if not path.is_file():
        pytest.exit(f"pg_backup_auditor binary not found: {path} (build it first)", returncode=2)
    return path


@pytest.fixture
def auditor(auditor_bin):
    """Run the binary; returns CompletedProcess with text stdout/stderr."""

    def run(*args, tz="UTC", env=None):
        run_env = dict(os.environ, TZ=tz)
        if env:
            run_env.update(env)
        return subprocess.run(
            [str(auditor_bin), *map(str, args)],
            capture_output=True,
            text=True,
            env=run_env,
            timeout=60,
        )

    return run


@pytest.fixture
def probackup_catalog(tmp_path):
    """
    Build a pg_probackup catalog: backups/<instance>/<id>/backup.control
    plus the database/ directory pg_probackup always creates.

    Each backup is (backup_id, mode, status) or a dict with extra
    backup.control keys, e.g. {"id": "B", "mode": "PAGE", "status": "OK",
    "parent-backup-id": "A"}.  A "files" key maps paths inside database/
    to their bytes; they are written together with backup_content.control
    in pg_probackup's format, with their CRC-32C.

    wal lists segment file names to create (1 KB each) in wal/<instance>/.
    """

    def build(*backups, instance="node1", wal=()):
        root = tmp_path / "catalog"
        if wal:
            wal_dir = root / "wal" / instance
            wal_dir.mkdir(parents=True)
            for name in wal:
                (wal_dir / name).write_bytes(bytes(1024))
        for spec in backups:
            if isinstance(spec, tuple):
                spec = {"id": spec[0], "mode": spec[1], "status": spec[2]}
            fields = {
                "backup-id": spec["id"],
                "backup-mode": spec["mode"],
                "status": spec["status"],
                "timeline": "1",
                "start-lsn": "0/2000028",
                "stop-lsn": "0/2000100",
                "start-time": "'2026-10-01 10:00:00+00'",
                "end-time": "'2026-10-01 10:05:00+00'",
                "stream": "true",
            }
            fields.update({k: v for k, v in spec.items()
                           if k not in ("id", "mode", "status", "files")})

            backup_dir = root / "backups" / instance / spec["id"]
            (backup_dir / "database").mkdir(parents=True)
            (backup_dir / "backup.control").write_text(
                "".join(f"{k} = {v}\n" for k, v in fields.items())
            )
            if "files" in spec:
                write_probackup_files(backup_dir, spec["files"])
        return root

    return build


def crc32c(data):
    crc = 0xFFFFFFFF
    for byte in data:
        crc ^= byte
        for _ in range(8):
            crc = (crc >> 1) ^ 0x82F63B78 if crc & 1 else crc >> 1
    return crc ^ 0xFFFFFFFF


def write_probackup_files(backup_dir, files):
    """database/<path> files and their backup_content.control lines."""
    lines = []
    for rel, data in files.items():
        path = backup_dir / "database" / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
        lines.append(f'{{"path":"{rel}", "size":"{len(data)}", "mode":"33152", '
                     f'"is_datafile":"0", "is_cfs":"0", "crc":"{crc32c(data)}", '
                     f'"compress_alg":"none", "external_dir_num":"0", "dbOid":"0"}}\n')
    (backup_dir / "backup_content.control").write_text("".join(lines))


def lsn_segment(lsn, timeline=1):
    """WAL file name of the 16 MB segment holding lsn ("X/X")."""
    hi, lo = (int(part, 16) for part in lsn.split("/"))
    return f"{timeline:08X}{hi:08X}{lo >> 24:08X}"


@pytest.fixture
def pgbackrest_repo(tmp_path):
    """
    Build a plain pgBackRest repository: backup/<stanza>/backup.info,
    backup/<stanza>/<label>/backup.manifest (+ .copy) and pg_data/ with
    PG_VERSION and a zero-filled global/pg_control, and an
    empty archive/<stanza>/ (the adapter requires archive/ to exist).

    stanzas maps a stanza name to backups: dicts with "label", "type"
    (full / diff / incr), "start-lsn", "stop-lsn" and optional "prior",
    "timeline", "timestamp-start", "timestamp-stop", "db-version".
    """

    def build(stanzas, root_name="repo"):
        root = tmp_path / root_name
        for stanza, backups in stanzas.items():
            stanza_dir = root / "backup" / stanza
            stanza_dir.mkdir(parents=True)
            (root / "archive" / stanza).mkdir(parents=True)
            current = []
            for spec in backups:
                timeline = spec.get("timeline", 1)
                start = spec.get("timestamp-start", 1790848800)  # 2026-10-01 10:00 UTC
                stop = spec.get("timestamp-stop", start + 300)
                archive_start = lsn_segment(spec["start-lsn"], timeline)
                archive_stop = lsn_segment(spec["stop-lsn"], timeline)
                info = {
                    "backup-type": spec["type"],
                    "backup-timestamp-start": start,
                    "backup-timestamp-stop": stop,
                    "backup-lsn-start": spec["start-lsn"],
                    "backup-lsn-stop": spec["stop-lsn"],
                    "backup-archive-start": archive_start,
                    "backup-archive-stop": archive_stop,
                }
                if spec.get("prior"):
                    info["backup-prior"] = spec["prior"]
                current.append(f"{spec['label']}={json.dumps(info, separators=(',', ':'))}")

                backup_dir = stanza_dir / spec["label"]
                (backup_dir / "pg_data" / "global").mkdir(parents=True)
                (backup_dir / "pg_data" / "PG_VERSION").write_text(f"{spec.get('db-version', '17')}\n")
                (backup_dir / "pg_data" / "global" / "pg_control").write_bytes(bytes(8192))
                manifest = (
                    "[backup]\n"
                    f"backup-label=\"{spec['label']}\"\n"
                    f"backup-type=\"{spec['type']}\"\n"
                    + (f"backup-prior=\"{spec['prior']}\"\n" if spec.get("prior") else "")
                    + f"backup-timestamp-start={start}\n"
                    f"backup-timestamp-stop={stop}\n"
                    f"backup-lsn-start=\"{spec['start-lsn']}\"\n"
                    f"backup-lsn-stop=\"{spec['stop-lsn']}\"\n"
                    f"backup-archive-start=\"{archive_start}\"\n"
                    f"backup-archive-stop=\"{archive_stop}\"\n"
                    "\n[backup:db]\n"
                    f"db-version=\"{spec.get('db-version', '17')}\"\n"
                    "\n[target:file]\n"
                )
                (backup_dir / "backup.manifest").write_text(manifest)
                (backup_dir / "backup.manifest.copy").write_text(manifest)

            (stanza_dir / "backup.info").write_text(
                "[backrest]\nbackrest-version=\"2.54\"\n\n[backup:current]\n"
                + "".join(line + "\n" for line in current)
            )
        return root

    return build


@pytest.fixture
def basebackup_dir(tmp_path):
    """
    Build a plain pg_basebackup backup under <root>/<name>: base/, global/
    with a zero-filled pg_control, PG_VERSION, backup_label and backup_manifest (WAL-Ranges give stop LSN).

    Options: timeline, start_time ("YYYY-MM-DD HH:MM:SS UTC"),
    incremental_from (LSN of the parent, PG17+ incremental), system_id,
    pg_wal (segment names to create in pg_wal/), root_name.
    """

    def build(name, start_lsn, stop_lsn, timeline=1,
              start_time="2026-10-01 10:00:00 UTC", incremental_from=None,
              system_id=7300000000000000001, pg_wal=(), root_name="basebackups"):
        backup = tmp_path / root_name / name
        for sub in ("base", "global"):
            (backup / sub).mkdir(parents=True)
        (backup / "PG_VERSION").write_text("17\n")
        (backup / "global" / "pg_control").write_bytes(bytes(8192))

        label = (
            f"START WAL LOCATION: {start_lsn} (file {lsn_segment(start_lsn, timeline)})\n"
            f"CHECKPOINT LOCATION: {start_lsn}\n"
            "BACKUP METHOD: streamed\n"
            "BACKUP FROM: primary\n"
            f"START TIME: {start_time}\n"
            f"LABEL: {name}\n"
            f"START TIMELINE: {timeline}\n"
        )
        if incremental_from:
            label += f"INCREMENTAL FROM LSN: {incremental_from}\nINCREMENTAL FROM TLI: {timeline}\n"
        (backup / "backup_label").write_text(label)

        body = (
            "{ \"PostgreSQL-Backup-Manifest-Version\": 2,\n"
            f"\"System-Identifier\": {system_id},\n"
            "\"Files\": [\n],\n"
            "\"WAL-Ranges\": [\n"
            f"{{ \"Timeline\": {timeline}, \"Start-LSN\": \"{start_lsn}\", \"End-LSN\": \"{stop_lsn}\" }}\n"
            "],\n"
        )
        checksum = hashlib.sha256(body.encode()).hexdigest()
        (backup / "backup_manifest").write_text(body + f"\"Manifest-Checksum\": \"{checksum}\"}}\n")

        if pg_wal:
            (backup / "pg_wal").mkdir()
            for seg in pg_wal:
                (backup / "pg_wal" / seg).write_bytes(bytes(1024))
        return backup.parent

    return build
