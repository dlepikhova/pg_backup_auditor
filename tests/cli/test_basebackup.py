"""pg_basebackup backups in the formats PostgreSQL writes them."""

import shutil
import tarfile

from conftest import lsn_segment


def wal_archive(tmp_path, *lsns):
    archive = tmp_path / "wal_archive"
    archive.mkdir()
    for lsn in lsns:
        (archive / lsn_segment(lsn)).write_bytes(bytes(1024))
    return archive


def test_incremental_needs_only_its_own_wal(auditor, basebackup_dir, tmp_path):
    # INCREMENTAL FROM LSN is the start of the parent; after pg_combinebackup
    # recovery replays WAL from the incremental's own start, not the parent's
    basebackup_dir("full", "0/2000028", "0/2000100")
    root = basebackup_dir("incr", "0/5000028", "0/5000100", incremental_from="0/2000028",
                          start_time="2026-10-02 10:00:00 UTC")
    archive = wal_archive(tmp_path, "0/5000000")

    r = auditor("check", "-B", root, "--wal-archive", archive, "--backup-id", "20261002-100000I",
                "--level=checksums")

    assert "is missing" not in r.stdout, r.stdout
    assert f"Missing WAL segment: {lsn_segment('0/2000000')}" not in r.stderr, r.stderr


def test_incremental_linked_to_parent(auditor, basebackup_dir):
    basebackup_dir("full", "0/2000028", "0/2000100")
    root = basebackup_dir("incr", "0/5000028", "0/5000100", incremental_from="0/2000028",
                          start_time="2026-10-02 10:00:00 UTC")

    r = auditor("list", "-B", root)

    assert "└─ 20261002-100000I" in r.stdout, r.stdout


def to_tar(backup):
    # -Ft layout: data in base.tar, backup_manifest written beside it
    with tarfile.open(backup / "base.tar", "w") as tar:
        for entry in sorted(backup.iterdir()):
            if entry.name not in ("base.tar", "backup_manifest"):
                tar.add(entry, arcname=entry.name)
    for entry in list(backup.iterdir()):
        if entry.name not in ("base.tar", "backup_manifest"):
            shutil.rmtree(entry) if entry.is_dir() else entry.unlink()


def test_tar_manifest_beside_base_tar(auditor, basebackup_dir):
    root = basebackup_dir("full", "0/2000028", "0/2000100")
    to_tar(root / "full")

    r = auditor("info", "-B", root, "--backup-id", "20261001-100000")

    assert "Stop LSN:        0/2000100" in r.stdout, r.stdout
    assert "does not contain" not in r.stderr, r.stderr
