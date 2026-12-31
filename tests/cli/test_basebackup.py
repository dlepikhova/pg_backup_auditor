"""pg_basebackup backups in the formats PostgreSQL writes them."""

import hashlib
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


def add_manifest_file(backup, path):
    # Add a Files entry and recompute Manifest-Checksum
    text = (backup / "backup_manifest").read_text()
    body = text[:text.index("\"Manifest-Checksum\"")]
    body = body.replace("\"Files\": [\n", f"\"Files\": [\n{{ \"Path\": \"{path}\", \"Size\": 0 }}\n", 1)
    checksum = hashlib.sha256(body.encode()).hexdigest()
    (backup / "backup_manifest").write_text(body + f"\"Manifest-Checksum\": \"{checksum}\"}}\n")


def test_tar_stream_wal_reported_not_checked(auditor, basebackup_dir):
    root = basebackup_dir("full", "0/2000028", "0/2000100")
    to_tar(root / "full")
    with tarfile.open(root / "full" / "pg_wal.tar", "w") as tar:
        info = tarfile.TarInfo(lsn_segment("0/2000000"))
        tar.addfile(info)

    r = auditor("check", "-B", root, "--level=checksums")

    assert "WAL not checked: it is inside pg_wal.tar" in r.stdout, r.stdout
    assert "Cannot open WAL archive" not in r.stderr, r.stderr


def test_tar_fetch_wal_inside_base_tar(auditor, basebackup_dir):
    # -X fetch -Ft: WAL in base.tar, archive_status entries in the manifest
    root = basebackup_dir("full", "0/2000028", "0/2000100")
    add_manifest_file(root / "full", f"pg_wal/archive_status/{lsn_segment('0/2000000')}.done")
    to_tar(root / "full")

    listing = auditor("list", "-B", root)
    r = auditor("check", "-B", root, "--level=checksums")

    assert "embedded" in listing.stdout, listing.stdout
    assert "WAL not checked: it is inside base.tar" in r.stdout, r.stdout
    assert "Missing pg_wal.tar" not in r.stdout, r.stdout


def test_incremental_gap_to_parent_is_warning(auditor, basebackup_dir, tmp_path):
    # WAL between the parent and the incremental only serves PITR between them
    basebackup_dir("full", "0/2000028", "0/2000100")
    root = basebackup_dir("incr", "0/5000028", "0/5000100", incremental_from="0/2000028",
                          start_time="2026-10-02 10:00:00 UTC")
    archive = wal_archive(tmp_path, "0/2000000", "0/5000000")

    r = auditor("check", "-B", root, "--wal-archive", archive, "--level=checksums")

    assert "[WARNING] WAL between backups has gaps" in r.stdout, r.stdout
    assert (f"20261001-100000 (stop=0/2000100) → 20261002-100000I (start=0/5000028): "
            f"missing segment {lsn_segment('0/3000000')}") in r.stdout
    wal = r.stdout[r.stdout.index("WAL Archive:"):r.stdout.index("Validation Summary")]
    assert "[ERROR]" not in wal, wal


def test_empty_pg_wal_is_not_an_archive(auditor, basebackup_dir):
    # -X none leaves an empty pg_wal/; it is not a WAL archive
    root = basebackup_dir("full", "0/2000028", "0/2000100")
    (root / "full" / "pg_wal").mkdir()

    r = auditor("check", "-B", root, "--level=checksums")

    assert "Missing WAL segment" not in r.stdout + r.stderr, r.stdout
    assert "WAL not checked: no WAL archive found" in r.stdout, r.stdout

    r = auditor("audit", "-B", root)

    assert "cannot be restored" not in r.stdout, r.stdout
    assert "Verdict: CRITICAL" not in r.stdout


def test_no_manifest_checksums_not_checked(auditor, basebackup_dir):
    root = basebackup_dir("full", "0/2000028", "0/2000100")
    (root / "full" / "backup_manifest").unlink()

    r = auditor("check", "-B", root, "--level=checksums", "--skip-wal")

    assert "File checksums not checked: no backup_manifest" in r.stdout, r.stdout
    assert "Backup validation: passed" not in r.stdout


def test_no_backup_label_cannot_be_restored(auditor, basebackup_dir):
    # Without backup_label recovery starts from the wrong checkpoint
    root = basebackup_dir("full", "0/2000028", "0/2000100")
    (root / "full" / "backup_label").unlink()

    listed = auditor("list", "-B", root)
    checked = auditor("check", "-B", root)
    audited = auditor("audit", "-B", root)

    assert "full " in listed.stdout and "N/A" in listed.stdout, listed.stdout
    assert "[ERROR] Missing backup_label" in checked.stdout, checked.stdout
    assert "Result: FAILED" in checked.stdout, checked.stdout
    assert "[BROKEN]" in audited.stdout, audited.stdout
    assert "full: Missing backup_label, cannot be restored" in audited.stdout, audited.stdout


def test_no_pg_control_cannot_be_restored(auditor, basebackup_dir):
    # Interrupted pg_basebackup --no-clean: pg_control is written last
    root = basebackup_dir("full", "0/2000028", "0/2000100")
    (root / "full" / "global" / "pg_control").unlink()

    r = auditor("audit", "-B", root)

    assert "[BROKEN]" in r.stdout, r.stdout
    assert "20261001-100000: Missing global/pg_control, cannot be restored" in r.stdout, r.stdout
