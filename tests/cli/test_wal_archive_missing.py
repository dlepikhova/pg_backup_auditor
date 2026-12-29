"""WAL archive that archive-mode backups need is absent or unreadable.

Restore of such a backup lays out the files, but PostgreSQL cannot reach
its stop LSN at startup.  Stream backups carry their own WAL: their archive
is checked only when --wal-archive is given.
"""

import os

import pytest

from conftest import lsn_segment

CHECK = ("check", "--level=checksums")


def backup(backup_id, stream, mode="FULL", parent=None, start="0/2000028", stop="0/2000100"):
    spec = {"id": backup_id, "mode": mode, "status": "OK",
            "start-lsn": start, "stop-lsn": stop, "stream": stream}
    if parent:
        spec["parent-backup-id"] = parent
    return spec


def archive_catalog(probackup_catalog):
    return probackup_catalog(backup("A001", "false"),
                             backup("A002", "false", start="0/3000028", stop="0/3000100"))


@pytest.fixture
def unreadable(tmp_path):
    if os.geteuid() == 0:
        pytest.skip("root reads any directory")
    made = []

    def make(path):
        path.mkdir(parents=True, exist_ok=True)
        path.chmod(0)
        made.append(path)
        return path

    yield make
    for path in made:
        path.chmod(0o755)


def test_check_archive_not_found(auditor, probackup_catalog):
    root = archive_catalog(probackup_catalog)
    expected = root / "wal" / "node1"

    r = auditor(*CHECK, "-B", root)

    assert r.returncode == 2, r.stdout
    assert f"[ERROR] WAL archive not found: {expected}" in r.stdout, r.stdout
    assert r.stdout.count("backup cannot be restored, WAL up to its stop LSN") == 2, r.stdout
    assert "WAL between backups: no WAL archive" in r.stdout, r.stdout


def test_audit_archive_not_found(auditor, probackup_catalog):
    root = archive_catalog(probackup_catalog)
    expected = root / "wal" / "node1"

    r = auditor("audit", "-B", root)

    assert r.returncode == 2, r.stdout
    assert f"[NOT FOUND] WAL archive not found: {expected}" in r.stdout, r.stdout
    assert "Verdict: CRITICAL" in r.stdout, r.stdout
    verdict = r.stdout.split("Verdict:")[1]
    assert f"WAL archive not found: {expected}" in verdict, r.stdout
    assert "No WAL archive provided" not in r.stdout, r.stdout


def test_archive_unreadable(auditor, probackup_catalog, unreadable):
    root = archive_catalog(probackup_catalog)
    archive = unreadable(root / "wal" / "node1")

    r = auditor(*CHECK, "-B", root)
    assert r.returncode == 2, r.stdout
    assert f"WAL archive cannot be read: {archive}" in r.stdout, r.stdout

    r = auditor("audit", "-B", root)
    assert "Verdict: CRITICAL" in r.stdout, r.stdout


def test_audit_incremental_without_archive_degrades(auditor, probackup_catalog):
    """Stream FULL restores on its own; the archive-mode PAGE does not."""
    root = probackup_catalog(backup("F001", "true"),
                             backup("P001", "false", mode="PAGE", parent="F001",
                                    start="0/3000028", stop="0/3000100"))

    r = auditor("audit", "-B", root)

    assert "Verdict: WARNING" in r.stdout, r.stdout
    assert "archive-mode backups cannot be restored" in r.stdout, r.stdout
    assert "WAL archive not found" in r.stdout.split("Verdict:")[1], r.stdout


def test_stream_only_archive_not_searched(auditor, probackup_catalog):
    root = probackup_catalog(backup("S001", "true"),
                             backup("S002", "true", start="0/3000028", stop="0/3000100"))

    for args in (CHECK, ("audit",)):
        r = auditor(*args, "-B", root)
        assert "WAL archive not found" not in r.stdout, r.stdout
        assert "Verdict: CRITICAL" not in r.stdout, r.stdout


def test_stream_only_explicit_archive_checked(auditor, probackup_catalog, tmp_path):
    root = probackup_catalog(backup("S001", "true"),
                             backup("S002", "true", start="0/3000028", stop="0/3000100"))
    archive = tmp_path / "archive"
    archive.mkdir()
    for lsn in ("0/2000000", "0/4000000"):
        (archive / lsn_segment(lsn)).write_bytes(bytes(1024))

    r = auditor(*CHECK, "-B", root, "--wal-archive", archive)

    assert "WAL Archive: all backups (--wal-archive)" in r.stdout, r.stdout
    assert "WAL archive has gaps" in r.stdout, r.stdout


def test_explicit_archive_unreadable(auditor, probackup_catalog, tmp_path, unreadable):
    root = probackup_catalog(backup("S001", "true"))
    archive = unreadable(tmp_path / "archive")

    r = auditor(*CHECK, "-B", root, "--wal-archive", archive)

    assert r.returncode == 2, r.stdout
    assert f"[ERROR] WAL archive cannot be read: {archive}" in r.stdout, r.stdout


def test_one_instance_without_archive(auditor, probackup_catalog):
    root = probackup_catalog(backup("A001", "false"),
                             wal=[lsn_segment("0/2000000")])
    probackup_catalog(backup("B001", "false"), instance="node2")

    r = auditor(*CHECK, "-B", root)

    assert f"WAL archive not found: {root / 'wal' / 'node2'}" in r.stdout, r.stdout
    assert f"WAL archive not found: {root / 'wal' / 'node1'}" not in r.stdout, r.stdout
    assert r.stdout.count("backup cannot be restored") == 1, r.stdout


def test_basebackup_archive_not_searched(auditor, basebackup_dir):
    root = basebackup_dir("full", "0/2000028", "0/2000100")

    for args in (CHECK, ("audit",)):
        r = auditor(*args, "-B", root)
        assert "WAL archive not found" not in r.stdout, r.stdout


def test_probackup_backup_outside_catalog(auditor, probackup_catalog, tmp_path):
    """Archive-mode backup moved out of backups/<instance>/: archive location unknown."""
    root = probackup_catalog(backup("A001", "false"), wal=[lsn_segment("0/2000000")])
    moved = tmp_path / "storage"
    moved.mkdir()
    (root / "backups" / "node1" / "A001").rename(moved / "A001")

    r = auditor(*CHECK, "-B", moved)
    assert r.returncode == 2, r.stdout
    assert "WAL archive not found (location unknown, use --wal-archive)" in r.stdout, r.stdout

    r = auditor(*CHECK, "-B", moved, "--wal-archive", root / "wal" / "node1")
    assert "WAL archive not found" not in r.stdout, r.stdout
