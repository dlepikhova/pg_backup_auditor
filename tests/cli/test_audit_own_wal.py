"""
`audit` checks that the archive holds the WAL of each archive-mode backup
itself, from its start to its stop LSN: without it the backup cannot be
restored.
"""

import shutil

from conftest import lsn_segment


def wal_archive(tmp_path, *lsns):
    archive = tmp_path / "wal_archive"
    archive.mkdir()
    for lsn in lsns:
        (archive / lsn_segment(lsn)).write_bytes(bytes(1024))
    return archive


def probackup(backup_id, start, stop, mode="FULL", parent=None):
    spec = {"id": backup_id, "mode": mode, "status": "OK",
            "start-lsn": start, "stop-lsn": stop, "stream": "false"}
    if parent:
        spec["parent-backup-id"] = parent
    return spec


def test_basebackup_full_without_own_wal(auditor, basebackup_dir, tmp_path):
    root = basebackup_dir("full", "0/1A000028", "0/1A000100")
    archive = wal_archive(tmp_path, "0/20000000")

    r = auditor("audit", "-B", root, "--wal-archive", archive)

    assert "Status:                  [BROKEN]" in r.stdout, r.stdout
    assert (f"20261001-100000: missing WAL segment {lsn_segment('0/1A000000')}, "
            "cannot be restored") in r.stdout
    assert "Verdict: CRITICAL" in r.stdout


def test_probackup_incremental_without_own_wal(auditor, probackup_catalog):
    root = probackup_catalog(probackup("F001", "0/2000028", "0/2000100"),
                             probackup("P001", "0/4000028", "0/5000100",
                                       mode="PAGE", parent="F001"),
                             wal=[lsn_segment("0/2000000"), lsn_segment("0/3000000")])

    r = auditor("audit", "-B", root)

    assert "Status:                  [DEGRADED]" in r.stdout, r.stdout
    assert (f"P001: missing WAL segment {lsn_segment('0/4000000')} and 1 more, "
            "cannot be restored") in r.stdout
    assert "Verdict: WARNING" in r.stdout


def test_own_wal_present(auditor, probackup_catalog):
    root = probackup_catalog(probackup("F001", "0/2000028", "0/2000100"),
                             probackup("P001", "0/4000028", "0/4000100",
                                       mode="PAGE", parent="F001"),
                             wal=[lsn_segment(l) for l in
                                  ("0/2000000", "0/3000000", "0/4000000")])

    r = auditor("audit", "-B", root)

    assert "Status:                  [OK]" in r.stdout, r.stdout
    assert "cannot be restored" not in r.stdout


def test_pgbackrest_archive_not_scanned(auditor, pgbackrest_repo):
    root = pgbackrest_repo({"demo": [
        {"label": "20261001-100000F", "type": "full",
         "start-lsn": "0/2000028", "stop-lsn": "0/2000100"}]})

    r = auditor("audit", "-B", root)

    # The pgBackRest archive is not scanned, there is nothing to check against
    assert "cannot be restored" not in r.stdout, r.stdout


def test_pgbackrest_full_directory_gone(auditor, pgbackrest_repo):
    # backup.info still lists the FULL, its directory is gone
    root = pgbackrest_repo({"demo": [
        {"label": "20261001-100000F", "type": "full",
         "start-lsn": "0/2000028", "stop-lsn": "0/2000100"},
        {"label": "20261001-100000F_20261002-100000D", "type": "diff",
         "prior": "20261001-100000F", "start-lsn": "0/3000028", "stop-lsn": "0/3000100",
         "timestamp-start": 1790935200}]})
    shutil.rmtree(root / "backup" / "demo" / "20261001-100000F")

    r = auditor("audit", "-B", root)

    assert "Status:                  [BROKEN]" in r.stdout, r.stdout
    assert "20261001-100000F: backup directory not found, cannot be restored" in r.stdout
    assert "Verdict: CRITICAL" in r.stdout
