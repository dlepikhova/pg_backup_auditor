"""WAL segment names past 4 GB of WAL (LSN 1/0 and above).

PostgreSQL splits the segment number by the segments per 4 GB (256 for
16 MB): after 0000000100000002000000FF comes 000000010000000300000000.
"""

import pytest

from conftest import lsn_segment

LSNS = ["2/FE000000", "2/FF000000", "3/0", "3/1000000"]
SEGMENTS = [lsn_segment(lsn) for lsn in LSNS]
MISSING = "000000010000000300000000"


def backup(backup_id, start, stop):
    return {"id": backup_id, "mode": "FULL", "status": "OK",
            "start-lsn": start, "stop-lsn": stop, "stream": "false"}


def two_backups(probackup_catalog, wal):
    return probackup_catalog(backup("TST001", "2/FE000028", "2/FE000100"),
                             backup("TST002", "3/1000028", "3/1000100"),
                             wal=wal)


@pytest.mark.parametrize("cmd", ["audit", "check"])
def test_probackup_archive_complete(auditor, probackup_catalog, cmd):
    catalog = two_backups(probackup_catalog, SEGMENTS)

    args = ("check", "-B", catalog, "--level=checksums") if cmd == "check" \
        else ("audit", "-B", catalog)
    r = auditor(*args)

    assert "Missing WAL segment" not in r.stdout, r.stdout
    assert "no WAL gaps between TST001 and TST002 (2 completed backups)" in r.stdout, r.stdout
    if cmd == "check":
        assert "WAL archive: no gaps detected (4 segments)" in r.stdout, r.stdout


def test_probackup_missing_segment_named(auditor, probackup_catalog):
    catalog = two_backups(probackup_catalog, [s for s in SEGMENTS if s != MISSING])

    r = auditor("check", "-B", catalog, "--level=checksums")

    assert f"missing bridge segment {MISSING}" in r.stdout, r.stdout
    assert f"WAL gap: missing segment {MISSING}" in r.stdout, r.stdout


def test_basebackup_stream_wal(auditor, basebackup_dir):
    root = basebackup_dir("full", "2/FF000028", "3/100", pg_wal=SEGMENTS[1:3])

    r = auditor("check", "-B", root, "--level=checksums")

    assert "Missing WAL segment" not in r.stdout, r.stdout
    assert "WAL not verified" not in r.stdout, r.stdout


def test_pgbackrest_not_checked(auditor, pgbackrest_repo):
    repo = pgbackrest_repo({"main": [{"label": "20261001-100000F", "type": "full",
                                      "start-lsn": "2/FE000028", "stop-lsn": "3/100"}]})

    r = auditor("check", "-B", repo, "--level=checksums")

    assert "Missing WAL segment" not in r.stdout, r.stdout
    assert "[NOT CHECKED] pgBackRest WAL archive format is not scanned" in r.stdout, r.stdout
