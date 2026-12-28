"""pg_basebackup backups in the formats PostgreSQL writes them."""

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

