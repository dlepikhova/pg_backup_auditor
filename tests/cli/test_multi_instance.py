"""
Catalogs that hold several instances or clusters, for every supported tool.

These tests pin the current behavior before the move to per-cluster
analysis. Where the output is wrong today the test says so ("Wrong now")
with the bug it shows; such a test is expected to fail once the bug is
fixed and must then be rewritten to the correct behavior.
"""

from conftest import lsn_segment


def segments(*lsns, timeline=1):
    return [lsn_segment(lsn, timeline) for lsn in lsns]


def archive_backup(backup_id, start, stop):
    return {"id": backup_id, "mode": "FULL", "status": "OK",
            "start-lsn": start, "stop-lsn": stop, "stream": "false"}


# ---------------------------------------------------------------- pg_probackup

def two_probackup_instances(probackup_catalog):
    """node1: A001, A002 with WAL ...01-...05; node2: B001, B002 with its own WAL."""
    root = probackup_catalog(archive_backup("A001", "0/2000028", "0/2000100"),
                             archive_backup("A002", "0/5000028", "0/5000100"),
                             wal=segments("0/1000000", "0/2000000", "0/3000000",
                                          "0/4000000", "0/5000000"))
    probackup_catalog(archive_backup("B001", "0/3000028", "0/3000100"),
                      archive_backup("B002", "0/8000028", "0/8000100"),
                      instance="node2",
                      wal=segments("0/1000000", "0/2000000", "0/3000000", "0/8000000"))
    return root


def test_probackup_instances_use_own_archive(auditor, probackup_catalog):
    root = two_probackup_instances(probackup_catalog)

    for args in (("audit",), ("check", "--level=checksums")):
        r = auditor(args[0], "-B", root, *args[1:])

        # Each instance is checked against its own WAL archive
        assert "pg_probackup, instance node1" in r.stdout, r.stdout
        assert "pg_probackup, instance node2" in r.stdout
        assert "wal/node1" in r.stdout and "wal/node2" in r.stdout
        assert "gaps between A001 and A002 (2 completed backups)" in r.stdout


def test_probackup_instances_no_gap_across_instances(auditor, probackup_catalog):
    root = two_probackup_instances(probackup_catalog)

    for args in (("audit",), ("check", "--level=checksums")):
        r = auditor(args[0], "-B", root, *args[1:])

        # Backups of different instances are never compared; the gap in
        # node2's own archive (...04-...07) is reported between its backups
        assert "A002 (stop=0/5000100) → B002" not in r.stdout, r.stdout
        assert "B001 (stop=0/3000100) → B002 (start=0/8000028)" in r.stdout


# ------------------------------------------------------------------ pgBackRest

def test_pgbackrest_parent_found_in_another_stanza(auditor, pgbackrest_repo):
    # Stanza "main" has only an incremental; its FULL (same label) is in "other"
    repo = pgbackrest_repo({
        "main": [{"label": "20261001-100000F_20261002-100000I", "type": "incr",
                  "prior": "20261001-100000F", "start-lsn": "0/5000028",
                  "stop-lsn": "0/5000100", "timestamp-start": 1790935200}],
        "other": [{"label": "20261001-100000F", "type": "full",
                   "start-lsn": "0/3000028", "stop-lsn": "0/3000100"}],
    })

    r = auditor("audit", "-B", repo)

    # Wrong now (bug 10): the parent is looked up by label in the whole
    # catalog; the incremental should be orphaned, not chained to "other"
    assert "Chain 1: 20261001-100000F  pgBackRest  2026-10-01  (+1 incremental)" in r.stdout, r.stdout
    assert "Orphaned" not in r.stdout


# --------------------------------------------------------------- pg_basebackup

def test_basebackup_incremental_needs_matching_parent_lsn(auditor, basebackup_dir):
    basebackup_dir("incr_a", "0/5000028", "0/5000100", incremental_from="0/2000028",
                   start_time="2026-10-02 10:00:00 UTC")
    root = basebackup_dir("full_b", "0/3000028", "0/3000100",
                          system_id=7300000000000000002)

    r = auditor("audit", "-B", root)

    # Correct: no FULL starts at the incremental's parent LSN
    assert "Orphaned Backups (1)" in r.stdout, r.stdout


def test_basebackup_incremental_chained_to_other_cluster(auditor, basebackup_dir):
    # Two clusters whose FULL backups start at the same LSN (common right
    # after initdb); the incremental belongs to cluster 1
    basebackup_dir("full_a", "0/2000028", "0/2000100", system_id=7300000000000000001)
    basebackup_dir("incr_a", "0/5000028", "0/5000100", incremental_from="0/2000028",
                   start_time="2026-10-02 10:00:00 UTC", system_id=7300000000000000001)
    root = basebackup_dir("full_b", "0/2000028", "0/2000100",
                          start_time="2026-10-01 11:00:00 UTC",
                          system_id=7300000000000000002)

    r = auditor("list", "-B", root)

    # Wrong now (bug 10): the parent is matched by LSN only, without the
    # system identifier, so either FULL may be taken as the parent
    assert r.stdout.count("└─ 20261002-100000I") == 1, r.stdout
    assert "Orphaned" not in auditor("audit", "-B", root).stdout


# ---------------------------------------------------------------- mixed tools

def test_pgbackrest_not_checked_against_probackup_archive(auditor, probackup_catalog,
                                                          pgbackrest_repo):
    root = probackup_catalog(archive_backup("TST001", "0/2000028", "0/2000100"),
                             wal=segments("0/1000000", "0/2000000", "0/3000000"))
    pgbackrest_repo({"main": [{"label": "20261001-110000F", "type": "full",
                               "start-lsn": "0/9000028", "stop-lsn": "0/9000100",
                               "timestamp-start": 1790852400}]},
                    root_name="catalog/repo")

    for args in (("audit",), ("check", "--level=checksums")):
        r = auditor(args[0], "-B", root, *args[1:])

        # pgBackRest WAL is reported as not checked, never checked against
        # pg_probackup's archive, and backups of the two tools are not compared
        assert "pgBackRest WAL archive format is not scanned" in r.stdout, r.stdout
        assert "000000010000000000000009" not in r.stdout
        assert "→ 20261001-110000F" not in r.stdout


def test_probackup_backup_id_checks_own_archive_only(auditor, probackup_catalog):
    root = two_probackup_instances(probackup_catalog)

    r = auditor("check", "-B", root, "--level=checksums", "--backup-id", "A002")

    # The gap in node2's archive does not belong to A002 of node1
    # (fixture backups have no data files, so the result itself is FAILED)
    assert "pg_probackup, instance node2" not in r.stdout, r.stdout
    assert "B001" not in r.stdout and "B002" not in r.stdout
    assert "gaps between A001 and A002 (2 completed backups)" in r.stdout


def test_probackup_backup_id_in_two_instances(auditor, probackup_catalog):
    # Same ID in both instances; node2 lacks the segment its A001 needs
    root = probackup_catalog(archive_backup("A001", "0/2000028", "0/2000100"),
                             wal=segments("0/2000000"))
    probackup_catalog(archive_backup("A001", "0/3000028", "0/3000100"),
                      instance="node2", wal=segments("0/2000000"))

    r = auditor("check", "-B", root, "--level=checksums", "--backup-id", "A001")

    assert "A001 (pg_probackup, instance node1)" in r.stdout, r.stdout
    assert "A001 (pg_probackup, instance node2)" in r.stdout
    assert lsn_segment("0/3000000") in r.stdout
    assert r.returncode == 2
