"""WAL between consecutive backups in audit and check: what was actually checked."""

import pytest

SEGMENTS = [f"0000000100000000000000{n:02X}" for n in range(1, 6)]


def backup(backup_id, status, start, stop):
    return {"id": backup_id, "mode": "FULL", "status": status,
            "start-lsn": start, "stop-lsn": stop, "stream": "false"}


def run(auditor, cmd, catalog):
    if cmd == "check":
        return auditor("check", "-B", catalog, "--level=checksums")
    return auditor("audit", "-B", catalog)


@pytest.mark.parametrize("cmd", ["audit", "check"])
def test_one_backup_not_checked(auditor, probackup_catalog, cmd):
    catalog = probackup_catalog(backup("TST001", "OK", "0/5000028", "0/5000100"),
                                wal=SEGMENTS)

    r = run(auditor, cmd, catalog)

    assert "[NOT CHECKED]" in r.stdout, r.stdout
    assert "needs at least 2 completed backups (OK, DONE or WARNING), found 1: TST001" in r.stdout
    assert "gaps between" not in r.stdout


@pytest.mark.parametrize("cmd", ["audit", "check"])
def test_ok_names_first_and_last_backup(auditor, probackup_catalog, cmd):
    catalog = probackup_catalog(backup("TST001", "OK", "0/2000028", "0/2000100"),
                                backup("TST002", "DONE", "0/5000028", "0/5000100"),
                                wal=SEGMENTS)

    r = run(auditor, cmd, catalog)

    assert "gaps between TST001 and TST002 (2 completed backups)" in r.stdout, r.stdout


@pytest.mark.parametrize("cmd", ["audit", "check"])
def test_error_backup_not_counted(auditor, probackup_catalog, cmd):
    catalog = probackup_catalog(backup("TST001", "OK", "0/2000028", "0/2000100"),
                                backup("TST002", "ERROR", "0/3000028", "0/3000100"),
                                wal=SEGMENTS)

    r = run(auditor, cmd, catalog)

    assert "found 1: TST001" in r.stdout, r.stdout


@pytest.mark.parametrize("second", [
    {"mode": "DELTA", "parent-backup-id": "TST001"},   # same chain
    {"mode": "FULL"},                                  # next chain
], ids=["full-delta", "full-full"])
def test_gap_between_backups_is_warning(auditor, probackup_catalog, second):
    # Each backup has its own WAL; ...03 and ...04 only serve PITR between them
    catalog = probackup_catalog(backup("TST001", "OK", "0/2000028", "0/2000100"),
                                {**backup("TST002", "OK", "0/5000028", "0/5000100"), **second},
                                wal=[SEGMENTS[1], SEGMENTS[4]])
    gap = f"TST001 (stop=0/2000100) → TST002 (start=0/5000028): missing segment {SEGMENTS[2]}"

    r = run(auditor, "check", catalog)
    assert "[WARNING] WAL between backups has gaps, point-in-time recovery is not possible " \
           "across them:" in r.stdout, r.stdout
    assert gap in r.stdout
    assert "[WARNING] WAL archive has gaps, point-in-time recovery is not possible " \
           "across them:" in r.stdout
    # Fixture backups lack data files, so check FAILs on them; WAL adds no error
    wal = r.stdout[r.stdout.index("WAL Archive:"):r.stdout.index("Validation Summary")]
    assert "[ERROR]" not in wal, wal

    r = run(auditor, "audit", catalog)
    assert "[GAPS] point-in-time recovery is not possible across these gaps:" in r.stdout, r.stdout
    assert gap in r.stdout
    assert "Verdict: WARNING" in r.stdout
