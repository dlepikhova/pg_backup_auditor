"""audit Anomalies: notices, shown in real units, not affecting the verdict."""


def backup(backup_id, day, seconds):
    return {"id": backup_id, "mode": "FULL", "status": "OK", "data-bytes": "10485760",
            "start-time": f"'2026-10-0{day} 10:00:00+00'",
            "end-time": f"'2026-10-0{day} 10:00:{seconds:02d}+00'"}


def test_short_backup_is_notice(auditor, probackup_catalog):
    catalog = probackup_catalog(backup("TST001", 1, 30), backup("TST002", 2, 30),
                                backup("TST003", 3, 10))

    r = auditor("audit", "-B", catalog)

    assert "[NOTICE] TST003: took 10s (2.3x faster than avg 23s)" in r.stdout, r.stdout
    assert "Verdict: OK" in r.stdout
    assert "1 notice in Anomalies" in r.stdout
    assert r.returncode == 0
