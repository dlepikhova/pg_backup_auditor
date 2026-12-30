"""Backup size: the same data and WAL figures in list, audit and stat."""


def test_size_same_in_all_commands(auditor, probackup_catalog):
    catalog = probackup_catalog({"id": "TST001", "mode": "FULL", "status": "OK",
                                 "data-bytes": str(10 << 20), "wal-bytes": str(2 << 20)})

    r = auditor("list", "-B", catalog)
    row = next(line for line in r.stdout.splitlines() if line.startswith("TST001"))
    assert "10.0 MB" in row and "2.0 MB" in row, r.stdout
    assert "Total size: 10.0 MB" in r.stdout, r.stdout

    r = auditor("audit", "-B", catalog)
    assert "Total backup size:   12.0 MB (data 10.0 MB, WAL 2.0 MB)" in r.stdout, r.stdout

    r = auditor("stat", "-B", catalog)
    assert "12.0 MB (data 10.0 MB, WAL 2.0 MB)" in r.stdout, r.stdout
