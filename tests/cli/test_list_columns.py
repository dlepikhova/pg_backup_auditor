"""
`list` table columns stay aligned when backup IDs are longer than the
default BACKUP ID width (pgBackRest diff/incr labels are 33 characters).
"""

FULL = "20261130-135331F"
DIFF = "20261130-135331F_20261130-135340D"
INCR = "20261130-135331F_20261130-135350I"


def test_long_ids_keep_columns_aligned(auditor, pgbackrest_repo):
    root = pgbackrest_repo({"demo": [
        {"label": FULL, "type": "full", "start-lsn": "0/2000028", "stop-lsn": "0/2000100"},
        {"label": DIFF, "type": "diff", "prior": FULL,
         "start-lsn": "0/3000028", "stop-lsn": "0/3000100"},
        {"label": INCR, "type": "incr", "prior": DIFF,
         "start-lsn": "0/4000028", "stop-lsn": "0/4000100"},
    ]})

    r = auditor("list", "-B", root)
    assert r.returncode == 0, r.stdout

    lines = r.stdout.splitlines()
    header = next(i for i, l in enumerate(lines) if l.startswith("BACKUP ID"))
    rows = [l for l in lines[header + 2:] if "localhost" in l]
    assert len(rows) == 3, r.stdout

    # Python indexes code points: a tree character is one display column
    expected = lines[header].index("NODE")
    assert len(lines[header + 1].split(" ")[0]) == expected - 1, r.stdout
    for row in rows:
        assert row.index("localhost") == expected, r.stdout
