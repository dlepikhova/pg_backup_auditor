"""WAL archive of pg_probackup with segments compressed by archive-push --compress.

Each segment is stored as <name>.gz.  It is present in the archive, but its
headers are not read without decompression.
"""

from conftest import lsn_segment

SEG = lsn_segment("0/2000028")


def catalog(probackup_catalog, wal):
    return probackup_catalog({"id": "A001", "mode": "FULL", "status": "OK",
                              "stream": "false"}, wal=wal)


def test_compressed_segment_is_present(auditor, probackup_catalog):
    root = catalog(probackup_catalog, (SEG + ".gz",))

    r = auditor("check", "--level=checksums", "-B", root)

    assert "Missing WAL segment" not in r.stdout, r.stdout
    assert "WAL headers not checked: 1 segment is compressed (.gz)" in r.stdout, r.stdout


def test_compressed_archive_headers_not_checked(auditor, probackup_catalog):
    root = catalog(probackup_catalog, (SEG + ".gz",))

    r = auditor("check", "--level=full", "-B", root)

    assert "all segment headers valid" not in r.stdout, r.stdout
    assert r.stdout.count("WAL headers not checked: 1 segment is compressed (.gz)") == 2, r.stdout


def test_audit_compressed_chain_restorable(auditor, probackup_catalog):
    root = catalog(probackup_catalog, (SEG + ".gz",))

    r = auditor("audit", "-B", root)

    assert r.returncode == 0, r.stdout
    assert "BROKEN" not in r.stdout, r.stdout


def test_partial_segment_is_missing(auditor, probackup_catalog):
    root = catalog(probackup_catalog, (SEG + ".gz.partial", SEG + ".partial"))

    r = auditor("check", "--level=checksums", "-B", root)

    assert f"Missing WAL segment: {SEG}" in r.stdout, r.stdout
