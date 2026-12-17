"""check --level=checksums: files of a pg_probackup backup against
backup_content.control (presence, size, CRC-32C)."""

FILES = {"PG_VERSION": b"17\n", "base/1/1259": bytes(range(256)) * 32,
         "database_map": b"{}\n", "global/pg_control": bytes(8192),
         "backup_label": b"START WAL LOCATION: 0/2000028\n"}


def catalog_with_files(probackup_catalog):
    return probackup_catalog({"id": "TST001", "mode": "FULL", "status": "OK",
                              "program-version": "2.5.15", "server-version": "17",
                              "stream": "false", "files": FILES})


def database(catalog):
    return catalog / "backups" / "node1" / "TST001" / "database"


def test_intact_files(auditor, probackup_catalog):
    catalog = catalog_with_files(probackup_catalog)

    r = auditor("check", "-B", catalog, "--level=checksums", "--skip-wal")

    assert r.returncode == 0, r.stdout
    assert "CRC32C mismatch" not in r.stdout, r.stdout
    assert "Missing file" not in r.stdout, r.stdout


def test_corrupted_file(auditor, probackup_catalog):
    catalog = catalog_with_files(probackup_catalog)
    path = database(catalog) / "base/1/1259"
    data = bytearray(path.read_bytes())
    data[100] ^= 0xFF
    path.write_bytes(data)

    r = auditor("check", "-B", catalog, "--level=checksums", "--skip-wal")

    assert r.returncode == 2, r.stdout
    assert "CRC32C mismatch for base/1/1259" in r.stdout, r.stdout


def test_missing_file(auditor, probackup_catalog):
    catalog = catalog_with_files(probackup_catalog)
    (database(catalog) / "PG_VERSION").unlink()

    r = auditor("check", "-B", catalog, "--level=checksums", "--skip-wal")

    assert r.returncode == 2, r.stdout
    assert "Missing file: PG_VERSION" in r.stdout, r.stdout


def test_files_not_checked_below_checksums(auditor, probackup_catalog):
    catalog = catalog_with_files(probackup_catalog)
    (database(catalog) / "PG_VERSION").unlink()

    r = auditor("check", "-B", catalog, "--skip-wal")

    assert "Missing file" not in r.stdout, r.stdout
