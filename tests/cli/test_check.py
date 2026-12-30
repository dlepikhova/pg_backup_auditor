"""check: exit codes and messages a script or monitoring relies on."""


def test_backup_id_not_found(auditor, probackup_catalog):
    catalog = probackup_catalog(("TST001", "FULL", "OK"))

    r = auditor("check", "-B", catalog, "--backup-id", "NOPE")

    assert r.returncode == 1
    assert "Backup not found: NOPE" in r.stderr


def test_nothing_eligible_for_validation(auditor, probackup_catalog):
    catalog = probackup_catalog(("TST001", "FULL", "ERROR"))

    r = auditor("check", "-B", catalog)

    assert r.returncode == 2
    assert "NO VALIDATION PERFORMED" in r.stdout


def test_interrupted_merge_skipped_with_hint(auditor, probackup_catalog):
    catalog = probackup_catalog(("TST001", "FULL", "MERGED"))

    r = auditor("check", "-B", catalog)

    assert "[SKIPPED] Status: MERGED" in r.stdout
    assert "rerun pg_probackup merge" in r.stdout


def test_child_of_corrupt_backup_is_a_chain_warning(auditor, probackup_catalog):
    # The DELTA itself is intact; only the chain is broken at the CORRUPT FULL
    catalog = probackup_catalog(("F001", "FULL", "CORRUPT"),
                                {"id": "D001", "mode": "DELTA", "status": "OK",
                                 "parent-backup-id": "F001"})

    r = auditor("check", "-B", catalog)

    # (fixture backups have no data files, so structure errors are expected)
    assert ("[WARNING] Chain broken: parent backup F001 has status CORRUPT, "
            "this backup cannot be restored from this catalog") in r.stdout, r.stdout
    assert "[ERROR] Parent backup F001" not in r.stdout
