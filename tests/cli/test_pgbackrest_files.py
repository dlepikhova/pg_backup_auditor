"""pgBackRest files as stored in the repository: compressed, referenced from
a prior backup, bundled, block incremental.  rck in backup.manifest is the
SHA1 of the stored bytes, checksum the SHA1 of the original file."""

import gzip
import hashlib
import json

FULL = "20261001-100000F"
DIFF = "20261001-100000F_20261001-110000D"
FILES = {"pg_data/PG_VERSION": b"17\n", "pg_data/global/pg_control": bytes(8192),
         "pg_data/base/1/1259": bytes(range(256)) * 32}
CHECK = ("check", "--level=checksums", "--skip-wal")


def sha1(data):
    return hashlib.sha1(data).hexdigest()


def add_files(backup_dir, files, compress="gz", bundle=False, reference=None,
              block=(), rck=True):
    """Store files in backup_dir as pgBackRest does and list them in its manifest.

    reference maps a file name to the label of the backup that holds it."""
    reference = reference or {}
    ext = "" if compress == "none" else "." + compress
    entries, chunks, offset = [], [], 0
    for name, data in files.items():
        stored = gzip.compress(data) if compress == "gz" else data
        entry = {"checksum": sha1(data), "repo-size": len(stored), "size": len(data)}
        if rck:
            entry["rck"] = sha1(stored)
        if name in reference:
            entry["reference"] = reference[name]
        elif bundle:
            entry.update({"bni": 1, "bno": offset})
            chunks.append(stored)
            offset += len(stored)
        else:
            path = backup_dir / (name + (".pgbi" if name in block else ext))
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(stored)
        if name in block:
            entry.update({"bi": 1, "bim": 1})
        entries.append(f"{name}={json.dumps(entry, separators=(',', ':'))}")
    if chunks:
        (backup_dir / "bundle").mkdir()
        (backup_dir / "bundle" / "1").write_bytes(b"".join(chunks))

    for plain in FILES:
        if compress != "none" or bundle or plain in reference:
            (backup_dir / plain).unlink(missing_ok=True)

    manifest = (backup_dir / "backup.manifest").read_text()
    manifest += "".join(e + "\n" for e in entries)
    manifest += f"\n[backup:option]\noption-compress-type=\"{compress}\"\n"
    for name in ("backup.manifest", "backup.manifest.copy"):
        (backup_dir / name).write_text(manifest)


def repo_with(pgbackrest_repo, diff=False):
    backups = [{"label": FULL, "type": "full", "start-lsn": "0/2000028", "stop-lsn": "0/2000100"}]
    if diff:
        backups.append({"label": DIFF, "type": "diff", "prior": FULL,
                        "start-lsn": "0/3000028", "stop-lsn": "0/3000100"})
    root = pgbackrest_repo({"demo": backups})
    return root, root / "backup" / "demo"


def flip_byte(path, pos):
    data = bytearray(path.read_bytes())
    data[pos] ^= 0xFF
    path.write_bytes(data)


def test_compressed_files_found(auditor, pgbackrest_repo):
    root, stanza = repo_with(pgbackrest_repo)
    add_files(stanza / FULL, FILES)

    r = auditor(*CHECK, "-B", root)
    assert r.returncode == 0, r.stdout
    assert "Missing" not in r.stdout, r.stdout

    r = auditor("check", "-B", root)
    assert "Missing" not in r.stdout, r.stdout

    r = auditor("info", "-B", root, "-i", FULL)
    assert "Compression:     gz" in r.stdout, r.stdout


def test_compressed_file_corrupted(auditor, pgbackrest_repo):
    root, stanza = repo_with(pgbackrest_repo)
    add_files(stanza / FULL, FILES)
    flip_byte(stanza / FULL / "pg_data/base/1/1259.gz", 20)

    r = auditor(*CHECK, "-B", root)

    assert r.returncode == 2, r.stdout
    assert "SHA1 mismatch: pg_data/base/1/1259" in r.stdout, r.stdout


def test_diff_files_from_prior_backup(auditor, pgbackrest_repo):
    root, stanza = repo_with(pgbackrest_repo, diff=True)
    add_files(stanza / FULL, FILES)
    add_files(stanza / DIFF, FILES, reference={"pg_data/PG_VERSION": FULL,
                                               "pg_data/base/1/1259": FULL})

    r = auditor(*CHECK, "-B", root)
    assert r.returncode == 0, r.stdout
    assert "Missing" not in r.stdout, r.stdout

    (stanza / FULL / "pg_data/PG_VERSION.gz").unlink()
    r = auditor(*CHECK, "-B", root)
    assert r.returncode == 2, r.stdout
    assert f"Missing file: pg_data/PG_VERSION (in backup {FULL})" in r.stdout, r.stdout


def test_bundle(auditor, pgbackrest_repo):
    root, stanza = repo_with(pgbackrest_repo)
    add_files(stanza / FULL, FILES, bundle=True)
    bundle = stanza / FULL / "bundle" / "1"

    r = auditor(*CHECK, "-B", root)
    assert r.returncode == 0, r.stdout
    assert "Missing" not in r.stdout, r.stdout

    flip_byte(bundle, bundle.stat().st_size - 10)
    r = auditor(*CHECK, "-B", root)
    assert "SHA1 mismatch: pg_data/base/1/1259" in r.stdout, r.stdout
    assert r.stdout.count("SHA1 mismatch") == 1, r.stdout

    bundle.unlink()
    r = auditor(*CHECK, "-B", root)
    assert r.stdout.count("Missing bundle: bundle/1") == 1, r.stdout


def test_block_incremental(auditor, pgbackrest_repo):
    root, stanza = repo_with(pgbackrest_repo)
    add_files(stanza / FULL, FILES, block={"pg_data/base/1/1259"})

    r = auditor(*CHECK, "-B", root)
    assert r.returncode == 0, r.stdout

    flip_byte(stanza / FULL / "pg_data/base/1/1259.pgbi", 5)
    r = auditor(*CHECK, "-B", root)
    assert "SHA1 mismatch: pg_data/base/1/1259" in r.stdout, r.stdout


def test_uncompressed_without_rck(auditor, pgbackrest_repo):
    """Older manifests have no rck: checksum of the plain file is compared."""
    root, stanza = repo_with(pgbackrest_repo)
    add_files(stanza / FULL, FILES, compress="none", rck=False)

    r = auditor(*CHECK, "-B", root)
    assert r.returncode == 0, r.stdout

    flip_byte(stanza / FULL / "pg_data/base/1/1259", 7)
    r = auditor(*CHECK, "-B", root)
    assert "SHA1 mismatch: pg_data/base/1/1259" in r.stdout, r.stdout
