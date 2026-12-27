"""Time zones: timestamps read from metadata, shown in local time of this host."""

import pytest


def probackup(backup_id, start, end):
    return {"id": backup_id, "mode": "FULL", "status": "OK",
            "start-time": f"'{start}'", "end-time": f"'{end}'"}


def start_line(output):
    return next(line for line in output.splitlines() if "Start Time:" in line)


@pytest.mark.parametrize("tz, shown, zone", [
    ("UTC", "2026-10-01 10:00:00 +00:00", "UTC"),
    ("Asia/Tokyo", "2026-10-01 19:00:00 +09:00", "JST"),
])
def test_probackup_utc_time_shown_in_host_zone(auditor, probackup_catalog, tz, shown, zone):
    # pg_probackup writes backup.control times in UTC with "+00"
    catalog = probackup_catalog(probackup("TST001", "2026-10-01 10:00:00+00",
                                          "2026-10-01 10:05:00+00"))

    r = auditor("info", "-B", catalog, "--backup-id", "TST001", tz=tz)

    assert shown in start_line(r.stdout), r.stdout
    assert f"Times are local to this host ({zone})" in r.stdout
    assert "Duration:        5m" in r.stdout or "5m 0s" in r.stdout


def test_list_header_names_host_zone(auditor, probackup_catalog):
    catalog = probackup_catalog(probackup("TST001", "2026-10-01 10:00:00+00",
                                          "2026-10-01 10:05:00+00"))

    r = auditor("list", "-B", catalog, tz="Asia/Tokyo")

    assert "Times are local to this host (JST)" in r.stdout, r.stdout
    assert "2026-10-01 19:00:00 +09:00" in r.stdout
    assert "2026-10-01 19:05:00 +09:00" in r.stdout


def test_summer_and_winter_offsets(auditor, probackup_catalog):
    catalog = probackup_catalog(probackup("SUMMER", "2026-07-01 10:00:00+00", "2026-07-01 10:05:00+00"),
                                probackup("WINTER", "2026-01-15 10:00:00+00", "2026-01-15 10:05:00+00"))

    summer = auditor("info", "-B", catalog, "--backup-id", "SUMMER", tz="Europe/Berlin")
    winter = auditor("info", "-B", catalog, "--backup-id", "WINTER", tz="Europe/Berlin")

    assert "2026-07-01 12:00:00 +02:00" in start_line(summer.stdout), summer.stdout
    assert "2026-01-15 11:00:00 +01:00" in start_line(winter.stdout), winter.stdout
    assert "local to this host (CET/CEST)" in summer.stdout


@pytest.mark.parametrize("label_time, shown", [
    ("2026-10-01 10:00:00 UTC", "2026-10-01 10:00:00 +00:00"),
    ("2026-10-01 10:00:00 MSK", "2026-10-01 07:00:00 +00:00"),   # Europe/Moscow, UTC+3
    ("2026-10-01 10:00:00 CEST", "2026-10-01 08:00:00 +00:00"),
    ("2026-10-01 10:00:00 +05", "2026-10-01 05:00:00 +00:00"),   # numeric tzdata abbreviation
])
def test_basebackup_start_time_zone(auditor, basebackup_dir, label_time, shown):
    root = basebackup_dir("full", "0/2000028", "0/2000100", start_time=label_time)

    r = auditor("info", "-B", root, "--backup-id", "20261001-100000", tz="UTC")

    assert shown in start_line(r.stdout), r.stdout
    assert "time zone" not in r.stderr


def test_basebackup_moscow_before_2014(auditor, basebackup_dir):
    # MSK was UTC+4 from 2011 to 2014-10-26
    root = basebackup_dir("full", "0/2000028", "0/2000100",
                          start_time="2013-06-01 10:00:00 MSK")

    r = auditor("info", "-B", root, "--backup-id", "20130601-100000", tz="UTC")

    assert "2013-06-01 06:00:00 +00:00" in start_line(r.stdout), r.stdout


def test_basebackup_ambiguous_zone(auditor, basebackup_dir):
    root = basebackup_dir("full", "0/2000028", "0/2000100",
                          start_time="2026-10-01 10:00:00 IST")

    r = auditor("info", "-B", root, "--backup-id", "20261001-100000", tz="UTC")

    # PostgreSQL Default set: IST is Israel Standard Time
    assert "2026-10-01 08:00:00 +00:00" in start_line(r.stdout), r.stdout
    assert 'time zone "IST" in backup_label is ambiguous' in r.stderr
    assert "UTC+02:00 (PostgreSQL Default set)" in r.stderr


def test_basebackup_unknown_zone(auditor, basebackup_dir):
    root = basebackup_dir("full", "0/2000028", "0/2000100",
                          start_time="2026-10-01 10:00:00 XYZT")

    r = auditor("info", "-B", root, "--backup-id", "20261001-100000", tz="Asia/Tokyo")

    assert "2026-10-01 10:00:00 +09:00" in start_line(r.stdout), r.stdout
    assert 'time zone "XYZT" in backup_label not recognized' in r.stderr
