/*
 * test_backup_validator.c
 *
 * Unit tests for backup_validator: check_backup_checksums, compute_file_crc32c
 *
 * Copyright (C) 2026 Daria Lepikhova
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with this program.  If not, see <https://www.gnu.org/licenses/>.
 */


#define _POSIX_C_SOURCE 200809L
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
#include <sys/stat.h>
#include <stdint.h>
#include <unistd.h>
#include <check.h>
#include "../../include/types.h"
#include "../../include/common.h"
#include "../../include/sha256.h"
#include "test_helpers.h"

/* ------------------------------------------------------------------ *
 * Helpers
 * ------------------------------------------------------------------ */

static char test_dir[PATH_MAX];
static char backup_dir[PATH_MAX];

/*
 * Create a directory tree: backup_dir/database/subdir
 */
static void
make_dir(const char *path)
{
	char tmp[PATH_MAX];
	char *p;

	str_copy(tmp, path, sizeof(tmp));
	tmp[sizeof(tmp) - 1] = '\0';

	for (p = tmp + 1; *p; p++)
	{
		if (*p == '/')
		{
			*p = '\0';
			mkdir(tmp, 0755);
			*p = '/';
		}
	}
	mkdir(tmp, 0755);
}

/*
 * Write bytes to a file, creating parent directories as needed.
 */
static void
write_file(const char *path, const void *data, size_t len)
{
	FILE *fp = fopen(path, "wb");
	if (fp)
	{
		fwrite(data, 1, len, fp);
		fclose(fp);
	}
}

/*
 * Compute CRC32C of a byte buffer (same algorithm as production code).
 */
static uint32_t
buf_crc32c(const uint8_t *buf, size_t len)
{
	static uint32_t table[256];
	static int      initialized = 0;
	const uint32_t  poly = 0x82F63B78U;

	if (!initialized)
	{
		for (int i = 0; i < 256; i++)
		{
			uint32_t crc = (uint32_t) i;
			for (int j = 0; j < 8; j++)
				crc = (crc & 1) ? ((crc >> 1) ^ poly) : (crc >> 1);
			table[i] = crc;
		}
		initialized = 1;
	}

	uint32_t crc = ~0U;
	for (size_t i = 0; i < len; i++)
		crc = (crc >> 8) ^ table[(crc ^ buf[i]) & 0xFFU];
	return ~crc;
}

/* st_mode values pg_probackup writes: regular file 0600, directory 0700 */
#define MODE_REG 33152
#define MODE_DIR 16832

/*
 * Write a single-entry backup_content.control line in the format of
 * pg_probackup's write_backup_filelist.  size is write_size (-1: unchanged
 * since the parent), ext_num selects external_directories/externaldirN.
 */
static void
write_content_entry(const char *bdir, const char *path, int mode,
					long long size, uint32_t crc, const char *compress,
					int ext_num)
{
	char ctrl_path[PATH_MAX];
	FILE *fp;

	TEST_SNPRINTF(ctrl_path, "%s/backup_content.control", bdir);
	fp = fopen(ctrl_path, "w");
	if (!fp) return;

	fprintf(fp,
			"{\"path\":\"%s\", \"size\":\"%lld\", \"mode\":\"%d\","
			" \"is_datafile\":\"0\", \"is_cfs\":\"0\", \"crc\":\"%u\","
			" \"compress_alg\":\"%s\", \"external_dir_num\":\"%d\","
			" \"dbOid\":\"0\"}\n",
			path, size, mode, crc, compress, ext_num);
	fclose(fp);
}

static void
write_content_control(const char *bdir, const char *path, int mode,
					  long long size, uint32_t crc, const char *compress)
{
	write_content_entry(bdir, path, mode, size, crc, compress, 0);
}

/* Write data to database/<rel_path> of the test backup */
static void
write_db_file(const char *rel_path, const void *data, size_t len)
{
	char path[PATH_MAX];
	char *slash;

	TEST_SNPRINTF(path, "%s/database/%s", backup_dir, rel_path);
	slash = strrchr(path, '/');
	*slash = '\0';
	make_dir(path);
	*slash = '/';
	write_file(path, data, len);
}

static bool
has_text(char **msgs, int count, const char *text)
{
	for (int i = 0; i < count; i++)
		if (strstr(msgs[i], text) != NULL)
			return true;
	return false;
}

static void
setup_test_dirs(void)
{
	TEST_SNPRINTF(test_dir, "/tmp/pg_bv_test_%d", getpid());
	TEST_SNPRINTF(backup_dir, "%s/backup", test_dir);

	make_dir(test_dir);
	make_dir(backup_dir);
}

static void
teardown_test_dirs(void)
{
	char cmd[PATH_MAX + 16];
	TEST_SNPRINTF(cmd, "rm -rf %s", test_dir);
	TEST_SYSTEM(cmd);
}

/*
 * Populate a BackupInfo with minimal fields for testing.
 */
static BackupInfo
make_backup_info(BackupType type)
{
	BackupInfo info;
	memset(&info, 0, sizeof(info));
	str_copy(info.backup_id, "TESTID", sizeof(info.backup_id));
	str_copy(info.backup_path, backup_dir, sizeof(info.backup_path));
	info.type   = type;
	info.tool   = BACKUP_TOOL_PG_PROBACKUP;
	info.status = BACKUP_STATUS_OK;
	return info;
}

/* ------------------------------------------------------------------ *
 * compute_file_crc32c tests
 * ------------------------------------------------------------------ */

/* CRC32C of "123456789" is the well-known test vector 0xE3069283 */
START_TEST(test_crc_known_vector)
{
	const char *data = "123456789";
	char        path[PATH_MAX];

	setup_test_dirs();
	TEST_SNPRINTF(path, "%s/crc_test.bin", test_dir);
	write_file(path, data, strlen(data));

	uint32_t crc = 0;
	bool     ok  = compute_file_crc32c(path, &crc);

	ck_assert_msg(ok, "compute_file_crc32c should succeed");
	ck_assert_uint_eq(crc, 0xE3069283U);

	teardown_test_dirs();
}
END_TEST

START_TEST(test_crc_nonexistent_file)
{
	uint32_t crc = 0;
	bool     ok  = compute_file_crc32c("/tmp/this_file_does_not_exist_xyz", &crc);
	ck_assert_msg(!ok, "compute_file_crc32c should fail for missing file");
}
END_TEST

/* ------------------------------------------------------------------ *
 * check_backup_checksums tests
 * ------------------------------------------------------------------ */

/* No backup_content.control → returns NULL (tool not supported) */
START_TEST(test_no_content_control)
{
	setup_test_dirs();

	BackupInfo     info   = make_backup_info(BACKUP_TYPE_FULL);
	ValidationResult *res = check_backup_checksums(&info);

	ck_assert_ptr_null(res);

	teardown_test_dirs();
}
END_TEST

/* FULL backup, single file with correct CRC → 0 errors */
START_TEST(test_full_backup_file_ok)
{
	const uint8_t data[] = {0x01, 0x02, 0x03, 0x04, 0x05};
	uint32_t      crc    = buf_crc32c(data, sizeof(data));
	char          file_path[PATH_MAX];

	setup_test_dirs();

	/* Create database/base/1/ and write the file */
	char db_base[PATH_MAX];
	TEST_SNPRINTF(db_base, "%s/database/base/1", backup_dir);
	make_dir(db_base);
	TEST_SNPRINTF(file_path, "%s/1234", db_base);
	write_file(file_path, data, sizeof(data));

	write_content_control(backup_dir, "base/1/1234", MODE_REG,
						  sizeof(data), crc, "none");

	BackupInfo       info = make_backup_info(BACKUP_TYPE_FULL);
	ValidationResult *res = check_backup_checksums(&info);

	ck_assert_ptr_nonnull(res);
	ck_assert_int_eq(res->error_count, 0);
	free_validation_result(res);

	teardown_test_dirs();
}
END_TEST

/* FULL backup, non-zero size file missing → 1 error */
START_TEST(test_full_backup_missing_file)
{
	setup_test_dirs();

	char db_base[PATH_MAX];
	TEST_SNPRINTF(db_base, "%s/database/base/1", backup_dir);
	make_dir(db_base);
	/* Do NOT create the data file */

	write_content_control(backup_dir, "base/1/9999", MODE_REG,
						  1024, 0xDEADBEEFU, "none");

	BackupInfo       info = make_backup_info(BACKUP_TYPE_FULL);
	ValidationResult *res = check_backup_checksums(&info);

	ck_assert_ptr_nonnull(res);
	ck_assert_int_eq(res->error_count, 1);
	ck_assert_ptr_nonnull(strstr(res->errors[0], "Missing file"));
	free_validation_result(res);

	teardown_test_dirs();
}
END_TEST

/* DELTA backup, file missing from local database/ → 0 errors (belongs to parent) */
START_TEST(test_delta_backup_missing_file)
{
	setup_test_dirs();

	char db_base[PATH_MAX];
	TEST_SNPRINTF(db_base, "%s/database/base/1", backup_dir);
	make_dir(db_base);
	/* Do NOT create the data file: size >= 0 means it was written here */

	write_content_control(backup_dir, "base/1/9999", MODE_REG,
						  1024, 0xDEADBEEFU, "none");

	BackupInfo       info = make_backup_info(BACKUP_TYPE_DELTA);
	ValidationResult *res = check_backup_checksums(&info);

	ck_assert_ptr_nonnull(res);
	ck_assert_int_eq(res->error_count, 1);
	ck_assert_ptr_nonnull(strstr(res->errors[0], "Missing file"));
	free_validation_result(res);

	teardown_test_dirs();
}
END_TEST

/* size -1 in an incremental: unchanged since the parent, not stored → skipped */
START_TEST(test_delta_unchanged_file_skipped)
{
	setup_test_dirs();
	write_content_control(backup_dir, "base/1/9999", MODE_REG,
						  -1, 0, "none");

	BackupInfo       info = make_backup_info(BACKUP_TYPE_DELTA);
	ValidationResult *res = check_backup_checksums(&info);

	ck_assert_ptr_nonnull(res);
	ck_assert_int_eq(res->error_count, 0);
	free_validation_result(res);

	teardown_test_dirs();
}
END_TEST

/* size -1 in a FULL backup: metadata error */
START_TEST(test_full_unchanged_size_error)
{
	setup_test_dirs();
	write_content_control(backup_dir, "base/1/9999", MODE_REG,
						  -1, 0, "none");

	BackupInfo       info = make_backup_info(BACKUP_TYPE_FULL);
	ValidationResult *res = check_backup_checksums(&info);

	ck_assert_ptr_nonnull(res);
	ck_assert_int_eq(res->error_count, 1);
	ck_assert_ptr_nonnull(strstr(res->errors[0], "Invalid size -1"));
	free_validation_result(res);

	teardown_test_dirs();
}
END_TEST

/* CRC32C mismatch → 1 error */
START_TEST(test_crc_mismatch)
{
	const uint8_t data[] = {0xAA, 0xBB, 0xCC};
	char          file_path[PATH_MAX];

	setup_test_dirs();

	char db_base[PATH_MAX];
	TEST_SNPRINTF(db_base, "%s/database/base/1", backup_dir);
	make_dir(db_base);
	TEST_SNPRINTF(file_path, "%s/5678", db_base);
	write_file(file_path, data, sizeof(data));

	/* Write WRONG crc */
	write_content_control(backup_dir, "base/1/5678", MODE_REG,
						  sizeof(data), 0xDEADBEEFU, "none");

	BackupInfo       info = make_backup_info(BACKUP_TYPE_FULL);
	ValidationResult *res = check_backup_checksums(&info);

	ck_assert_ptr_nonnull(res);
	ck_assert_int_eq(res->error_count, 1);
	ck_assert_ptr_nonnull(strstr(res->errors[0], "CRC32C mismatch"));
	free_validation_result(res);

	teardown_test_dirs();
}
END_TEST

/* Size mismatch → 1 error */
START_TEST(test_size_mismatch)
{
	const uint8_t data[] = {0x01, 0x02, 0x03};
	uint32_t      crc    = buf_crc32c(data, sizeof(data));
	char          file_path[PATH_MAX];

	setup_test_dirs();

	char db_base[PATH_MAX];
	TEST_SNPRINTF(db_base, "%s/database/base/1", backup_dir);
	make_dir(db_base);
	TEST_SNPRINTF(file_path, "%s/3333", db_base);
	write_file(file_path, data, sizeof(data));

	/* Write WRONG size (actual is 3, stored claims 999) */
	write_content_control(backup_dir, "base/1/3333", MODE_REG,
						  999, crc, "none");

	BackupInfo       info = make_backup_info(BACKUP_TYPE_FULL);
	ValidationResult *res = check_backup_checksums(&info);

	ck_assert_ptr_nonnull(res);
	ck_assert_int_eq(res->error_count, 1);
	ck_assert_ptr_nonnull(strstr(res->errors[0], "Size mismatch"));
	free_validation_result(res);

	teardown_test_dirs();
}
END_TEST

/* Zero-size entry: file not on disk → 0 errors (skipped) */
START_TEST(test_zero_size_file_skipped)
{
	setup_test_dirs();

	char db_base[PATH_MAX];
	TEST_SNPRINTF(db_base, "%s/database/base/1", backup_dir);
	make_dir(db_base);
	/* Do NOT create the data file */

	write_content_control(backup_dir, "base/1/7777", MODE_REG,
						  0, 0, "none");

	BackupInfo       info = make_backup_info(BACKUP_TYPE_FULL);
	ValidationResult *res = check_backup_checksums(&info);

	ck_assert_ptr_nonnull(res);
	ck_assert_int_eq(res->error_count, 0);
	free_validation_result(res);

	teardown_test_dirs();
}
END_TEST

/* global/pg_control with wrong CRC → 0 errors (excluded from CRC check) */
START_TEST(test_pg_control_excluded)
{
	const uint8_t data[16384] = {0};  /* 16 KB of zeros */
	char          file_path[PATH_MAX];

	setup_test_dirs();

	char global_dir[PATH_MAX];
	TEST_SNPRINTF(global_dir, "%s/database/global", backup_dir);
	make_dir(global_dir);
	TEST_SNPRINTF(file_path, "%s/pg_control", global_dir);
	write_file(file_path, data, sizeof(data));

	/* Write deliberately wrong CRC */
	write_content_control(backup_dir, "global/pg_control", MODE_REG,
						  sizeof(data), 0xDEADBEEFU, "none");

	BackupInfo       info = make_backup_info(BACKUP_TYPE_FULL);
	ValidationResult *res = check_backup_checksums(&info);

	ck_assert_ptr_nonnull(res);
	ck_assert_int_eq(res->error_count, 0);
	free_validation_result(res);

	teardown_test_dirs();
}
END_TEST

/* Directory entries are silently skipped */
START_TEST(test_dir_entries_skipped)
{
	setup_test_dirs();

	char db_base[PATH_MAX];
	TEST_SNPRINTF(db_base, "%s/database/base/1", backup_dir);
	make_dir(db_base);

	/* Not a regular file by mode: skipped even with a non-zero size */
	write_content_control(backup_dir, "base/1", MODE_DIR,
						  4096, 0, "none");

	BackupInfo       info = make_backup_info(BACKUP_TYPE_FULL);
	ValidationResult *res = check_backup_checksums(&info);

	ck_assert_ptr_nonnull(res);
	ck_assert_int_eq(res->error_count, 0);
	free_validation_result(res);

	teardown_test_dirs();
}
END_TEST

/* Compressed file: crc covers the stored (compressed) bytes */
START_TEST(test_compressed_file_crc)
{
	const uint8_t data[] = {0x1F, 0x8B, 0x08};  /* gzip magic bytes */

	setup_test_dirs();
	write_db_file("base/1/2222", data, sizeof(data));

	write_content_control(backup_dir, "base/1/2222", MODE_REG, sizeof(data),
						  buf_crc32c(data, sizeof(data)), "zlib");

	BackupInfo       info = make_backup_info(BACKUP_TYPE_FULL);
	ValidationResult *res = check_backup_checksums(&info);

	ck_assert_ptr_nonnull(res);
	ck_assert_int_eq(res->error_count, 0);
	free_validation_result(res);

	write_content_control(backup_dir, "base/1/2222", MODE_REG, sizeof(data),
						  0xDEADBEEFU, "zlib");
	res = check_backup_checksums(&info);
	ck_assert_int_eq(res->error_count, 1);
	ck_assert_ptr_nonnull(strstr(res->errors[0], "CRC32C mismatch"));
	free_validation_result(res);

	teardown_test_dirs();
}
END_TEST

/* external_dir_num N: file is under external_directories/externaldirN */
START_TEST(test_external_dir_file)
{
	const uint8_t data[] = {0x10, 0x20};
	char          path[PATH_MAX];

	setup_test_dirs();
	TEST_SNPRINTF(path, "%s/external_directories/externaldir2/conf", backup_dir);
	make_dir(path);
	TEST_SNPRINTF(path, "%s/external_directories/externaldir2/conf/app.conf",
				  backup_dir);
	write_file(path, data, sizeof(data));

	write_content_entry(backup_dir, "conf/app.conf", MODE_REG, sizeof(data),
						buf_crc32c(data, sizeof(data)), "none", 2);

	BackupInfo       info = make_backup_info(BACKUP_TYPE_FULL);
	ValidationResult *res = check_backup_checksums(&info);

	ck_assert_ptr_nonnull(res);
	ck_assert_int_eq(res->error_count, 0);
	free_validation_result(res);

	/* Same file under database/ only → missing */
	remove(path);
	write_db_file("conf/app.conf", data, sizeof(data));
	res = check_backup_checksums(&info);
	ck_assert_int_eq(res->error_count, 1);
	ck_assert_ptr_nonnull(strstr(res->errors[0], "Missing file"));
	free_validation_result(res);

	teardown_test_dirs();
}
END_TEST

/* pg_probackup 2.0.22-2.0.24 store CRC-32: CRC not compared, one warning */
START_TEST(test_crc32_versions_skip_crc)
{
	const uint8_t data[] = {0xAA, 0xBB, 0xCC};

	setup_test_dirs();
	write_db_file("base/1/5678", data, sizeof(data));
	write_content_control(backup_dir, "base/1/5678", MODE_REG,
						  sizeof(data), 0xDEADBEEFU, "none");

	BackupInfo info = make_backup_info(BACKUP_TYPE_FULL);
	str_copy(info.tool_version, "2.0.23", sizeof(info.tool_version));
	ValidationResult *res = check_backup_checksums(&info);

	ck_assert_ptr_nonnull(res);
	ck_assert_int_eq(res->error_count, 0);
	ck_assert_int_eq(res->warning_count, 1);
	ck_assert_ptr_nonnull(strstr(res->warnings[0], "CRC not verified"));
	free_validation_result(res);

	/* Size is still checked */
	write_content_control(backup_dir, "base/1/5678", MODE_REG,
						  999, 0xDEADBEEFU, "none");
	res = check_backup_checksums(&info);
	ck_assert_int_eq(res->error_count, 1);
	ck_assert_ptr_nonnull(strstr(res->errors[0], "Size mismatch"));
	free_validation_result(res);

	/* 2.0.21 and 2.0.25 store CRC-32C */
	write_content_control(backup_dir, "base/1/5678", MODE_REG,
						  sizeof(data), 0xDEADBEEFU, "none");
	str_copy(info.tool_version, "2.0.21", sizeof(info.tool_version));
	res = check_backup_checksums(&info);
	ck_assert(has_text(res->errors, res->error_count, "CRC32C mismatch"));
	free_validation_result(res);
	str_copy(info.tool_version, "2.0.25", sizeof(info.tool_version));
	res = check_backup_checksums(&info);
	ck_assert(has_text(res->errors, res->error_count, "CRC32C mismatch"));
	free_validation_result(res);

	teardown_test_dirs();
}
END_TEST

/* Line without path/size/mode → error, not skipped */
START_TEST(test_malformed_line)
{
	char path[PATH_MAX];

	setup_test_dirs();
	TEST_SNPRINTF(path, "%s/backup_content.control", backup_dir);
	write_file(path, "{\"path\":\"base/1/1\", \"crc\":\"0\"}\n", 31);

	BackupInfo       info = make_backup_info(BACKUP_TYPE_FULL);
	ValidationResult *res = check_backup_checksums(&info);

	ck_assert_ptr_nonnull(res);
	ck_assert_int_eq(res->error_count, 1);
	ck_assert_ptr_nonnull(strstr(res->errors[0], "line 1"));
	free_validation_result(res);

	teardown_test_dirs();
}
END_TEST

/* ================================================================== *
 * validate_backup_chain() tests
 * ================================================================== */

/*
 * Build a minimal BackupInfo for chain tests.
 * LSNs are left zero so the LSN-regression check is not triggered unless
 * the test explicitly sets them.
 */
static BackupInfo
make_chain_bi(const char *id, BackupType type, BackupStatus status,
			  const char *parent_id)
{
	BackupInfo bi;
	memset(&bi, 0, sizeof(bi));
	str_copy(bi.backup_id, id, sizeof(bi.backup_id));
	/* Empty backup_path: pg_probackup_validate_structure() returns NULL (not
	 * applicable for missing path), so connectivity tests are not polluted
	 * by missing on-disk files. */
	bi.backup_path[0] = '\0';
	bi.type   = type;
	bi.tool   = BACKUP_TOOL_PG_PROBACKUP;
	bi.status = status;
	if (parent_id != NULL)
		str_copy(bi.parent_backup_id, parent_id, sizeof(bi.parent_backup_id));
	return bi;
}

/* NULL input → NULL */
START_TEST(test_chain_null_input)
{
	ValidationResult *res = validate_backup_chain(NULL, NULL, NULL, VALIDATION_LEVEL_BASIC);
	ck_assert_ptr_null(res);
}
END_TEST

/* Non-pg_probackup tool → chain of one, no pg_probackup-specific checks */
START_TEST(test_chain_non_probackup)
{
	BackupInfo bi = make_chain_bi("B001", BACKUP_TYPE_FULL,
								  BACKUP_STATUS_OK, NULL);
	bi.tool = BACKUP_TOOL_PG_BASEBACKUP;

	ValidationResult *res = validate_backup_chain(&bi, NULL, NULL, VALIDATION_LEVEL_BASIC);
	ck_assert_ptr_nonnull(res);
	ck_assert_int_eq(res->error_count, 0);
	free_validation_result(res);
}
END_TEST

/* FULL, no parent → 0 errors */
START_TEST(test_chain_full_ok)
{
	BackupInfo bi = make_chain_bi("FULL01", BACKUP_TYPE_FULL,
								  BACKUP_STATUS_OK, NULL);

	ValidationResult *res = validate_backup_chain(&bi, &bi, NULL, VALIDATION_LEVEL_BASIC);
	ck_assert_ptr_nonnull(res);
	ck_assert_int_eq(res->error_count,   0);
	ck_assert_int_eq(res->warning_count, 0);
	ck_assert_int_eq(res->status, BACKUP_STATUS_OK);
	free_validation_result(res);
}
END_TEST

/* FULL with unexpected parent_backup_id → 1 error */
START_TEST(test_chain_full_unexpected_parent)
{
	BackupInfo bi = make_chain_bi("FULL02", BACKUP_TYPE_FULL,
								  BACKUP_STATUS_OK, "PHANTOM");

	ValidationResult *res = validate_backup_chain(&bi, &bi, NULL, VALIDATION_LEVEL_BASIC);
	ck_assert_ptr_nonnull(res);
	ck_assert_int_ge(res->error_count, 1);
	ck_assert_ptr_nonnull(strstr(res->errors[0], "unexpected parent_backup_id"));
	free_validation_result(res);
}
END_TEST

/* DELTA → FULL (2-level chain), all OK → 0 errors */
START_TEST(test_chain_delta_single_ok)
{
	BackupInfo full  = make_chain_bi("FULL10", BACKUP_TYPE_FULL,
									 BACKUP_STATUS_OK, NULL);
	BackupInfo delta = make_chain_bi("DELT10", BACKUP_TYPE_DELTA,
									 BACKUP_STATUS_OK, "FULL10");
	full.next  = NULL;
	delta.next = &full;

	ValidationResult *res = validate_backup_chain(&delta, &delta, NULL, VALIDATION_LEVEL_BASIC);
	ck_assert_ptr_nonnull(res);
	ck_assert_int_eq(res->error_count,   0);
	ck_assert_int_eq(res->warning_count, 0);
	free_validation_result(res);
}
END_TEST

/* DELTA2 → DELTA1 → FULL (3-level chain), all OK → 0 errors */
START_TEST(test_chain_delta_multi_ok)
{
	BackupInfo full   = make_chain_bi("FULL20", BACKUP_TYPE_FULL,
									  BACKUP_STATUS_OK, NULL);
	BackupInfo delta1 = make_chain_bi("DELT21", BACKUP_TYPE_DELTA,
									  BACKUP_STATUS_OK, "FULL20");
	BackupInfo delta2 = make_chain_bi("DELT22", BACKUP_TYPE_DELTA,
									  BACKUP_STATUS_OK, "DELT21");
	full.next   = NULL;
	delta1.next = &full;
	delta2.next = &delta1;

	ValidationResult *res = validate_backup_chain(&delta2, &delta2, NULL, VALIDATION_LEVEL_BASIC);
	ck_assert_ptr_nonnull(res);
	ck_assert_int_eq(res->error_count,   0);
	ck_assert_int_eq(res->warning_count, 0);
	free_validation_result(res);
}
END_TEST

/* DELTA with no parent_backup_id → 1 error */
START_TEST(test_chain_no_parent_id)
{
	BackupInfo bi = make_chain_bi("DELT30", BACKUP_TYPE_DELTA,
								  BACKUP_STATUS_OK, NULL);

	ValidationResult *res = validate_backup_chain(&bi, &bi, NULL, VALIDATION_LEVEL_BASIC);
	ck_assert_ptr_nonnull(res);
	ck_assert_int_ge(res->error_count, 1);
	ck_assert_ptr_nonnull(strstr(res->errors[0], "no parent_backup_id"));
	free_validation_result(res);
}
END_TEST

/* DELTA whose parent_id is not in catalog → 1 error "not found" */
START_TEST(test_chain_missing_parent)
{
	BackupInfo bi = make_chain_bi("DELT40", BACKUP_TYPE_DELTA,
								  BACKUP_STATUS_OK, "GHOST1");

	ValidationResult *res = validate_backup_chain(&bi, &bi, NULL, VALIDATION_LEVEL_BASIC);
	ck_assert_ptr_nonnull(res);
	ck_assert_int_ge(res->error_count, 1);
	bool found = false;
	for (int i = 0; i < res->error_count; i++)
		if (strstr(res->errors[i], "not found")) found = true;
	ck_assert_msg(found, "expected error about parent not found");
	free_validation_result(res);
}
END_TEST

/* DELTA whose parent has CORRUPT status → chain warning, the DELTA itself is fine */
START_TEST(test_chain_corrupt_parent)
{
	BackupInfo full  = make_chain_bi("FULL50", BACKUP_TYPE_FULL,
									 BACKUP_STATUS_CORRUPT, NULL);
	BackupInfo delta = make_chain_bi("DELT50", BACKUP_TYPE_DELTA,
									 BACKUP_STATUS_OK, "FULL50");
	full.next  = NULL;
	delta.next = &full;

	ValidationResult *res = validate_backup_chain(&delta, &delta, NULL, VALIDATION_LEVEL_BASIC);
	ck_assert_ptr_nonnull(res);
	ck_assert_int_eq(res->error_count, 0);
	bool found = false;
	for (int i = 0; i < res->warning_count; i++)
		if (strstr(res->warnings[i], "Chain broken") && strstr(res->warnings[i], "CORRUPT")) found = true;
	ck_assert_msg(found, "expected chain warning about CORRUPT parent");
	free_validation_result(res);
}
END_TEST

/* DELTA whose parent has ORPHAN status → chain warning, the DELTA itself is fine */
START_TEST(test_chain_orphan_parent)
{
	BackupInfo full  = make_chain_bi("FULL60", BACKUP_TYPE_FULL,
									 BACKUP_STATUS_ORPHAN, NULL);
	BackupInfo delta = make_chain_bi("DELT60", BACKUP_TYPE_DELTA,
									 BACKUP_STATUS_OK, "FULL60");
	full.next  = NULL;
	delta.next = &full;

	ValidationResult *res = validate_backup_chain(&delta, &delta, NULL, VALIDATION_LEVEL_BASIC);
	ck_assert_ptr_nonnull(res);
	ck_assert_int_eq(res->error_count, 0);
	bool found = false;
	for (int i = 0; i < res->warning_count; i++)
		if (strstr(res->warnings[i], "Chain broken") && strstr(res->warnings[i], "ORPHAN")) found = true;
	ck_assert_msg(found, "expected chain warning about ORPHAN parent");
	free_validation_result(res);
}
END_TEST

/* DELTA with LSN regression vs parent → 1 warning */
START_TEST(test_chain_lsn_regression)
{
	BackupInfo full  = make_chain_bi("FULL70", BACKUP_TYPE_FULL,
									 BACKUP_STATUS_OK, NULL);
	BackupInfo delta = make_chain_bi("DELT70", BACKUP_TYPE_DELTA,
									 BACKUP_STATUS_OK, "FULL70");
	full.start_lsn  = 0x2000000;
	full.stop_lsn   = 0x3000000;
	delta.start_lsn = 0x1000000;  /* earlier than parent.start_lsn — regression */
	delta.stop_lsn  = 0x2000000;
	full.next  = NULL;
	delta.next = &full;

	ValidationResult *res = validate_backup_chain(&delta, &delta, NULL, VALIDATION_LEVEL_BASIC);
	ck_assert_ptr_nonnull(res);
	ck_assert_int_eq(res->error_count, 0);
	ck_assert_int_ge(res->warning_count, 1);
	bool found = false;
	for (int i = 0; i < res->warning_count; i++)
		if (strstr(res->warnings[i], "LSN regression")) found = true;
	ck_assert_msg(found, "expected LSN regression warning");
	free_validation_result(res);
}
END_TEST

/* DELTA pointing to itself → cycle detected → 1 error */
START_TEST(test_chain_cycle)
{
	BackupInfo bi = make_chain_bi("CYCL80", BACKUP_TYPE_DELTA,
								  BACKUP_STATUS_OK, "CYCL80");
	bi.next = &bi;  /* points to itself in the list too */

	ValidationResult *res = validate_backup_chain(&bi, &bi, NULL, VALIDATION_LEVEL_BASIC);
	ck_assert_ptr_nonnull(res);
	ck_assert_int_ge(res->error_count, 1);
	bool found = false;
	for (int i = 0; i < res->error_count; i++)
		if (strstr(res->errors[i], "Circular") ||
			strstr(res->errors[i], "excessively deep")) found = true;
	ck_assert_msg(found, "expected cycle/depth error");
	free_validation_result(res);
}
END_TEST

/* ================================================================== *
 * validate_backup_metadata() tests
 * ================================================================== */

/*
 * Helper: build a fully valid BackupInfo pointing to an existing directory.
 */
static void
fill_valid_backup(BackupInfo *b)
{
	memset(b, 0, sizeof(*b));
	strcpy(b->backup_id, "TEST0001");
	strcpy(b->backup_path, "/tmp");   /* always exists */
	b->start_time = 1000;
	b->end_time   = 2000;
	b->start_lsn  = 0x1000000;
	b->stop_lsn   = 0x2000000;
	b->timeline   = 1;
	b->pg_version = 170000;
	b->status     = BACKUP_STATUS_OK;
	b->type       = BACKUP_TYPE_FULL;
}

/* NULL input → NULL returned (no crash) */
START_TEST(test_meta_null_info)
{
	ValidationResult *res = validate_backup_metadata(NULL);
	ck_assert_ptr_null(res);
}
END_TEST

/* All fields valid → OK, 0 errors, 0 warnings */
START_TEST(test_meta_valid_backup)
{
	BackupInfo b;
	fill_valid_backup(&b);

	ValidationResult *res = validate_backup_metadata(&b);
	ck_assert_ptr_nonnull(res);
	ck_assert_int_eq(res->error_count,   0);
	ck_assert_int_eq(res->warning_count, 0);
	ck_assert_int_eq(res->status, BACKUP_STATUS_OK);
	free_validation_result(res);
}
END_TEST

/* Empty backup_id → 1 error */
START_TEST(test_meta_missing_backup_id)
{
	BackupInfo b;
	fill_valid_backup(&b);
	b.backup_id[0] = '\0';

	ValidationResult *res = validate_backup_metadata(&b);
	ck_assert_ptr_nonnull(res);
	ck_assert_int_gt(res->error_count, 0);
	ck_assert(strstr(res->errors[0], "backup_id") != NULL);
	free_validation_result(res);
}
END_TEST

/* Empty backup_path → 1 error */
START_TEST(test_meta_missing_backup_path)
{
	BackupInfo b;
	fill_valid_backup(&b);
	b.backup_path[0] = '\0';

	ValidationResult *res = validate_backup_metadata(&b);
	ck_assert_ptr_nonnull(res);
	ck_assert_int_gt(res->error_count, 0);
	ck_assert(strstr(res->errors[0], "backup_path") != NULL);
	free_validation_result(res);
}
END_TEST

/* Non-existent backup_path → 1 error "does not exist" */
START_TEST(test_meta_nonexistent_path)
{
	BackupInfo b;
	fill_valid_backup(&b);
	strcpy(b.backup_path, "/tmp/pg_bv_nonexistent_path_12345");

	ValidationResult *res = validate_backup_metadata(&b);
	ck_assert_ptr_nonnull(res);
	ck_assert_int_gt(res->error_count, 0);
	ck_assert(strstr(res->errors[0], "does not exist") != NULL);
	free_validation_result(res);
}
END_TEST

/* start_time == 0 → 1 warning "Missing start_time" */
START_TEST(test_meta_missing_start_time)
{
	BackupInfo b;
	fill_valid_backup(&b);
	b.start_time = 0;

	ValidationResult *res = validate_backup_metadata(&b);
	ck_assert_ptr_nonnull(res);
	ck_assert_int_eq(res->error_count, 0);
	ck_assert_int_gt(res->warning_count, 0);
	ck_assert(strstr(res->warnings[0], "start_time") != NULL);
	free_validation_result(res);
}
END_TEST

/* status=OK but end_time==0 → warning "Missing end_time" */
START_TEST(test_meta_missing_end_time)
{
	BackupInfo b;
	fill_valid_backup(&b);
	b.end_time = 0;
	b.status   = BACKUP_STATUS_OK;

	ValidationResult *res = validate_backup_metadata(&b);
	ck_assert_ptr_nonnull(res);
	ck_assert_int_eq(res->error_count, 0);
	ck_assert_int_gt(res->warning_count, 0);
	bool found = false;
	for (int i = 0; i < res->warning_count; i++)
		if (strstr(res->warnings[i], "end_time")) found = true;
	ck_assert(found);
	free_validation_result(res);
}
END_TEST

/* start_time > end_time → 1 error "Invalid timestamps" */
START_TEST(test_meta_invalid_timestamps)
{
	BackupInfo b;
	fill_valid_backup(&b);
	b.start_time = 9000;
	b.end_time   = 1000;

	ValidationResult *res = validate_backup_metadata(&b);
	ck_assert_ptr_nonnull(res);
	ck_assert_int_gt(res->error_count, 0);
	ck_assert(strstr(res->errors[0], "Invalid timestamps") != NULL);
	free_validation_result(res);
}
END_TEST

/* start_lsn >= stop_lsn → 1 error "Invalid LSN range" */
START_TEST(test_meta_invalid_lsn)
{
	BackupInfo b;
	fill_valid_backup(&b);
	b.start_lsn = 0x3000000;
	b.stop_lsn  = 0x1000000;

	ValidationResult *res = validate_backup_metadata(&b);
	ck_assert_ptr_nonnull(res);
	ck_assert_int_gt(res->error_count, 0);
	ck_assert(strstr(res->errors[0], "LSN") != NULL);
	free_validation_result(res);
}
END_TEST

/* ================================================================== *
 * pg_probackup_validate_structure() tests
 * ================================================================== */

/*
 * Create a minimal pg_probackup backup directory tree.
 * stream=true  → creates database/pg_wal/ (no backup_label)
 * stream=false → creates database/backup_label (no pg_wal/)
 * Always creates: database/, database/database_map,
 *                 database/global/pg_control, database/PG_VERSION,
 *                 backup_content.control
 */
static void
make_probackup_structure(const char *bdir, bool stream)
{
	char path[PATH_MAX];

	TEST_SNPRINTF(path, "%s/database", bdir);
	make_dir(path);

	TEST_SNPRINTF(path, "%s/database/database_map", bdir);
	write_file(path, "{}", 2);

	TEST_SNPRINTF(path, "%s/database/global", bdir);
	make_dir(path);
	TEST_SNPRINTF(path, "%s/database/global/pg_control", bdir);
	write_file(path, "", 0);

	TEST_SNPRINTF(path, "%s/database/PG_VERSION", bdir);
	write_file(path, "17\n", 3);

	if (stream)
	{
		TEST_SNPRINTF(path, "%s/database/pg_wal", bdir);
		make_dir(path);
	}
	else
	{
		TEST_SNPRINTF(path, "%s/database/backup_label", bdir);
		write_file(path, "", 0);
	}

	TEST_SNPRINTF(path, "%s/backup_content.control", bdir);
	write_file(path, "{}\n", 3);
}

static BackupInfo
make_struct_backup(bool stream)
{
	BackupInfo bi;
	memset(&bi, 0, sizeof(bi));
	str_copy(bi.backup_id, "STRUCT01", sizeof(bi.backup_id));
	str_copy(bi.backup_path, backup_dir, sizeof(bi.backup_path));
	bi.type       = BACKUP_TYPE_FULL;
	bi.tool       = BACKUP_TOOL_PG_PROBACKUP;
	bi.status     = BACKUP_STATUS_OK;
	bi.wal_stream = stream;
	return bi;
}

/* NULL input → NULL returned */
START_TEST(test_struct_null_input)
{
	ValidationResult *res = pg_probackup_validate_structure(NULL);
	ck_assert_ptr_null(res);
}
END_TEST

/* Non-pg_probackup tool → NULL returned */
START_TEST(test_struct_non_probackup)
{
	BackupInfo bi;
	memset(&bi, 0, sizeof(bi));
	bi.tool = BACKUP_TOOL_PG_BASEBACKUP;
	str_copy(bi.backup_path, "/tmp", sizeof(bi.backup_path));

	ValidationResult *res = pg_probackup_validate_structure(&bi);
	ck_assert_ptr_null(res);
}
END_TEST

/* Full archive backup, all files present → 0 errors, 0 warnings */
START_TEST(test_struct_archive_ok)
{
	setup_test_dirs();
	make_probackup_structure(backup_dir, false);

	BackupInfo       bi  = make_struct_backup(false);
	ValidationResult *res = pg_probackup_validate_structure(&bi);

	ck_assert_ptr_nonnull(res);
	ck_assert_int_eq(res->error_count,   0);
	ck_assert_int_eq(res->warning_count, 0);
	ck_assert_int_eq(res->status, BACKUP_STATUS_OK);
	free_validation_result(res);

	teardown_test_dirs();
}
END_TEST

/* Full stream backup, all files present → 0 errors, 0 warnings */
START_TEST(test_struct_stream_ok)
{
	setup_test_dirs();
	make_probackup_structure(backup_dir, true);

	BackupInfo       bi  = make_struct_backup(true);
	ValidationResult *res = pg_probackup_validate_structure(&bi);

	ck_assert_ptr_nonnull(res);
	ck_assert_int_eq(res->error_count,   0);
	ck_assert_int_eq(res->warning_count, 0);
	ck_assert_int_eq(res->status, BACKUP_STATUS_OK);
	free_validation_result(res);

	teardown_test_dirs();
}
END_TEST

/* database/ directory missing → at least 1 error mentioning "database/" */
START_TEST(test_struct_missing_database_dir)
{
	setup_test_dirs();

	/* Create backup_content.control but NOT database/ */
	char path[PATH_MAX];
	TEST_SNPRINTF(path, "%s/backup_content.control", backup_dir);
	write_file(path, "{}\n", 3);

	BackupInfo       bi  = make_struct_backup(false);
	ValidationResult *res = pg_probackup_validate_structure(&bi);

	ck_assert_ptr_nonnull(res);
	ck_assert_int_ge(res->error_count, 1);
	ck_assert_ptr_nonnull(strstr(res->errors[0], "database/"));
	free_validation_result(res);

	teardown_test_dirs();
}
END_TEST

/* database/database_map missing → error mentioning "database_map" */
START_TEST(test_struct_missing_database_map)
{
	setup_test_dirs();
	make_probackup_structure(backup_dir, false);

	char path[PATH_MAX];
	TEST_SNPRINTF(path, "%s/database/database_map", backup_dir);
	remove(path);

	BackupInfo       bi  = make_struct_backup(false);
	ValidationResult *res = pg_probackup_validate_structure(&bi);

	ck_assert_ptr_nonnull(res);
	ck_assert_int_ge(res->error_count, 1);
	bool found = false;
	for (int i = 0; i < res->error_count; i++)
		if (strstr(res->errors[i], "database_map")) found = true;
	ck_assert_msg(found, "expected error about database_map");
	free_validation_result(res);

	teardown_test_dirs();
}
END_TEST

/* database/global/pg_control missing → error mentioning "pg_control" */
START_TEST(test_struct_missing_pg_control)
{
	setup_test_dirs();
	make_probackup_structure(backup_dir, false);

	char path[PATH_MAX];
	TEST_SNPRINTF(path, "%s/database/global/pg_control", backup_dir);
	remove(path);

	BackupInfo       bi  = make_struct_backup(false);
	ValidationResult *res = pg_probackup_validate_structure(&bi);

	ck_assert_ptr_nonnull(res);
	ck_assert_int_ge(res->error_count, 1);
	bool found = false;
	for (int i = 0; i < res->error_count; i++)
		if (strstr(res->errors[i], "pg_control")) found = true;
	ck_assert_msg(found, "expected error about pg_control");
	free_validation_result(res);

	teardown_test_dirs();
}
END_TEST

/* Archive mode, backup_label missing → error mentioning "backup_label" */
START_TEST(test_struct_archive_missing_backup_label)
{
	setup_test_dirs();
	make_probackup_structure(backup_dir, false);

	char path[PATH_MAX];
	TEST_SNPRINTF(path, "%s/database/backup_label", backup_dir);
	remove(path);

	BackupInfo       bi  = make_struct_backup(false);
	ValidationResult *res = pg_probackup_validate_structure(&bi);

	ck_assert_ptr_nonnull(res);
	ck_assert_int_ge(res->error_count, 1);
	bool found = false;
	for (int i = 0; i < res->error_count; i++)
		if (strstr(res->errors[i], "backup_label")) found = true;
	ck_assert_msg(found, "expected error about backup_label");
	free_validation_result(res);

	teardown_test_dirs();
}
END_TEST

/* Stream mode, database/pg_wal/ missing → warning mentioning "pg_wal" */
START_TEST(test_struct_stream_missing_pg_wal)
{
	setup_test_dirs();
	make_probackup_structure(backup_dir, true);

	char path[PATH_MAX];
	TEST_SNPRINTF(path, "%s/database/pg_wal", backup_dir);
	rmdir(path);

	BackupInfo       bi  = make_struct_backup(true);
	ValidationResult *res = pg_probackup_validate_structure(&bi);

	ck_assert_ptr_nonnull(res);
	ck_assert_int_eq(res->error_count, 0);
	ck_assert_int_ge(res->warning_count, 1);
	bool found = false;
	for (int i = 0; i < res->warning_count; i++)
		if (strstr(res->warnings[i], "pg_wal")) found = true;
	ck_assert_msg(found, "expected warning about pg_wal");
	free_validation_result(res);

	teardown_test_dirs();
}
END_TEST

/* backup_content.control missing → warning mentioning it */
START_TEST(test_struct_missing_content_control)
{
	setup_test_dirs();
	make_probackup_structure(backup_dir, false);

	char path[PATH_MAX];
	TEST_SNPRINTF(path, "%s/backup_content.control", backup_dir);
	remove(path);

	BackupInfo       bi  = make_struct_backup(false);
	ValidationResult *res = pg_probackup_validate_structure(&bi);

	ck_assert_ptr_nonnull(res);
	ck_assert_int_eq(res->error_count, 0);
	ck_assert_int_ge(res->warning_count, 1);
	bool found = false;
	for (int i = 0; i < res->warning_count; i++)
		if (strstr(res->warnings[i], "backup_content.control")) found = true;
	ck_assert_msg(found, "expected warning about backup_content.control");
	free_validation_result(res);

	teardown_test_dirs();
}
END_TEST

/* ================================================================== *
 * pg_basebackup_validate_structure() and
 * pg_basebackup_get_embedded_wal() tests
 * ================================================================== */

static void
make_basebackup_plain_structure(const char *bdir, bool stream)
{
	char path[PATH_MAX];

	TEST_SNPRINTF(path, "%s/base", bdir);
	make_dir(path);

	TEST_SNPRINTF(path, "%s/global", bdir);
	make_dir(path);
	TEST_SNPRINTF(path, "%s/global/pg_control", bdir);
	write_file(path, "", 0);

	TEST_SNPRINTF(path, "%s/backup_label", bdir);
	write_file(path, "START WAL LOCATION: 0/1000028\n", 30);

	TEST_SNPRINTF(path, "%s/PG_VERSION", bdir);
	write_file(path, "17\n", 3);

	if (stream)
	{
		TEST_SNPRINTF(path, "%s/pg_wal", bdir);
		make_dir(path);
	}
}

static void
make_basebackup_tar_structure(const char *bdir, bool stream)
{
	char path[PATH_MAX];

	TEST_SNPRINTF(path, "%s/base.tar", bdir);
	write_file(path, "", 0);

	if (stream)
	{
		TEST_SNPRINTF(path, "%s/pg_wal.tar", bdir);
		write_file(path, "", 0);
	}
}

static BackupInfo
make_bb_backup(bool stream)
{
	BackupInfo bi;
	memset(&bi, 0, sizeof(bi));
	str_copy(bi.backup_id, "BB000001", sizeof(bi.backup_id));
	str_copy(bi.backup_path, backup_dir, sizeof(bi.backup_path));
	bi.type       = BACKUP_TYPE_FULL;
	bi.tool       = BACKUP_TOOL_PG_BASEBACKUP;
	bi.status     = BACKUP_STATUS_OK;
	bi.wal_stream = stream;
	return bi;
}

/* NULL input → NULL */
START_TEST(test_bb_struct_null_input)
{
	ValidationResult *res = pg_basebackup_validate_structure(NULL);
	ck_assert_ptr_null(res);
}
END_TEST

/* Plain: all required files present, archive mode → 0 errors, 0 warnings */
START_TEST(test_bb_struct_plain_ok)
{
	setup_test_dirs();
	make_basebackup_plain_structure(backup_dir, false);

	BackupInfo        bi  = make_bb_backup(false);
	ValidationResult *res = pg_basebackup_validate_structure(&bi);

	ck_assert_ptr_nonnull(res);
	ck_assert_int_eq(res->error_count,   0);
	ck_assert_int_eq(res->warning_count, 0);
	ck_assert_int_eq(res->status, BACKUP_STATUS_OK);
	free_validation_result(res);

	teardown_test_dirs();
}
END_TEST

/* Plain: base/ missing → error mentioning "base/" */
START_TEST(test_bb_struct_plain_missing_base)
{
	setup_test_dirs();
	make_basebackup_plain_structure(backup_dir, false);

	char path[PATH_MAX];
	TEST_SNPRINTF(path, "%s/base", backup_dir);
	rmdir(path);

	BackupInfo        bi  = make_bb_backup(false);
	ValidationResult *res = pg_basebackup_validate_structure(&bi);

	ck_assert_ptr_nonnull(res);
	ck_assert_int_ge(res->error_count, 1);
	bool found = false;
	for (int i = 0; i < res->error_count; i++)
		if (strstr(res->errors[i], "base/")) found = true;
	ck_assert_msg(found, "expected error about missing base/");
	free_validation_result(res);

	teardown_test_dirs();
}
END_TEST

/* Plain: global/pg_control missing → error mentioning "pg_control" */
START_TEST(test_bb_struct_plain_missing_pg_control)
{
	setup_test_dirs();
	make_basebackup_plain_structure(backup_dir, false);

	char path[PATH_MAX];
	TEST_SNPRINTF(path, "%s/global/pg_control", backup_dir);
	remove(path);

	BackupInfo        bi  = make_bb_backup(false);
	ValidationResult *res = pg_basebackup_validate_structure(&bi);

	ck_assert_ptr_nonnull(res);
	ck_assert_int_ge(res->error_count, 1);
	bool found = false;
	for (int i = 0; i < res->error_count; i++)
		if (strstr(res->errors[i], "pg_control")) found = true;
	ck_assert_msg(found, "expected error about missing pg_control");
	free_validation_result(res);

	teardown_test_dirs();
}
END_TEST

/* Plain: backup_label AND backup_manifest both absent → error */
START_TEST(test_bb_struct_plain_missing_label)
{
	setup_test_dirs();
	make_basebackup_plain_structure(backup_dir, false);

	char path[PATH_MAX];
	TEST_SNPRINTF(path, "%s/backup_label", backup_dir);
	remove(path);
	/* backup_manifest was never created */

	BackupInfo        bi  = make_bb_backup(false);
	ValidationResult *res = pg_basebackup_validate_structure(&bi);

	ck_assert_ptr_nonnull(res);
	ck_assert_int_ge(res->error_count, 1);
	bool found = false;
	for (int i = 0; i < res->error_count; i++)
		if (strstr(res->errors[i], "backup_label") ||
			strstr(res->errors[i], "backup_manifest")) found = true;
	ck_assert_msg(found, "expected error about missing backup_label/manifest");
	free_validation_result(res);

	teardown_test_dirs();
}
END_TEST

/* Plain: stream backup, pg_wal/ missing → warning mentioning "pg_wal" */
START_TEST(test_bb_struct_plain_stream_missing_pg_wal)
{
	setup_test_dirs();
	make_basebackup_plain_structure(backup_dir, true);

	char path[PATH_MAX];
	TEST_SNPRINTF(path, "%s/pg_wal", backup_dir);
	rmdir(path);

	BackupInfo        bi  = make_bb_backup(true);
	ValidationResult *res = pg_basebackup_validate_structure(&bi);

	ck_assert_ptr_nonnull(res);
	ck_assert_int_eq(res->error_count, 0);
	ck_assert_int_ge(res->warning_count, 1);
	bool found = false;
	for (int i = 0; i < res->warning_count; i++)
		if (strstr(res->warnings[i], "pg_wal")) found = true;
	ck_assert_msg(found, "expected warning about missing pg_wal/");
	free_validation_result(res);

	teardown_test_dirs();
}
END_TEST

/* Tar: base.tar present, archive mode → 0 errors */
START_TEST(test_bb_struct_tar_ok)
{
	setup_test_dirs();
	make_basebackup_tar_structure(backup_dir, false);

	BackupInfo        bi  = make_bb_backup(false);
	ValidationResult *res = pg_basebackup_validate_structure(&bi);

	ck_assert_ptr_nonnull(res);
	ck_assert_int_eq(res->error_count, 0);
	ck_assert_int_eq(res->status, BACKUP_STATUS_OK);
	free_validation_result(res);

	teardown_test_dirs();
}
END_TEST

/* Tar: stream backup, pg_wal.tar missing → warning mentioning "pg_wal" */
START_TEST(test_bb_struct_tar_stream_missing_pg_wal)
{
	setup_test_dirs();
	make_basebackup_tar_structure(backup_dir, false);   /* no pg_wal.tar */

	BackupInfo        bi  = make_bb_backup(true);        /* stream=true */
	ValidationResult *res = pg_basebackup_validate_structure(&bi);

	ck_assert_ptr_nonnull(res);
	ck_assert_int_eq(res->error_count, 0);
	ck_assert_int_ge(res->warning_count, 1);
	bool found = false;
	for (int i = 0; i < res->warning_count; i++)
		if (strstr(res->warnings[i], "pg_wal")) found = true;
	ck_assert_msg(found, "expected warning about missing pg_wal.tar");
	free_validation_result(res);

	teardown_test_dirs();
}
END_TEST

/* Plain: PG_VERSION missing → warning mentioning "PG_VERSION" */
START_TEST(test_bb_struct_plain_missing_pg_version)
{
	setup_test_dirs();
	make_basebackup_plain_structure(backup_dir, false);

	char path[PATH_MAX];
	TEST_SNPRINTF(path, "%s/PG_VERSION", backup_dir);
	unlink(path);

	BackupInfo        bi  = make_bb_backup(false);
	ValidationResult *res = pg_basebackup_validate_structure(&bi);

	ck_assert_ptr_nonnull(res);
	ck_assert_int_eq(res->error_count, 0);
	ck_assert_int_ge(res->warning_count, 1);
	bool found = false;
	for (int i = 0; i < res->warning_count; i++)
		if (strstr(res->warnings[i], "PG_VERSION")) found = true;
	ck_assert_msg(found, "expected warning about missing PG_VERSION");
	free_validation_result(res);

	teardown_test_dirs();
}
END_TEST

/* NULL input → NULL */
START_TEST(test_bb_wal_null_input)
{
	WALArchiveInfo *info = pg_basebackup_get_embedded_wal(NULL);
	ck_assert_ptr_null(info);
}
END_TEST

/* Archive-mode backup (wal_stream=false) → NULL */
START_TEST(test_bb_wal_archive_mode)
{
	BackupInfo      bi   = make_bb_backup(false);
	WALArchiveInfo *info = pg_basebackup_get_embedded_wal(&bi);
	ck_assert_ptr_null(info);
}
END_TEST

/* Stream backup, plain format, pg_wal/ present → non-NULL */
START_TEST(test_bb_wal_plain_stream_ok)
{
	setup_test_dirs();
	make_basebackup_plain_structure(backup_dir, true);

	BackupInfo      bi   = make_bb_backup(true);
	WALArchiveInfo *info = pg_basebackup_get_embedded_wal(&bi);

	ck_assert_ptr_nonnull(info);
	free_wal_archive_info(info);

	teardown_test_dirs();
}
END_TEST

/* Stream backup, plain format, pg_wal/ absent → NULL */
START_TEST(test_bb_wal_plain_stream_missing)
{
	setup_test_dirs();
	make_basebackup_plain_structure(backup_dir, false);  /* no pg_wal/ */

	BackupInfo      bi   = make_bb_backup(true);          /* stream=true, no dir */
	WALArchiveInfo *info = pg_basebackup_get_embedded_wal(&bi);

	ck_assert_ptr_null(info);

	teardown_test_dirs();
}
END_TEST

/* ================================================================== *
 * check_manifest_checksums() tests
 * ================================================================== */

/*
 * Format a uint32_t CRC32C value as little-endian hex — the same encoding
 * that PostgreSQL writes into backup_manifest ("Checksum": "93ec8efb").
 */
static void
crc32c_to_manifest_hex(uint32_t crc, char out[9])
{
	snprintf(out, 9, "%02x%02x%02x%02x",
			 (unsigned)(crc & 0xFF),
			 (unsigned)((crc >> 8) & 0xFF),
			 (unsigned)((crc >> 16) & 0xFF),
			 (unsigned)((crc >> 24) & 0xFF));
}

/*
 * Write a minimal backup_manifest for one file.
 *
 * corrupt_file_cksum   — write a wrong CRC32C for the file entry
 * corrupt_self_cksum   — write a wrong Manifest-Checksum
 */
static void
write_test_manifest(const char *bdir, const char *rel_path,
					uint32_t file_crc,
					bool corrupt_file_cksum,
					bool corrupt_self_cksum)
{
	char      manifest_path[PATH_MAX];
	char      body[2048];
	int       body_len;
	SHA256Ctx ctx;
	uint8_t   digest[SHA256_DIGEST_LENGTH];
	char      self_hex[SHA256_HEX_LENGTH + 1];
	char      crc_hex[9];
	FILE     *fp;

	crc32c_to_manifest_hex(file_crc, crc_hex);
	if (corrupt_file_cksum)
		crc_hex[0] = (crc_hex[0] == 'f') ? '0' : 'f';

	body_len = snprintf(body, sizeof(body),
		"{ \"PostgreSQL-Backup-Manifest-Version\": 2,\n"
		"\"Files\": [\n"
		"{ \"Path\": \"%s\", \"Size\": 5, "
		"\"Checksum-Algorithm\": \"CRC32C\", \"Checksum\": \"%s\" }\n"
		"],\n"
		"\"WAL-Ranges\": [],\n",
		rel_path, crc_hex);

	sha256_init(&ctx);
	sha256_update(&ctx, body, (size_t)body_len);
	sha256_final(&ctx, digest);
	sha256_to_hex(digest, self_hex);

	if (corrupt_self_cksum)
		self_hex[0] = (self_hex[0] == 'a') ? 'b' : 'a';

	TEST_SNPRINTF(manifest_path,
			 "%s/backup_manifest", bdir);
	fp = fopen(manifest_path, "w");
	if (fp)
	{
		fputs(body, fp);
		fprintf(fp, "\"Manifest-Checksum\": \"%s\"}\n", self_hex);
		fclose(fp);
	}
}

/* NULL input → NULL */
START_TEST(test_manifest_null_input)
{
	ValidationResult *res = check_manifest_checksums(NULL);
	ck_assert_ptr_null(res);
}
END_TEST

/* No backup_manifest file → warning: file checksums not checked */
START_TEST(test_manifest_no_manifest)
{
	setup_test_dirs();

	BackupInfo        bi  = make_bb_backup(false);
	ValidationResult *res = check_manifest_checksums(&bi);

	ck_assert_ptr_nonnull(res);
	ck_assert_int_eq(res->error_count, 0);
	ck_assert_int_eq(res->warning_count, 1);
	ck_assert_str_eq(res->warnings[0], "File checksums not checked: no backup_manifest");
	free_validation_result(res);

	teardown_test_dirs();
}
END_TEST

/* Correct CRC32C and correct self-checksum → 0 errors, 0 warnings */
START_TEST(test_manifest_crc32c_ok)
{
	const char data[] = "hello";
	uint32_t   crc    = 0;
	char       file_path[PATH_MAX];

	setup_test_dirs();

	TEST_SNPRINTF(file_path, "%s/testfile", backup_dir);
	write_file(file_path, data, 5);
	compute_file_crc32c(file_path, &crc);

	write_test_manifest(backup_dir, "testfile", crc, false, false);

	BackupInfo        bi  = make_bb_backup(false);
	ValidationResult *res = check_manifest_checksums(&bi);

	ck_assert_ptr_nonnull(res);
	ck_assert_int_eq(res->error_count,   0);
	ck_assert_int_eq(res->warning_count, 0);
	free_validation_result(res);

	teardown_test_dirs();
}
END_TEST

/* Corrupted file → CRC32C mismatch → 1 error */
START_TEST(test_manifest_crc32c_mismatch)
{
	const char data[]      = "hello";
	const char corrupted[] = "HELLO";
	uint32_t   crc         = 0;
	char       file_path[PATH_MAX];

	setup_test_dirs();

	TEST_SNPRINTF(file_path, "%s/testfile", backup_dir);
	write_file(file_path, data, 5);
	compute_file_crc32c(file_path, &crc);

	/* Write manifest with correct original CRC, then corrupt the file */
	write_test_manifest(backup_dir, "testfile", crc, false, false);
	write_file(file_path, corrupted, 5);

	BackupInfo        bi  = make_bb_backup(false);
	ValidationResult *res = check_manifest_checksums(&bi);

	ck_assert_ptr_nonnull(res);
	ck_assert_int_ge(res->error_count, 1);
	bool found = false;
	for (int i = 0; i < res->error_count; i++)
		if (strstr(res->errors[i], "CRC32C mismatch") ||
			strstr(res->errors[i], "mismatch")) found = true;
	ck_assert_msg(found, "expected CRC32C mismatch error");
	free_validation_result(res);

	teardown_test_dirs();
}
END_TEST

/* Corrupted Manifest-Checksum → 1 error about manifest integrity */
START_TEST(test_manifest_self_checksum_bad)
{
	const char data[] = "hello";
	uint32_t   crc    = 0;
	char       file_path[PATH_MAX];

	setup_test_dirs();

	TEST_SNPRINTF(file_path, "%s/testfile", backup_dir);
	write_file(file_path, data, 5);
	compute_file_crc32c(file_path, &crc);

	write_test_manifest(backup_dir, "testfile", crc, false, true /* corrupt self */);

	BackupInfo        bi  = make_bb_backup(false);
	ValidationResult *res = check_manifest_checksums(&bi);

	ck_assert_ptr_nonnull(res);
	ck_assert_int_ge(res->error_count, 1);
	bool found = false;
	for (int i = 0; i < res->error_count; i++)
		if (strstr(res->errors[i], "self-checksum") ||
			strstr(res->errors[i], "mismatch")) found = true;
	ck_assert_msg(found, "expected manifest self-checksum error");
	free_validation_result(res);

	teardown_test_dirs();
}
END_TEST

/* ------------------------------------------------------------------ *
 * Suite assembly
 * ------------------------------------------------------------------ */

Suite*
backup_validator_suite(void)
{
	Suite *s = suite_create("backup_validator");

	TCase *tc_crc = tcase_create("compute_file_crc32c");
	tcase_add_test(tc_crc, test_crc_known_vector);
	tcase_add_test(tc_crc, test_crc_nonexistent_file);
	suite_add_tcase(s, tc_crc);

	TCase *tc_chk = tcase_create("check_backup_checksums");
	tcase_add_test(tc_chk, test_no_content_control);
	tcase_add_test(tc_chk, test_full_backup_file_ok);
	tcase_add_test(tc_chk, test_full_backup_missing_file);
	tcase_add_test(tc_chk, test_delta_backup_missing_file);
	tcase_add_test(tc_chk, test_delta_unchanged_file_skipped);
	tcase_add_test(tc_chk, test_full_unchanged_size_error);
	tcase_add_test(tc_chk, test_crc_mismatch);
	tcase_add_test(tc_chk, test_size_mismatch);
	tcase_add_test(tc_chk, test_zero_size_file_skipped);
	tcase_add_test(tc_chk, test_pg_control_excluded);
	tcase_add_test(tc_chk, test_dir_entries_skipped);
	tcase_add_test(tc_chk, test_compressed_file_crc);
	tcase_add_test(tc_chk, test_external_dir_file);
	tcase_add_test(tc_chk, test_crc32_versions_skip_crc);
	tcase_add_test(tc_chk, test_malformed_line);
	suite_add_tcase(s, tc_chk);

	TCase *tc_chain = tcase_create("validate_backup_chain");
	tcase_add_test(tc_chain, test_chain_null_input);
	tcase_add_test(tc_chain, test_chain_non_probackup);
	tcase_add_test(tc_chain, test_chain_full_ok);
	tcase_add_test(tc_chain, test_chain_full_unexpected_parent);
	tcase_add_test(tc_chain, test_chain_delta_single_ok);
	tcase_add_test(tc_chain, test_chain_delta_multi_ok);
	tcase_add_test(tc_chain, test_chain_no_parent_id);
	tcase_add_test(tc_chain, test_chain_missing_parent);
	tcase_add_test(tc_chain, test_chain_corrupt_parent);
	tcase_add_test(tc_chain, test_chain_orphan_parent);
	tcase_add_test(tc_chain, test_chain_lsn_regression);
	tcase_add_test(tc_chain, test_chain_cycle);
	suite_add_tcase(s, tc_chain);

	TCase *tc_meta = tcase_create("validate_backup_metadata");
	tcase_add_test(tc_meta, test_meta_null_info);
	tcase_add_test(tc_meta, test_meta_valid_backup);
	tcase_add_test(tc_meta, test_meta_missing_backup_id);
	tcase_add_test(tc_meta, test_meta_missing_backup_path);
	tcase_add_test(tc_meta, test_meta_nonexistent_path);
	tcase_add_test(tc_meta, test_meta_missing_start_time);
	tcase_add_test(tc_meta, test_meta_missing_end_time);
	tcase_add_test(tc_meta, test_meta_invalid_timestamps);
	tcase_add_test(tc_meta, test_meta_invalid_lsn);
	suite_add_tcase(s, tc_meta);

	TCase *tc_struct = tcase_create("pg_probackup_validate_structure");
	tcase_add_test(tc_struct, test_struct_null_input);
	tcase_add_test(tc_struct, test_struct_non_probackup);
	tcase_add_test(tc_struct, test_struct_archive_ok);
	tcase_add_test(tc_struct, test_struct_stream_ok);
	tcase_add_test(tc_struct, test_struct_missing_database_dir);
	tcase_add_test(tc_struct, test_struct_missing_database_map);
	tcase_add_test(tc_struct, test_struct_missing_pg_control);
	tcase_add_test(tc_struct, test_struct_archive_missing_backup_label);
	tcase_add_test(tc_struct, test_struct_stream_missing_pg_wal);
	tcase_add_test(tc_struct, test_struct_missing_content_control);
	suite_add_tcase(s, tc_struct);

	/* ------------------------------------------------------------------ *
	 * pg_basebackup_validate_structure tests
	 * ------------------------------------------------------------------ */
	TCase *tc_bb_struct = tcase_create("pg_basebackup_validate_structure");

	/* NULL input → NULL */
	tcase_add_test(tc_bb_struct, test_bb_struct_null_input);
	/* Plain: all required files present → 0 errors, 0 warnings */
	tcase_add_test(tc_bb_struct, test_bb_struct_plain_ok);
	/* Plain: missing base/ → error */
	tcase_add_test(tc_bb_struct, test_bb_struct_plain_missing_base);
	/* Plain: missing global/pg_control → error */
	tcase_add_test(tc_bb_struct, test_bb_struct_plain_missing_pg_control);
	/* Plain: missing backup_label AND backup_manifest → error */
	tcase_add_test(tc_bb_struct, test_bb_struct_plain_missing_label);
	/* Plain: stream backup missing pg_wal/ → warning */
	tcase_add_test(tc_bb_struct, test_bb_struct_plain_stream_missing_pg_wal);
	/* Tar: base.tar present → 0 errors */
	tcase_add_test(tc_bb_struct, test_bb_struct_tar_ok);
	/* Tar: stream backup missing pg_wal.tar → warning */
	tcase_add_test(tc_bb_struct, test_bb_struct_tar_stream_missing_pg_wal);
	/* Plain: PG_VERSION missing → warning */
	tcase_add_test(tc_bb_struct, test_bb_struct_plain_missing_pg_version);
	suite_add_tcase(s, tc_bb_struct);

	/* ------------------------------------------------------------------ *
	 * pg_basebackup_get_embedded_wal tests
	 * ------------------------------------------------------------------ */
	TCase *tc_bb_wal = tcase_create("pg_basebackup_get_embedded_wal");

	/* NULL input → NULL */
	tcase_add_test(tc_bb_wal, test_bb_wal_null_input);
	/* Archive-mode backup → NULL (no embedded WAL) */
	tcase_add_test(tc_bb_wal, test_bb_wal_archive_mode);
	/* Stream backup, plain format, pg_wal/ present → non-NULL */
	tcase_add_test(tc_bb_wal, test_bb_wal_plain_stream_ok);
	/* Stream backup, plain format, pg_wal/ absent → NULL */
	tcase_add_test(tc_bb_wal, test_bb_wal_plain_stream_missing);
	suite_add_tcase(s, tc_bb_wal);

	TCase *tc_manifest = tcase_create("check_manifest_checksums");
	tcase_add_test(tc_manifest, test_manifest_null_input);
	tcase_add_test(tc_manifest, test_manifest_no_manifest);
	tcase_add_test(tc_manifest, test_manifest_crc32c_ok);
	tcase_add_test(tc_manifest, test_manifest_crc32c_mismatch);
	tcase_add_test(tc_manifest, test_manifest_self_checksum_bad);
	suite_add_tcase(s, tc_manifest);

	return s;
}
