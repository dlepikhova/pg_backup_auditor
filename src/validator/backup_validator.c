/*
 * backup_validator.c
 *
 * Backup validation logic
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

#include "pg_backup_auditor.h"
#include "adapter.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <inttypes.h>
#include <stdint.h>
#include <sys/stat.h>

/* Maximum steps when walking a backup chain (cycle / depth guard) */
#define MAX_CHAIN_DEPTH 10000

/*
 * Parse ValidationLevel from string (case-insensitive).
 * Returns true if recognized and writes the enum value to *out.
 */
bool
validation_level_from_string(const char *str, ValidationLevel *out)
{
	if (str == NULL || out == NULL)
		return false;
	if (strcasecmp(str, "basic")     == 0) { *out = VALIDATION_LEVEL_BASIC;     return true; }
	if (strcasecmp(str, "standard")  == 0) { *out = VALIDATION_LEVEL_STANDARD;  return true; }
	if (strcasecmp(str, "checksums") == 0) { *out = VALIDATION_LEVEL_CHECKSUMS; return true; }
	if (strcasecmp(str, "full")      == 0) { *out = VALIDATION_LEVEL_FULL;      return true; }
	return false;
}

/* ------------------------------------------------------------------ *
 * Internal helpers
 * ------------------------------------------------------------------ */

static void
add_error(ValidationResult *result, const char *message)
{
	if (result == NULL || message == NULL)
		return;

	char **tmp = realloc(result->errors,
						 sizeof(char *) * (result->error_count + 1));
	if (tmp == NULL)
		return;
	result->errors = tmp;

	result->errors[result->error_count] = strdup(message);
	result->error_count++;
}

void
validation_add_error(ValidationResult *result, const char *message)
{
	add_error(result, message);
}

static void
add_warning(ValidationResult *result, const char *message)
{
	if (result == NULL || message == NULL)
		return;

	char **tmp = realloc(result->warnings,
						 sizeof(char *) * (result->warning_count + 1));
	if (tmp == NULL)
		return;
	result->warnings = tmp;

	result->warnings[result->warning_count] = strdup(message);
	result->warning_count++;
}

/*
 * merge_result — copy all errors/warnings from src into dst.
 * If prefix is non-NULL, each message is prepended with "<prefix>: ".
 */
static void
merge_result(ValidationResult *dst, const ValidationResult *src,
			 const char *prefix)
{
	char msg[PATH_MAX + 256];
	int  i;

	if (dst == NULL || src == NULL)
		return;

	for (i = 0; i < src->error_count; i++)
	{
		if (prefix != NULL)
			snprintf(msg, sizeof(msg), "%s: %s", prefix, src->errors[i]);
		else
			snprintf(msg, sizeof(msg), "%s", src->errors[i]);
		add_error(dst, msg);
	}
	for (i = 0; i < src->warning_count; i++)
	{
		if (prefix != NULL)
			snprintf(msg, sizeof(msg), "%s: %s", prefix, src->warnings[i]);
		else
			snprintf(msg, sizeof(msg), "%s", src->warnings[i]);
		add_warning(dst, msg);
	}
}

/* ------------------------------------------------------------------ *
 * validate_backup_metadata
 *
 * Checks metadata fields of a single backup (timestamps, LSN range,
 * timeline, version, path existence).  Returns a ValidationResult;
 * the caller is responsible for printing and freeing it.
 * ------------------------------------------------------------------ */
ValidationResult*
validate_backup_metadata(BackupInfo *info)
{
	ValidationResult *result;
	char              msg[PATH_MAX + 100];

	if (info == NULL)
		return NULL;

	result = calloc(1, sizeof(ValidationResult));
	if (result == NULL)
		return NULL;
	result->status = BACKUP_STATUS_OK;

	/* Required fields */
	if (info->backup_id[0] == '\0')
		add_error(result, "Missing backup_id");

	if (info->backup_path[0] == '\0')
		add_error(result, "Missing backup_path");

	if (info->backup_path[0] != '\0' && !is_directory(info->backup_path))
	{
		snprintf(msg, sizeof(msg),
				 "Backup path does not exist: %s", info->backup_path);
		add_error(result, msg);
	}

	/* Status and type must be recognized; UNKNOWN means the tool's
	 * metadata could not be interpreted */
	if (info->status == BACKUP_STATUS_UNKNOWN)
		add_error(result, "Unknown backup status in tool metadata");

	if (info->type == BACKUP_TYPE_UNKNOWN)
		add_error(result, "Unknown backup type in tool metadata");

	/* Timestamps */
	if (info->start_time == 0)
		add_warning(result, "Missing start_time");

	if (info->end_time == 0 && backup_status_is_usable(info->status))
		add_warning(result, "Missing end_time for completed backup");

	if (info->start_time > 0 && info->end_time > 0 &&
		info->start_time > info->end_time)
	{
		snprintf(msg, sizeof(msg),
				 "Invalid timestamps: start_time (%ld) > end_time (%ld)",
				 (long)info->start_time, (long)info->end_time);
		add_error(result, msg);
	}

	/* LSN range */
	if (info->start_lsn > 0 && info->stop_lsn > 0 &&
		info->start_lsn >= info->stop_lsn)
	{
		snprintf(msg, sizeof(msg),
				 "Invalid LSN range: start_lsn (%" PRIu64 ") >= stop_lsn (%" PRIu64 ")",
				 info->start_lsn, info->stop_lsn);
		add_error(result, msg);
	}

	/* Timeline and version */
	if (info->timeline == 0)
		add_warning(result, "Missing timeline ID");

	if (info->pg_version == 0)
		add_warning(result, "Missing PostgreSQL version");

	if (result->error_count > 0)
		result->status = BACKUP_STATUS_ERROR;
	else if (result->warning_count > 0)
		result->status = BACKUP_STATUS_WARNING;

	return result;
}

/* ------------------------------------------------------------------ *
 * validate_single_backup
 *
 * Runs all applicable validation checks for a single backup according
 * to the requested level.  This is the per-backup unit of validation;
 * validate_backup_chain() calls it for every link in the chain.
 *
 * BASIC:    file structure (validate_backup_structure)
 * STANDARD: + metadata (validate_backup_metadata)
 * CHECKSUMS:+ file-level CRC32C (check_backup_checksums)
 *            + WAL availability (check_wal_availability)
 *            + WAL header validation (check_wal_headers)
 *            WAL source for pg_probackup:
 *              - ARCHIVE mode: uses the wal_info passed by the caller
 *              - STREAM mode:  scans database/pg_wal/ inside the backup
 * FULL:     + WAL timeline history (check_wal_timeline)
 *
 * Returns a ValidationResult that the caller must free.
 * ------------------------------------------------------------------ */
ValidationResult*
validate_single_backup(BackupInfo *backup, WALArchiveInfo *wal_info,
					   ValidationLevel level)
{
	ValidationResult *result;
	WALArchiveInfo   *effective_wal = NULL;
	WALArchiveInfo   *stream_wal   = NULL;

	if (backup == NULL)
		return NULL;

	result = calloc(1, sizeof(ValidationResult));
	if (result == NULL)
		return NULL;
	result->status = BACKUP_STATUS_OK;

	/* Level 1: structure */
	if (level >= VALIDATION_LEVEL_BASIC)
	{
		BackupAdapter    *adapter = get_adapter_for_tool(backup->tool);
		ValidationResult *sr     = NULL;

		if (adapter != NULL && adapter->validate_structure != NULL)
			sr = adapter->validate_structure(backup);

		if (sr != NULL)
		{
			merge_result(result, sr, NULL);
			free_validation_result(sr);
		}
	}

	/* Level 2: metadata */
	if (level >= VALIDATION_LEVEL_STANDARD)
	{
		ValidationResult *mr = validate_backup_metadata(backup);
		if (mr != NULL)
		{
			merge_result(result, mr, NULL);
			free_validation_result(mr);
		}
	}

	/* Level 3+: checksums + WAL */
	if (level >= VALIDATION_LEVEL_CHECKSUMS)
	{
		/* File-level checksums (pg_probackup: backup_content.control) */
		ValidationResult *cr = check_backup_checksums(backup);
		if (cr != NULL)
		{
			merge_result(result, cr, NULL);
			free_validation_result(cr);
		}

		/* File-level checksums (pg_basebackup: backup_manifest SHA256/CRC32C) */
		if (backup->tool == BACKUP_TOOL_PG_BASEBACKUP)
		{
			ValidationResult *mr = check_manifest_checksums(backup);
			if (mr != NULL)
			{
				merge_result(result, mr, NULL);
				free_validation_result(mr);
			}
		}

		/* File-level checksums (pgbackrest: backup.manifest [target:file] SHA1) */
		if (backup->tool == BACKUP_TOOL_PGBACKREST)
		{
			ValidationResult *mr = pgbackrest_check_manifest_checksums(backup);
			if (mr != NULL)
			{
				merge_result(result, mr, NULL);
				free_validation_result(mr);
			}
		}

		/* Determine WAL source */
		if (backup->start_lsn > 0 && backup->stop_lsn > 0)
		{
			if (!backup->wal_stream)
			{
				/* Archive mode: use external wal_info */
				effective_wal = wal_info;
			}
			else
			{
				/* Stream mode: ask the adapter for embedded WAL.
				 * Always prefer embedded WAL — the backup is self-sufficient
				 * and the external archive may be missing segments that the
				 * stream backup carries internally. */
				BackupAdapter *adapter = get_adapter_for_tool(backup->tool);
				if (adapter != NULL && adapter->get_embedded_wal != NULL)
					stream_wal = adapter->get_embedded_wal(backup);

				effective_wal = (stream_wal != NULL) ? stream_wal : wal_info;
			}

			if (effective_wal != NULL)
			{
				ValidationResult *wr, *hr;

				wr = check_wal_availability(backup, effective_wal);
				if (wr != NULL)
				{
					merge_result(result, wr, NULL);
					free_validation_result(wr);
				}

				hr = check_wal_headers(backup, effective_wal);
				if (hr != NULL)
				{
					merge_result(result, hr, NULL);
					free_validation_result(hr);
				}
			}
			else if (backup->wal_tar_file[0] != '\0')
			{
				char msg[256];
				snprintf(msg, sizeof(msg),
						 "WAL not checked: it is inside %s, tar archives are not "
						 "unpacked (give --wal-archive to check against an archive)",
						 backup->wal_tar_file);
				add_warning(result, msg);
			}
			else if (backup->wal_stream)
			{
				add_warning(result,
							backup->tool == BACKUP_TOOL_PG_BASEBACKUP
							? "WAL not verified: stream backup with no accessible WAL "
							  "(pg_wal/ missing or empty, and no --wal-archive provided)"
							: "WAL not verified: stream backup with no "
							  "accessible WAL (database/pg_wal/ missing or "
							  "empty, and no --wal-archive provided)");
			}
			else if (backup->tool == BACKUP_TOOL_PG_BASEBACKUP)
			{
				/* -X none: the WAL is only in an external archive */
				add_warning(result,
							"WAL not checked: no WAL archive found "
							"(give --wal-archive to check against an archive)");
			}
		}
	}

	/* Level 4: timeline history */
	if (level >= VALIDATION_LEVEL_FULL && effective_wal != NULL)
	{
		ValidationResult *tr = check_wal_timeline(backup, effective_wal);
		if (tr != NULL)
		{
			merge_result(result, tr, NULL);
			free_validation_result(tr);
		}
	}

	if (stream_wal != NULL)
		free_wal_archive_info(stream_wal);

	if (result->error_count > 0)
		result->status = BACKUP_STATUS_ERROR;
	else if (result->warning_count > 0)
		result->status = BACKUP_STATUS_WARNING;

	return result;
}

/* ------------------------------------------------------------------ *
 * validate_backup_chain
 *
 * Top-level validation entry point.  Validates the entire chain that
 * is required to restore the given backup:
 *
 *   - For any backup: runs validate_single_backup() on the backup itself.
 *   - For pg_probackup FULL: additionally checks that parent_backup_id
 *     is empty (FULL is the chain root — it has no parent).
 *   - For pg_probackup DELTA/PAGE/PTRACK: walks up to the root FULL
 *     backup and runs validate_single_backup() on every ancestor.
 *     Ancestor errors/warnings are prefixed with "Parent <ID>: " so
 *     the caller can clearly identify which link in the chain failed.
 *
 * LSN sanity (DELTA/PAGE/PTRACK): each child's start_lsn must not be
 * earlier than its parent's start_lsn.  Violations are reported as
 * warnings rather than errors, since LSN fields can be absent (0).
 *
 * Cycle / depth guard: aborts after MAX_CHAIN_DEPTH steps and reports
 * an error.  MAX_CHAIN_DEPTH is 10 000, which is large enough for any
 * realistic backup catalog.
 *
 * Non-pg_probackup backups are validated as a chain of one (just the
 * backup itself, no connectivity checks).
 * ------------------------------------------------------------------ */
ValidationResult*
validate_backup_chain(BackupInfo *backup, BackupInfo *all_backups,
					  WALArchiveInfo *wal_info, ValidationLevel level)
{
	ValidationResult *result;
	char              msg[256];

	if (backup == NULL)
		return NULL;

	/* Step 1: validate the target backup itself */
	result = validate_single_backup(backup, wal_info, level);
	if (result == NULL)
		return NULL;

	/* Step 2: chain checks (pg_probackup and pgbackrest) */
	if (backup->tool != BACKUP_TOOL_PG_PROBACKUP &&
		backup->tool != BACKUP_TOOL_PGBACKREST)
		goto done;

	if (backup->type == BACKUP_TYPE_FULL)
	{
		/* FULL must have no parent */
		if (backup->parent_backup_id[0] != '\0')
		{
			snprintf(msg, sizeof(msg),
					 "FULL backup has unexpected parent_backup_id: %s",
					 backup->parent_backup_id);
			add_error(result, msg);
		}
		goto done;
	}

	if (backup->type != BACKUP_TYPE_DELTA       &&
		backup->type != BACKUP_TYPE_INCREMENTAL  &&
		backup->type != BACKUP_TYPE_PAGE         &&
		backup->type != BACKUP_TYPE_PTRACK)
		goto done;

	/* Step 3: walk up the chain for incremental backups */
	if (backup->parent_backup_id[0] == '\0')
	{
		add_error(result, "Incremental backup has no parent_backup_id");
		goto done;
	}

	{
		BackupInfo *current = backup;
		int         depth   = 0;

		while (current->type != BACKUP_TYPE_FULL)
		{
			const char *pid    = current->parent_backup_id;
			BackupInfo *parent = NULL;

			if (pid[0] == '\0')
			{
				snprintf(msg, sizeof(msg),
						 "Broken chain at %s: missing parent_backup_id",
						 current->backup_id);
				add_error(result, msg);
				break;
			}

			/* Find parent in catalog */
			for (BackupInfo *b = all_backups; b != NULL; b = b->next)
			{
				if (strcmp(b->backup_id, pid) == 0)
				{
					parent = b;
					break;
				}
			}

			if (parent == NULL)
			{
				snprintf(msg, sizeof(msg),
						 "Parent backup %s not found in catalog", pid);
				add_error(result, msg);
				break;
			}

			/*
			 * An unusable parent breaks the chain, not this backup: it is
			 * intact and restorable with a good copy of the parent.
			 */
			if (!backup_status_is_usable(parent->status) &&
				parent->status != BACKUP_STATUS_RUNNING)
			{
				snprintf(msg, sizeof(msg),
						 "Chain broken: parent backup %s has status %s, this "
						 "backup cannot be restored from this catalog",
						 parent->backup_id,
						 backup_status_to_string(parent->status));
				add_warning(result, msg);
				break;
			}

			/* Validate the parent backup */
			{
				ValidationResult *pr = validate_single_backup(parent, wal_info,
															  level);
				if (pr != NULL)
				{
					if (pr->error_count > 0)
					{
						snprintf(msg, sizeof(msg),
								 "Ancestor %s has validation errors — "
								 "chain recovery may fail",
								 parent->backup_id);
						add_warning(result, msg);
						free_validation_result(pr);
						break;  /* no point walking further */
					}
					else if (pr->warning_count > 0)
					{
						snprintf(msg, sizeof(msg),
								 "Ancestor %s has validation warnings",
								 parent->backup_id);
						add_warning(result, msg);
					}
					free_validation_result(pr);
				}
			}

			/* LSN sanity: child must not start before its parent */
			if (parent->start_lsn > 0 && current->start_lsn > 0 &&
				current->start_lsn < parent->start_lsn)
			{
				snprintf(msg, sizeof(msg),
						 "LSN regression: backup %s start_lsn is before "
						 "parent %s start_lsn",
						 current->backup_id, parent->backup_id);
				add_warning(result, msg);
			}

			current = parent;
			depth++;

			if (depth >= MAX_CHAIN_DEPTH)
			{
				add_error(result,
						  "Circular reference or excessively deep "
						  "backup chain");
				break;
			}
		}
	}

done:
	if (result->error_count > 0)
		result->status = BACKUP_STATUS_ERROR;
	else if (result->warning_count > 0)
		result->status = BACKUP_STATUS_WARNING;
	else
		result->status = BACKUP_STATUS_OK;

	return result;
}

/* ------------------------------------------------------------------ *
 * check_retention_policy — stub
 * ------------------------------------------------------------------ */
ValidationResult*
check_retention_policy(BackupInfo *backups, int retention_days,
					   int retention_weekly)
{
	(void) backups;
	(void) retention_days;
	(void) retention_weekly;
	return NULL;
}

/* ------------------------------------------------------------------ *
 * free_validation_result
 * ------------------------------------------------------------------ */
void
free_validation_result(ValidationResult *result)
{
	int i;

	if (result == NULL)
		return;

	if (result->errors != NULL)
	{
		for (i = 0; i < result->error_count; i++)
			free(result->errors[i]);
		free(result->errors);
	}

	if (result->warnings != NULL)
	{
		for (i = 0; i < result->warning_count; i++)
			free(result->warnings[i]);
		free(result->warnings);
	}

	free(result);
}

/* ------------------------------------------------------------------ *
 * json_get_string — used by check_backup_checksums
 *
 * Extracts a value from a JSON line: {"key":"value", ...} or
 * {"key":123, ...}.
 * ------------------------------------------------------------------ */
static bool
json_get_string(const char *json, const char *key, char *out, size_t outsize)
{
	char        search[128];
	const char *p, *end;
	size_t      len;

	/* Quoted value */
	snprintf(search, sizeof(search), "\"%s\":\"", key);
	p = strstr(json, search);
	if (p != NULL)
	{
		p  += strlen(search);
		end = strchr(p, '"');
		if (end == NULL) return false;
		len = (size_t)(end - p);
		if (len >= outsize) len = outsize - 1;
		memcpy(out, p, len);
		out[len] = '\0';
		return true;
	}

	/* Bare numeric value */
	snprintf(search, sizeof(search), "\"%s\":", key);
	p = strstr(json, search);
	if (p != NULL)
	{
		p  += strlen(search);
		end = p;
		while (*end && *end != ',' && *end != '}')
			end++;
		len = (size_t)(end - p);
		if (len >= outsize) len = outsize - 1;
		memcpy(out, p, len);
		out[len] = '\0';
		return true;
	}

	return false;
}


/*
 * pg_probackup 2.0.22-2.0.24 store traditional CRC-32 in backup_content.control,
 * all other versions store CRC-32C.  Unknown version: assume CRC-32C.
 */
static bool
probackup_crc_is_crc32c(const char *version)
{
	int major, minor, patch;

	if (version == NULL || sscanf(version, "%d.%d.%d", &major, &minor, &patch) != 3)
		return true;
	return !(major == 2 && minor == 0 && patch >= 22 && patch <= 24);
}

/* ------------------------------------------------------------------ *
 * check_backup_checksums
 *
 * Parses backup_content.control (one JSON object per line) and checks the
 * regular files the way pg_probackup validate does:
 *   - size -1 means unchanged since the parent: skipped in an incremental,
 *     an error in a FULL backup;
 *   - size 0: nothing stored;
 *   - otherwise the file must exist with the stored size, and the CRC of
 *     its bytes as stored (compressed or not) must match "crc".
 * global/pg_control is checked for size only: its "crc" is the one from
 * the control file itself, not of the file.
 *
 * Returns NULL if backup_content.control is absent (tool unsupported).
 * ------------------------------------------------------------------ */
ValidationResult*
check_backup_checksums(BackupInfo *backup)
{
	char             content_path[PATH_MAX];
	char             base_dir[PATH_MAX];
	char             file_path[PATH_MAX];
	FILE           *fp;
	char             line[8192];
	ValidationResult *result;
	char             msg[PATH_MAX + 128];
	int              line_no = 0;
	int              checked = 0;
	bool             check_crc;

	if (backup == NULL || backup->backup_path[0] == '\0')
		return NULL;

	path_join(content_path, sizeof(content_path),
			  backup->backup_path, "backup_content.control");

	if (!file_exists(content_path))
		return NULL;

	fp = fopen(content_path, "r");
	if (fp == NULL)
		return NULL;

	result = calloc(1, sizeof(ValidationResult));
	if (result == NULL)
	{
		fclose(fp);
		return NULL;
	}
	result->status = BACKUP_STATUS_OK;

	check_crc = probackup_crc_is_crc32c(backup->tool_version);
	if (!check_crc)
	{
		snprintf(msg, sizeof(msg),
				 "CRC not verified: pg_probackup %s stores CRC-32, "
				 "only presence and size of files are checked",
				 backup->tool_version);
		add_warning(result, msg);
	}

	while (fgets(line, sizeof(line), fp) != NULL)
	{
		char      rel_path[PATH_MAX] = {0};
		char      size_str[32]       = {0};
		char      mode_str[32]       = {0};
		char      crc_str[32]        = {0};
		char      ext_str[32]        = {0};
		long long stored_size;
		int       ext_num = 0;

		line_no++;
		if (line[0] == '\n' || line[0] == '\0')
			continue;

		if (!json_get_string(line, "path", rel_path, sizeof(rel_path)) ||
			!json_get_string(line, "size", size_str, sizeof(size_str)) ||
			!json_get_string(line, "mode", mode_str, sizeof(mode_str)))
		{
			snprintf(msg, sizeof(msg),
					 "backup_content.control line %d: missing path, size "
					 "or mode", line_no);
			add_error(result, msg);
			continue;
		}

		if (!S_ISREG((mode_t) strtoul(mode_str, NULL, 10)))
			continue;

		stored_size = strtoll(size_str, NULL, 10);

		/* Unchanged since the parent backup, no data stored */
		if (stored_size == -1)
		{
			if (backup->type == BACKUP_TYPE_FULL)
			{
				snprintf(msg, sizeof(msg),
						 "Invalid size -1 for %s in backup_content.control "
						 "of a FULL backup", rel_path);
				add_error(result, msg);
			}
			continue;
		}
		if (stored_size == 0)
			continue;
		if (stored_size < 0)
		{
			snprintf(msg, sizeof(msg),
					 "Invalid size %lld for %s in backup_content.control",
					 stored_size, rel_path);
			add_error(result, msg);
			continue;
		}

		if (json_get_string(line, "external_dir_num", ext_str, sizeof(ext_str)))
			ext_num = atoi(ext_str);

		if (ext_num > 0)
		{
			char ext_dir[64];

			snprintf(ext_dir, sizeof(ext_dir),
					 "external_directories/externaldir%d", ext_num);
			path_join(base_dir, sizeof(base_dir), backup->backup_path, ext_dir);
		}
		else
			path_join(base_dir, sizeof(base_dir), backup->backup_path, "database");
		path_join(file_path, sizeof(file_path), base_dir, rel_path);

		if (!file_exists(file_path))
		{
			snprintf(msg, sizeof(msg), "Missing file: %s", rel_path);
			add_error(result, msg);
			continue;
		}

		{
			off_t actual_size = get_file_size(file_path);

			if (actual_size != (off_t) stored_size)
			{
				snprintf(msg, sizeof(msg),
						 "Size mismatch for %s: stored=%lld, actual=%lld",
						 rel_path, stored_size, (long long) actual_size);
				add_error(result, msg);
				continue;
			}
		}

		checked++;

		if (!check_crc || (ext_num == 0 && strcmp(rel_path, "global/pg_control") == 0))
			continue;

		if (!json_get_string(line, "crc", crc_str, sizeof(crc_str)))
		{
			snprintf(msg, sizeof(msg),
					 "No crc for %s in backup_content.control", rel_path);
			add_error(result, msg);
			continue;
		}

		{
			uint32_t stored_crc = (uint32_t) strtoul(crc_str, NULL, 10);
			uint32_t actual_crc = 0;

			if (!compute_file_crc32c(file_path, &actual_crc))
			{
				snprintf(msg, sizeof(msg),
						 "Cannot read file for CRC check: %s", rel_path);
				add_error(result, msg);
				continue;
			}

			if (actual_crc != stored_crc)
			{
				snprintf(msg, sizeof(msg),
						 "CRC32C mismatch for %s: "
						 "stored=0x%08X, actual=0x%08X",
						 rel_path, stored_crc, actual_crc);
				add_error(result, msg);
			}
		}
	}

	fclose(fp);

	log_debug("Checksum check: %d files verified, %d errors",
			  checked, result->error_count);

	return result;
}
