/*
 * pgbackrest_validator.c
 *
 * Structure and file checks for pgBackRest backups.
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
#include "ini_parser.h"
#include "sha1.h"
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
#include <strings.h>

static void
add_error(ValidationResult *result, const char *message)
{
	if (result == NULL || message == NULL)
		return;
	result->errors = realloc(result->errors,
							 sizeof(char *) * (result->error_count + 1));
	if (result->errors == NULL)
		return;
	result->errors[result->error_count] = strdup(message);
	result->error_count++;
}

static void
add_warning(ValidationResult *result, const char *message)
{
	if (result == NULL || message == NULL)
		return;
	result->warnings = realloc(result->warnings,
							   sizeof(char *) * (result->warning_count + 1));
	if (result->warnings == NULL)
		return;
	result->warnings[result->warning_count] = strdup(message);
	result->warning_count++;
}

/*
 * Where pgBackRest stores a file of the backup in the repository.
 *
 * A file unchanged since a prior backup has "reference" and lives in that
 * backup's directory.  A bundled file ("bni") is repo-size bytes of
 * bundle/<bni> starting at "bno"; otherwise it is pg_data/<name> with the
 * compression extension, or .pgbi for block incremental ("bi").
 */
typedef struct
{
	char        path[PATH_MAX];
	off_t       offset;
	int64_t     length;      /* -1: whole file */
	bool        bundled;
	char        bundle[32];  /* "bundle/<bni>" */
	const char *reference;   /* label of the backup holding the file */
} RepoLocation;

/*
 * Extract a JSON string value: {"checksum":"<value>",...} into out.
 * Returns the value length (out is not written if it does not fit,
 * i.e. length >= outsz), or -1 if the key is not found.
 */
static int
extract_json_str(const char *json, const char *key, char *out, size_t outsz)
{
	char        search[64];
	const char *p, *q;
	size_t      len;

	snprintf(search, sizeof(search), "\"%s\":\"", key);
	p = strstr(json, search);
	if (p == NULL)
		return -1;

	p += strlen(search);
	q  = strchr(p, '"');
	if (q == NULL)
		return -1;

	len = (size_t)(q - p);
	if (len < outsz)
	{
		memcpy(out, p, len);
		out[len] = '\0';
	}
	return (int)len;
}

/* Extract a JSON integer value: {"size":123,...}; false if absent. */
static bool
extract_json_int(const char *json, const char *key, int64_t *out)
{
	char        search[64];
	const char *p;
	char       *end;
	long long   v;

	snprintf(search, sizeof(search), "\"%s\":", key);
	p = strstr(json, search);
	if (p == NULL)
		return false;
	p += strlen(search);
	v = strtoll(p, &end, 10);
	if (end == p)
		return false;
	*out = (int64_t) v;
	return true;
}

/*
 * Extension of compressed files in the repository, from
 * [backup:option] of backup.manifest.  Manifests without
 * option-compress-type only have option-compress, which meant gz.
 */
static void
manifest_compress_ext(IniFile *ini, char *ext, size_t size)
{
	const char *type = ini_get_value(ini, "backup:option", "option-compress-type");
	const char *compress;

	ext[0] = '\0';
	if (type == NULL)
	{
		compress = ini_get_value(ini, "backup:option", "option-compress");
		if (compress != NULL && strcmp(compress, "true") == 0)
			snprintf(ext, size, ".gz");
		return;
	}
	if (strcmp(type, "none") != 0 && type[0] != '\0')
		snprintf(ext, size, ".%s", type);
}

static void
locate_repo_file(const char *backup_path, const char *ext, const char *name,
				 const char *json, RepoLocation *loc, char *ref_buf, size_t ref_size)
{
	char    base[PATH_MAX];
	int64_t bni, value;

	loc->offset = 0;
	loc->length = -1;
	loc->bundled = false;
	loc->reference = NULL;

	snprintf(base, sizeof(base), "%s", backup_path);
	if (extract_json_str(json, "reference", ref_buf, ref_size) > 0 &&
		strlen(ref_buf) < ref_size)
	{
		char *slash;

		/* sibling directory of this backup in backup/<stanza>/ */
		while (strlen(base) > 1 && base[strlen(base) - 1] == '/')
			base[strlen(base) - 1] = '\0';
		slash = strrchr(base, '/');
		if (slash != NULL)
		{
			*slash = '\0';
			path_join(base, sizeof(base), base[0] ? base : "/", ref_buf);
		}
		else
			snprintf(base, sizeof(base), "%s", ref_buf);
		loc->reference = ref_buf;
	}

	if (extract_json_int(json, "bni", &bni))
	{
		snprintf(loc->bundle, sizeof(loc->bundle), "bundle/%lld", (long long) bni);
		path_join(loc->path, sizeof(loc->path), base, loc->bundle);
		loc->bundled = true;
		if (extract_json_int(json, "bno", &value))
			loc->offset = (off_t) value;
		loc->length = extract_json_int(json, "repo-size", &value) ? value : 0;
		return;
	}

	path_join(loc->path, sizeof(loc->path), base, name);
	snprintf(loc->path + strlen(loc->path), sizeof(loc->path) - strlen(loc->path),
			 "%s", strstr(json, "\"bi\":") != NULL ? ".pgbi" : ext);
}

/*
 * The backup has pg_data/ or, when every file went into bundles, only
 * bundle/.
 */
static bool
has_pg_data(const char *backup_path)
{
	char path[PATH_MAX];

	path_join(path, sizeof(path), backup_path, "pg_data");
	if (is_directory(path))
		return true;
	path_join(path, sizeof(path), backup_path, "bundle");
	return is_directory(path);
}

/* Warn if a file listed in the manifest is absent from the repository. */
static void
check_critical_file(ValidationResult *result, IniFile *ini, const char *backup_path,
					const char *ext, const char *name)
{
	const char  *json = ini_get_value(ini, "target:file", name);
	RepoLocation loc;
	char         ref[PATH_MAX];
	char         msg[PATH_MAX + 64];

	if (json != NULL)
		locate_repo_file(backup_path, ext, name, json, &loc, ref, sizeof(ref));
	else
		path_join(loc.path, sizeof(loc.path), backup_path, name);   /* not listed: plain copy */
	if (!file_exists(loc.path))
	{
		snprintf(msg, sizeof(msg), "Missing %s", name);
		add_warning(result, msg);
	}
}

/* ------------------------------------------------------------------ *
 * pgbackrest_validate_structure
 *
 * Verifies the on-disk layout of a pgBackRest backup directory.
 *
 * backup_path points to the individual backup label directory, e.g.:
 *   <repo>/backup/<stanza>/20240101-120000F/
 *
 * ERROR conditions:
 *   backup.manifest   — always written; without it recovery is impossible
 *   pg_data/ or bundle/ — where the files of the backup are stored
 *
 * WARNING conditions:
 *   pg_control, PG_VERSION absent from the repository (looked up through
 *   the manifest: they may be compressed, bundled or in a prior backup)
 *   backup.manifest.copy — redundant copy; absence does not block restore
 * ------------------------------------------------------------------ */
ValidationResult*
pgbackrest_validate_structure(BackupInfo *backup)
{
	ValidationResult *result;
	char              path[PATH_MAX];
	IniFile          *ini;

	if (backup == NULL || backup->backup_path[0] == '\0')
		return NULL;

	if (backup->tool != BACKUP_TOOL_PGBACKREST)
		return NULL;

	result = calloc(1, sizeof(ValidationResult));
	if (result == NULL)
		return NULL;
	result->status = BACKUP_STATUS_OK;

	/* backup.manifest */
	path_join(path, sizeof(path), backup->backup_path, "backup.manifest");
	ini = file_exists(path) ? ini_parse_file(path) : NULL;
	if (!file_exists(path))
		add_error(result, "Missing backup.manifest");

	if (!has_pg_data(backup->backup_path))
		add_error(result, "Missing pg_data and bundle directories");
	else if (ini != NULL)
	{
		char ext[16];

		manifest_compress_ext(ini, ext, sizeof(ext));
		check_critical_file(result, ini, backup->backup_path, ext,
							"pg_data/global/pg_control");
		check_critical_file(result, ini, backup->backup_path, ext,
							"pg_data/PG_VERSION");
	}
	if (ini != NULL)
		ini_free(ini);

	/*
	 * backup-error=true in backup.info: pgBackRest found page checksum
	 * errors and copied those pages as-is.
	 */
	if (backup->checksum_page_error)
		add_error(result,
				  "pgBackRest reports page checksum errors in this backup "
				  "(backup-error=true in backup.info); damaged pages were "
				  "copied as-is");

	/* backup.manifest.copy (redundant copy, absence is a soft warning) */
	path_join(path, sizeof(path), backup->backup_path, "backup.manifest.copy");
	if (!file_exists(path))
		add_warning(result,
					"Missing backup.manifest.copy "
					"(redundant copy absent — not critical)");

	if (result->error_count > 0)
		result->status = BACKUP_STATUS_ERROR;
	else if (result->warning_count > 0)
		result->status = BACKUP_STATUS_WARNING;

	return result;
}

/* Bundles already reported missing, so a lost bundle is one error. */
typedef struct
{
	char  **paths;
	size_t  count;
} MissingList;

static bool
missing_seen(MissingList *list, const char *path)
{
	char  **grown;
	size_t  i;

	for (i = 0; i < list->count; i++)
		if (strcmp(list->paths[i], path) == 0)
			return true;
	grown = realloc(list->paths, sizeof(char *) * (list->count + 1));
	if (grown == NULL)
		return false;
	list->paths = grown;
	list->paths[list->count] = strdup(path);
	if (list->paths[list->count] != NULL)
		list->count++;
	return false;
}

/* ------------------------------------------------------------------ *
 * pgbackrest_check_manifest_checksums
 *
 * Checks every file of [target:file] in backup.manifest the way it is
 * stored in the repository: compressed, bundled, block incremental or in
 * the prior backup it references.
 *
 *   rck      — SHA1 of the stored bytes, so no decompression is needed
 *   checksum — SHA1 of the original file; used only when rck is absent
 *              (older manifests) and the file is stored as is
 *
 * Zero-size files without rck are not stored in the repository.
 * Returns NULL if backup.manifest does not exist or backup is not pgbackrest.
 * ------------------------------------------------------------------ */
ValidationResult *
pgbackrest_check_manifest_checksums(BackupInfo *backup)
{
	ValidationResult *result;
	char              manifest_path[PATH_MAX];
	IniFile          *ini;
	IniSection       *section;
	IniKeyValue      *kv;
	char              msg[PATH_MAX * 2 + 128];
	char              ext[16];
	MissingList       missing = {NULL, 0};
	size_t            i;

	if (backup == NULL || backup->backup_path[0] == '\0')
		return NULL;

	if (backup->tool != BACKUP_TOOL_PGBACKREST)
		return NULL;

	path_join(manifest_path, sizeof(manifest_path),
			  backup->backup_path, "backup.manifest");
	if (!file_exists(manifest_path))
		return NULL;

	ini = ini_parse_file(manifest_path);
	if (ini == NULL)
		return NULL;

	section = ini_get_section(ini, "target:file");
	if (section == NULL)
	{
		ini_free(ini);
		return NULL;
	}

	result = calloc(1, sizeof(ValidationResult));
	if (result == NULL)
	{
		ini_free(ini);
		return NULL;
	}
	result->status = BACKUP_STATUS_OK;
	manifest_compress_ext(ini, ext, sizeof(ext));

	for (kv = section->first_kv; kv != NULL; kv = kv->next)
	{
		const char  *rel_path  = kv->key;   /* e.g. "pg_data/PG_VERSION" */
		const char  *json      = kv->value;
		char         expected[SHA1_HEX_LENGTH + 1];
		int          expected_len;
		RepoLocation loc;
		char         ref[PATH_MAX];
		char         where[PATH_MAX + 32];
		uint8_t      digest[SHA1_DIGEST_LENGTH];
		char         actual[SHA1_HEX_LENGTH + 1];
		int64_t      size;

		/* Skip pg_wal entries — covered by WAL validation */
		if (strncmp(rel_path, "pg_data/pg_wal/", 15) == 0 ||
			strcmp(rel_path,  "pg_data/pg_wal")  == 0)
			continue;

		locate_repo_file(backup->backup_path, ext, rel_path, json,
						 &loc, ref, sizeof(ref));
		where[0] = '\0';
		if (loc.reference != NULL)
			snprintf(where, sizeof(where), " (in backup %s)", loc.reference);

		expected_len = extract_json_str(json, "rck", expected, sizeof(expected));
		if (expected_len < 0)
		{
			if (extract_json_int(json, "size", &size) && size == 0)
				continue;   /* not stored */
			expected_len = -1;
			if (!loc.bundled && ext[0] == '\0' && strstr(json, "\"bi\":") == NULL)
				expected_len = extract_json_str(json, "checksum",
												expected, sizeof(expected));
		}
		if (expected_len >= 0 && expected_len != SHA1_HEX_LENGTH)
		{
			snprintf(msg, sizeof(msg),
					 "Invalid checksum in backup.manifest: %s", rel_path);
			add_error(result, msg);
			continue;
		}

		if (!file_exists(loc.path))
		{
			if (!loc.bundled)
				snprintf(msg, sizeof(msg), "Missing file: %s%s", rel_path, where);
			else if (!missing_seen(&missing, loc.path))
				snprintf(msg, sizeof(msg), "Missing bundle: %s%s", loc.bundle, where);
			else
				continue;
			add_error(result, msg);
			continue;
		}

		if (expected_len < 0)
			continue;   /* no checksum to compare with: presence only */

		if (!sha1_file_range(loc.path, loc.offset, loc.length, digest))
		{
			snprintf(msg, sizeof(msg), "Cannot read %s%s%s", rel_path, where,
					 loc.bundled ? " from its bundle" : "");
			add_error(result, msg);
			continue;
		}
		sha1_to_hex(digest, actual);

		if (strcasecmp(actual, expected) != 0)
		{
			snprintf(msg, sizeof(msg),
					 "SHA1 mismatch: %s%s (expected %.16s…, got %.16s…)",
					 rel_path, where, expected, actual);
			add_error(result, msg);
		}
	}

	for (i = 0; i < missing.count; i++)
		free(missing.paths[i]);
	free(missing.paths);
	ini_free(ini);

	if (result->error_count > 0)
		result->status = BACKUP_STATUS_ERROR;
	else if (result->warning_count > 0)
		result->status = BACKUP_STATUS_WARNING;

	return result;
}
