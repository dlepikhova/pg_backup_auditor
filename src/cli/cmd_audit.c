/*
 * cmd_audit.c
 *
 * Implementation of 'audit' command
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

#define _XOPEN_SOURCE 700

#include "pg_backup_auditor.h"
#include "backup_time.h"
#include "cmd_help.h"
#include "arg_parser.h"
#include "adapter.h"
#include "backup_chain.h"
#include "wal_archive_group.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <getopt.h>
#include <sys/statvfs.h>

/* Command-line options */
typedef struct {
	char *backup_dir;
	char *wal_archive;
	bool detect_size_small;
} AuditOptions;

static void
init_options(AuditOptions *opts)
{
	opts->backup_dir  = NULL;
	opts->wal_archive = NULL;
	opts->detect_size_small = false;
}

static int
parse_arguments(int argc, char **argv, AuditOptions *opts)
{
	int c;
	int option_index = 0;
	bool backup_dir_seen  = false;
	bool wal_archive_seen = false;

	static struct option long_options[] = {
		{"backup-dir",           required_argument, 0, 'B'},
		{"wal-archive",          required_argument, 0, 'w'},
		{"detect-size-small",    no_argument,       0, 's'},
		{"help",                 no_argument,       0, 'h'},
		{0, 0, 0, 0}
	};

	while ((c = getopt_long(argc, argv, "B:w:sh",
							long_options, &option_index)) != -1)
	{
		switch (c)
		{
			case 'B':
				if (!parse_string_option("--backup-dir", optarg, &opts->backup_dir, &backup_dir_seen))
					return EXIT_INVALID_ARGUMENTS;
				break;
			case 'w':
				if (!parse_string_option("--wal-archive", optarg, &opts->wal_archive, &wal_archive_seen))
					return EXIT_INVALID_ARGUMENTS;
				break;
			case 's':
				opts->detect_size_small = true;
				break;
			case 'h':
				print_audit_usage();
				return EXIT_SUCCESS;
			case '?':
				return EXIT_INVALID_ARGUMENTS;
			default:
				return EXIT_INVALID_ARGUMENTS;
		}
	}

	return -1;  /* Continue processing */
}

static int
validate_options(const AuditOptions *opts)
{
	if (!validate_required_option(opts->backup_dir, "--backup-dir"))
		return EXIT_INVALID_ARGUMENTS;

	if (!is_directory(opts->backup_dir))
	{
		fprintf(stderr, "Error: Backup directory does not exist: %s\n", opts->backup_dir);
		return EXIT_GENERAL_ERROR;
	}

	if (opts->wal_archive != NULL && !is_directory(opts->wal_archive))
	{
		fprintf(stderr, "Error: WAL archive directory does not exist: %s\n", opts->wal_archive);
		return EXIT_GENERAL_ERROR;
	}

	return EXIT_SUCCESS;
}


/* ------------------------------------------------------------------ *
 * Formatting helpers
 * ------------------------------------------------------------------ */



/* ------------------------------------------------------------------ *
 * Anomaly detection
 * ------------------------------------------------------------------ */

typedef struct {
	char backup_id[64];
	const char *anomaly_type;  /* "size_large", "size_small", "duration_long", "duration_short" */
	double value;
	double avg;
	double multiplier;  /* value / avg */
} AnomalyRecord;

typedef struct {
	AnomalyRecord *items;
	int count;
	int capacity;
} AnomalyList;

/* Per-backup-type statistics (per tool AND type) */
typedef struct {
	BackupTool tool;
	BackupType type;
	int count;
	uint64_t total_size;
	time_t total_duration;
	double avg_size;
	double avg_duration;
	double stddev_size;
} BackupTypeStats;

/* ------------------------------------------------------------------ *
 * Chain status assessment
 * ------------------------------------------------------------------ */

typedef enum {
	CHAIN_STATUS_OK,
	CHAIN_STATUS_DEGRADED,
	CHAIN_STATUS_BROKEN
} ChainStatus;

/* Calculate statistics for each backup tool+type combination (only OK/WARNING backups) */
BackupTypeStats*
calculate_backup_stats(BackupInfo *backups, int *out_count)
{
	BackupTypeStats *stats = malloc(30 * sizeof(BackupTypeStats));  /* Max 30 combinations */
	if (stats == NULL)
		return NULL;

	int stats_count = 0;
	memset(stats, 0, 30 * sizeof(BackupTypeStats));

	/* First pass: group by (tool, type) and sum */
	for (BackupInfo *b = backups; b != NULL; b = b->next)
	{
		/* Skip failed/incomplete backups */
		if (!backup_status_is_usable(b->status))
			continue;

		/* Skip if no data */
		if (b->data_bytes == 0 || b->start_time == 0 || b->end_time == 0)
			continue;

		/* Skip backups with non-positive duration (end <= start). Otherwise
		 * zero-duration entries pull the average toward 0, and entries where
		 * end < start (broken timestamps) feed a negative value into the
		 * sum, corrupting the baseline for every real backup. */
		if (b->end_time <= b->start_time)
			continue;

		BackupTypeStats *st = NULL;
		for (int i = 0; i < stats_count; i++)
		{
			if (stats[i].tool == b->tool && stats[i].type == b->type)
			{
				st = &stats[i];
				break;
			}
		}

		if (st == NULL)
		{
			if (stats_count >= 30)
				break;  /* Too many combinations */
			st = &stats[stats_count++];
			st->tool = b->tool;
			st->type = b->type;
			st->count = 0;
			st->total_size = 0;
			st->total_duration = 0;
		}

		st->count++;
		st->total_size += b->data_bytes + b->wal_bytes;
		st->total_duration += (b->end_time - b->start_time);
	}

	/* Calculate averages */
	for (int i = 0; i < stats_count; i++)
	{
		if (stats[i].count > 0)
		{
			stats[i].avg_size = (double)stats[i].total_size / stats[i].count;
			stats[i].avg_duration = (double)stats[i].total_duration / stats[i].count;
		}
	}

	*out_count = stats_count;
	return stats;
}

/* Detect anomalies in backup sizes and durations */
AnomalyList*
detect_anomalies(BackupInfo *backups, BackupTypeStats *stats, int stats_count, bool detect_size_small)
{
	AnomalyList *anomalies = malloc(sizeof(AnomalyList));
	if (anomalies == NULL)
		return NULL;

	anomalies->items = malloc(100 * sizeof(AnomalyRecord));  /* Max 100 anomalies */
	anomalies->count = 0;
	anomalies->capacity = 100;

	if (anomalies->items == NULL)
	{
		free(anomalies);
		return NULL;
	}

	const double SIZE_THRESHOLD = 2.0;     /* 2x average = anomaly */
	const double DURATION_THRESHOLD = 2.0; /* 2x average = anomaly */

	for (BackupInfo *b = backups; b != NULL; b = b->next)
	{
		/* Skip failed/incomplete backups */
		if (!backup_status_is_usable(b->status))
			continue;

		/* Skip if no data */
		if (b->data_bytes == 0 || b->start_time == 0 || b->end_time == 0)
			continue;

		/* Skip backups with non-positive duration (end <= start). The
		 * duration math below would otherwise produce a 0 or negative
		 * multiplier and report a meaningless "Nx faster" anomaly. */
		if (b->end_time <= b->start_time)
			continue;

		/* Find stats for this (tool, type) combination */
		BackupTypeStats *st = NULL;
		for (int i = 0; i < stats_count; i++)
		{
			if (stats[i].tool == b->tool && stats[i].type == b->type && stats[i].count > 1)
			{
				st = &stats[i];
				break;
			}
		}

		if (st == NULL)
			continue;  /* Not enough data for this combination */

		uint64_t size = b->data_bytes + b->wal_bytes;
		time_t duration = b->end_time - b->start_time;

		/* Check for size anomalies */
		double size_multiplier = size / st->avg_size;
		if (size_multiplier > SIZE_THRESHOLD)
		{
			AnomalyRecord *rec = &anomalies->items[anomalies->count++];
			str_copy(rec->backup_id, b->backup_id, sizeof(rec->backup_id));
			rec->anomaly_type = "size_large";
			rec->value = size;
			rec->avg = st->avg_size;
			rec->multiplier = size_multiplier;

			if (anomalies->count >= anomalies->capacity)
				break;
		}
		else if (detect_size_small && size_multiplier < (1.0 / SIZE_THRESHOLD) && size_multiplier > 0)
		{
			AnomalyRecord *rec = &anomalies->items[anomalies->count++];
			str_copy(rec->backup_id, b->backup_id, sizeof(rec->backup_id));
			rec->anomaly_type = "size_small";
			rec->value = size;
			rec->avg = st->avg_size;
			rec->multiplier = 1.0 / size_multiplier;

			if (anomalies->count >= anomalies->capacity)
				break;
		}

		/* Check for duration anomalies */
		double duration_multiplier = duration / st->avg_duration;
		if (duration_multiplier > DURATION_THRESHOLD)
		{
			AnomalyRecord *rec = &anomalies->items[anomalies->count++];
			str_copy(rec->backup_id, b->backup_id, sizeof(rec->backup_id));
			rec->anomaly_type = "duration_long";
			rec->value = duration;
			rec->avg = st->avg_duration;
			rec->multiplier = duration_multiplier;

			if (anomalies->count >= anomalies->capacity)
				break;
		}
		else if (duration_multiplier < (1.0 / DURATION_THRESHOLD) && duration_multiplier > 0)
		{
			AnomalyRecord *rec = &anomalies->items[anomalies->count++];
			str_copy(rec->backup_id, b->backup_id, sizeof(rec->backup_id));
			rec->anomaly_type = "duration_short";
			rec->value = duration;
			rec->avg = st->avg_duration;
			rec->multiplier = 1.0 / duration_multiplier;

			if (anomalies->count >= anomalies->capacity)
				break;
		}
	}

	return anomalies;
}

/* Find the latest WAL segment after a given LSN in the archive */
static bool
get_latest_wal_lsn(const WALArchiveInfo *wal_info, XLogRecPtr after_lsn,
				   XLogRecPtr *out_lsn)
{
	if (wal_info == NULL || wal_info->segment_count == 0)
		return false;

	/* Segments are sorted by timeline, log_id, seg_id (highest first after sort) */
	/* We need to find the last segment that is >= after_lsn */
	XLogRecPtr max_lsn = 0;
	bool found = false;
	uint32_t seg_size = wal_archive_segment_size(wal_info);

	for (int i = 0; i < wal_info->segment_count; i++)
	{
		WALSegmentName *seg = &wal_info->segments[i];
		XLogRecPtr seg_lsn = segno_to_lsn(seg_to_segno(seg, seg_size), seg_size);

		if (seg_lsn > after_lsn)
		{
			if (seg_lsn > max_lsn)
			{
				max_lsn = seg_lsn;
				found = true;
			}
		}
	}

	if (found)
	{
		*out_lsn = max_lsn;
		return true;
	}
	return false;
}

/* Check if WAL archive covers from backup stop_lsn to the latest segment */
static bool
is_wal_continuous_after_lsn(const WALArchiveInfo *wal_info, XLogRecPtr from_lsn)
{
	if (wal_info == NULL || wal_info->segment_count == 0)
		return false;

	uint32_t seg_size = wal_archive_segment_size(wal_info);

	/* Check if there's a segment starting at or shortly after from_lsn */
	/* A segment at LSN X covers [X, X + segment size) */
	for (int i = 0; i < wal_info->segment_count; i++)
	{
		WALSegmentName *seg = &wal_info->segments[i];
		XLogRecPtr seg_lsn = segno_to_lsn(seg_to_segno(seg, seg_size), seg_size);

		/* If we find a segment that covers from_lsn or is the next one */
		if (seg_lsn <= from_lsn && seg_lsn + seg_size > from_lsn)
			return true;  /* Continuous from backup stop point */

		if (seg_lsn > from_lsn)
		{
			/* Check if there's a gap - next segment should start at or before
			 * the point where previous segment would end */
			if (i > 0)
			{
				WALSegmentName *prev = &wal_info->segments[i - 1];
				XLogRecPtr prev_lsn = segno_to_lsn(seg_to_segno(prev, seg_size), seg_size);
				if (prev_lsn + seg_size >= seg_lsn)
					return true;  /* No gap */
			}
			return false;  /* Gap detected */
		}
	}

	return false;  /* No segment covers the range */
}

static ChainStatus
assess_chain_status(const BackupChain *chain)
{
	if (chain->root == NULL)
		return CHAIN_STATUS_BROKEN;  /* orphaned group: no FULL backup */

	/* A FULL that cannot be restored breaks the whole chain; one still
	 * being written only degrades it. */
	if (!backup_status_is_usable(chain->root->status) &&
		chain->root->status != BACKUP_STATUS_RUNNING)
		return CHAIN_STATUS_BROKEN;

	for (int i = 0; i < chain->count; i++)
	{
		if (!backup_status_is_usable(chain->members[i]->status))
			return CHAIN_STATUS_DEGRADED;
	}

	return CHAIN_STATUS_OK;
}

static const char *
chain_status_label(ChainStatus s)
{
	switch (s)
	{
		case CHAIN_STATUS_OK:       return "OK";
		case CHAIN_STATUS_DEGRADED: return "DEGRADED";
		case CHAIN_STATUS_BROKEN:   return "BROKEN";
	}
	return "UNKNOWN";
}

static const char *
chain_status_color(ChainStatus s)
{
	switch (s)
	{
		case CHAIN_STATUS_OK:       return COLOR_GREEN;
		case CHAIN_STATUS_DEGRADED: return COLOR_YELLOW;
		case CHAIN_STATUS_BROKEN:   return COLOR_RED;
	}
	return "";
}

/* ------------------------------------------------------------------ *
 * Section: one FULL chain
 * ------------------------------------------------------------------ */

/*
 * Archive-mode backups of a chain whose archive is absent or unreadable
 * cannot be restored: PostgreSQL does not reach their stop LSN at startup.
 * A FULL root breaks the chain, an incremental degrades it.
 */
static ChainStatus
assess_chain_archive(const BackupChain *chain, const WalArchiveGroup *group)
{
	ChainStatus status = CHAIN_STATUS_OK;

	if (group == NULL || !wal_archive_group_missing(group))
		return CHAIN_STATUS_OK;
	for (int i = 0; i < chain->count; i++)
	{
		const BackupInfo *b = chain->members[i];

		if (b->wal_stream || !backup_status_is_usable(b->status))
			continue;
		if (b == chain->root)
			return CHAIN_STATUS_BROKEN;
		status = CHAIN_STATUS_DEGRADED;
	}
	return status;
}

/*
 * Archive-mode backups of a chain whose own WAL (start to stop LSN) is not
 * complete in the archive cannot be restored either: a FULL root breaks the
 * chain, an incremental degrades it.  The first missing segment and the
 * number of missing segments of each such backup go to missing[] (indexed
 * like chain->members) for printing.  The WAL inside stream backups is not
 * read here.
 */
typedef struct
{
	int  count;
	char first[32];
} OwnWalMissing;

static ChainStatus
assess_chain_own_wal(const BackupChain *chain, const WalArchiveGroup *group,
					 OwnWalMissing *missing)
{
	ChainStatus status = CHAIN_STATUS_OK;

	if (group == NULL || group->wal_info == NULL || group->not_scanned)
		return CHAIN_STATUS_OK;
	for (int i = 0; i < chain->count; i++)
	{
		BackupInfo *b = chain->members[i];

		if (b->wal_stream || !backup_status_is_usable(b->status) ||
			b->start_lsn == 0 || b->stop_lsn == 0)
			continue;

		ValidationResult *r = check_wal_availability(b, group->wal_info);
		if (r == NULL)
			continue;
		if (r->error_count > 0)
		{
			const char *name = strrchr(r->errors[0], ' ');

			missing[i].count = r->error_count;
			snprintf(missing[i].first, sizeof(missing[i].first), "%s",
					 name != NULL ? name + 1 : r->errors[0]);
			if (b == chain->root)
				status = CHAIN_STATUS_BROKEN;
			else if (status == CHAIN_STATUS_OK)
				status = CHAIN_STATUS_DEGRADED;
		}
		free_validation_result(r);
	}
	return status;
}

/*
 * Backups listed in tool metadata whose directory is gone (pgBackRest keeps
 * them in backup.info) cannot be restored: a FULL root breaks the chain, an
 * incremental degrades it.  gone[] is indexed like chain->members.
 */
static ChainStatus
assess_chain_presence(const BackupChain *chain, bool *gone)
{
	ChainStatus status = CHAIN_STATUS_OK;

	for (int i = 0; i < chain->count; i++)
	{
		const BackupInfo *b = chain->members[i];

		if (!backup_status_is_usable(b->status) || is_directory(b->backup_path))
			continue;
		gone[i] = true;
		if (b == chain->root)
			status = CHAIN_STATUS_BROKEN;
		else if (status == CHAIN_STATUS_OK)
			status = CHAIN_STATUS_DEGRADED;
	}
	return status;
}

/*
 * pg_basebackup backups without a file recovery needs (backup_label,
 * global/pg_control, base/) cannot be restored: a FULL root breaks the
 * chain, an incremental degrades it.  The first structure error of each
 * such backup goes to bad[] (indexed like chain->members).
 */
typedef struct
{
	char error[128];
} StructureError;

static ChainStatus
assess_chain_structure(const BackupChain *chain, StructureError *bad)
{
	ChainStatus status = CHAIN_STATUS_OK;

	for (int i = 0; i < chain->count; i++)
	{
		BackupInfo *b = chain->members[i];

		if (b->tool != BACKUP_TOOL_PG_BASEBACKUP ||
			!backup_status_is_usable(b->status) || !is_directory(b->backup_path))
			continue;

		ValidationResult *r = pg_basebackup_validate_structure(b);
		if (r == NULL)
			continue;
		if (r->error_count > 0)
		{
			snprintf(bad[i].error, sizeof(bad[i].error), "%s", r->errors[0]);
			if (b == chain->root)
				status = CHAIN_STATUS_BROKEN;
			else if (status == CHAIN_STATUS_OK)
				status = CHAIN_STATUS_DEGRADED;
		}
		free_validation_result(r);
	}
	return status;
}

static ChainStatus
print_chain_audit(const BackupChain *chain, int chain_num, const WalArchiveGroup *group)
{
	const WALArchiveInfo *wal_info = group != NULL ? group->wal_info : NULL;
	ChainStatus status = assess_chain_status(chain);
	ChainStatus archive_status = assess_chain_archive(chain, group);
	OwnWalMissing *own_missing = calloc(chain->count > 0 ? chain->count : 1,
										sizeof(OwnWalMissing));
	ChainStatus own_wal_status = own_missing != NULL
		? assess_chain_own_wal(chain, group, own_missing) : CHAIN_STATUS_OK;

	bool *gone = calloc(chain->count > 0 ? chain->count : 1, sizeof(bool));
	ChainStatus presence_status = gone != NULL
		? assess_chain_presence(chain, gone) : CHAIN_STATUS_OK;

	StructureError *bad = calloc(chain->count > 0 ? chain->count : 1,
								 sizeof(StructureError));
	ChainStatus structure_status = bad != NULL
		? assess_chain_structure(chain, bad) : CHAIN_STATUS_OK;

	if (archive_status > status)
		status = archive_status;
	if (presence_status > status)
		status = presence_status;
	if (structure_status > status)
		status = structure_status;
	if (own_wal_status > status)
		status = own_wal_status;

	/* Chain header */
	{
		char date_str[32] = "N/A";
		if (chain->root->start_time > 0)
			format_local_date(chain->root->start_time, date_str, sizeof(date_str));

		int incr_count = chain->count - 1;
		printf("Chain %d: %s  %s  %s",
			   chain_num,
			   chain->root->backup_id,
			   backup_tool_to_string(chain->root->tool),
			   date_str);
		if (incr_count > 0)
			printf("  (+%d incremental%s)", incr_count, incr_count == 1 ? "" : "s");
		printf("\n");
	}

	/* Status line */
	{
		const char *col = use_color ? chain_status_color(status) : "";
		const char *rst = use_color ? COLOR_RESET : "";
		printf("  Status:                  %s[%s]%s\n",
			   col, chain_status_label(status), rst);
		if (archive_status != CHAIN_STATUS_OK)
		{
			char problem[PATH_MAX + 64];

			wal_archive_group_problem(group, problem, sizeof(problem));
			printf("                           %s, archive-mode backups cannot be restored\n",
				   problem);
		}
		for (int i = 0; gone != NULL && i < chain->count; i++)
		{
			if (gone[i])
				printf("                           %s: backup directory not found, cannot be restored\n",
					   chain->members[i]->backup_id);
		}
		free(gone);
		for (int i = 0; bad != NULL && i < chain->count; i++)
		{
			if (bad[i].error[0] != '\0')
				printf("                           %s: %s, cannot be restored\n",
					   chain->members[i]->backup_id, bad[i].error);
		}
		free(bad);
		for (int i = 0; own_missing != NULL && i < chain->count; i++)
		{
			if (own_missing[i].count == 0)
				continue;
			printf("                           %s: missing WAL segment %s",
				   chain->members[i]->backup_id, own_missing[i].first);
			if (own_missing[i].count > 1)
				printf(" and %d more", own_missing[i].count - 1);
			printf(", cannot be restored\n");
		}
		free(own_missing);
	}

	/* WAL mode: use per-backup wal_mode; "mixed" if not all the same */
	{
		const char *first = chain->count > 0 ? chain->members[0]->wal_mode : "";
		bool all_same = true;
		for (int i = 1; i < chain->count; i++)
		{
			if (strcmp(chain->members[i]->wal_mode, first) != 0)
			{
				all_same = false;
				break;
			}
		}
		printf("  WAL Mode:                %s\n",
			   (first[0] == '\0') ? "-" : (all_same ? first : "mixed"));
	}

	/* Find oldest/latest completed backup in chain for recovery points */
	time_t     oldest_time = 0;
	time_t     latest_time = 0;
	XLogRecPtr oldest_lsn  = 0;
	XLogRecPtr latest_lsn  = 0;
	time_t     last_end    = 0;  /* newest end_time, for RPO gap */

	for (int i = 0; i < chain->count; i++)
	{
		BackupInfo *b = chain->members[i];

		/* Only count completed backups towards recovery points */
		if (!backup_status_is_usable(b->status))
			continue;

		if (oldest_time == 0 || b->start_time < oldest_time)
		{
			oldest_time = b->start_time;
			oldest_lsn  = b->start_lsn;
		}
		if (b->end_time > latest_time)
		{
			latest_time = b->end_time;
			latest_lsn  = b->stop_lsn;
		}
		if (b->end_time > last_end)
			last_end = b->end_time;
	}

	/* Recovery points */
	if (oldest_time > 0)
	{
		char ts[32], lsn_str[32];

		format_local_time(oldest_time, ts, sizeof(ts));
		format_lsn(oldest_lsn, lsn_str, sizeof(lsn_str));
		printf("  Oldest recovery point:   %s  (%s) [from backup]\n", ts, lsn_str);

		format_local_time(latest_time, ts, sizeof(ts));
		format_lsn(latest_lsn, lsn_str, sizeof(lsn_str));
		printf("  Latest recovery point:   %s  (%s) [from backup]\n", ts, lsn_str);

		/* Check if WAL archive extends recovery window */
		if (wal_info != NULL && wal_info->segment_count > 0)
		{
			XLogRecPtr wal_lsn = 0;
			if (get_latest_wal_lsn(wal_info, latest_lsn, &wal_lsn))
			{
				format_lsn(wal_lsn, lsn_str, sizeof(lsn_str));

				/* Check if WAL is continuous from backup stop_lsn */
				if (is_wal_continuous_after_lsn(wal_info, latest_lsn))
				{
					printf("  Latest recovery point:   (with continuous WAL) (%s) [with WAL archive]\n", lsn_str);
				}
				else
				{
					const char *col = use_color ? COLOR_YELLOW : "";
					const char *rst = use_color ? COLOR_RESET : "";
					printf("  Latest recovery point:   (with WAL - %sGAP DETECTED%s) (%s)\n",
						   col, rst, lsn_str);
				}
			}
		}

		/* RPO gap: time elapsed since last completed backup */
		time_t now = time(NULL);
		char   dur[32];
		format_duration((int64_t)difftime(now, last_end), dur, sizeof(dur));
		printf("  RPO gap:                 %s\n", dur);
	}
	else
	{
		printf("  Oldest recovery point:   N/A\n");
		printf("  Latest recovery point:   N/A\n");
		printf("  RPO gap:                 N/A\n");
	}

	return status;
}

/* ------------------------------------------------------------------ *
 * Section: anomalies
 * ------------------------------------------------------------------ */

static void
print_anomalies_section(const AnomalyList *anomalies)
{
	if (anomalies == NULL || anomalies->count == 0)
		return;

	const char *col = use_color ? COLOR_CYAN : "";
	const char *rst = use_color ? COLOR_RESET : "";
	const char *ncol = use_color ? COLOR_CYAN : "";
	printf("%sAnomalies%s\n", col, rst);
	printf("  Detected unusual backup patterns:\n");

	for (int i = 0; i < anomalies->count; i++)
	{
		const AnomalyRecord *rec = &anomalies->items[i];
		char val_str[32], avg_str[32];

		if (strcmp(rec->anomaly_type, "size_large") == 0)
		{
			format_bytes(rec->value, val_str, sizeof(val_str));
			format_bytes(rec->avg, avg_str, sizeof(avg_str));
			printf("  %s[NOTICE]%s %s: size %s (%.1fx larger than avg %s)\n",
				   ncol, rst, rec->backup_id, val_str, rec->multiplier, avg_str);
		}
		else if (strcmp(rec->anomaly_type, "size_small") == 0)
		{
			format_bytes(rec->value, val_str, sizeof(val_str));
			format_bytes(rec->avg, avg_str, sizeof(avg_str));
			printf("  %s[NOTICE]%s %s: size %s (%.1fx smaller than avg %s)\n",
				   ncol, rst, rec->backup_id, val_str, rec->multiplier, avg_str);
		}
		else if (strcmp(rec->anomaly_type, "duration_long") == 0)
		{
			char dur_str[32], avg_dur_str[32];
			format_duration((int64_t)rec->value, dur_str, sizeof(dur_str));
			format_duration((int64_t)rec->avg, avg_dur_str, sizeof(avg_dur_str));
			printf("  %s[NOTICE]%s %s: took %s (%.1fx longer than avg %s)\n",
				   ncol, rst, rec->backup_id, dur_str, rec->multiplier, avg_dur_str);
		}
		else if (strcmp(rec->anomaly_type, "duration_short") == 0)
		{
			char dur_str[32], avg_dur_str[32];
			format_duration((int64_t)rec->value, dur_str, sizeof(dur_str));
			format_duration((int64_t)rec->avg, avg_dur_str, sizeof(avg_dur_str));
			printf("  %s[NOTICE]%s %s: took %s (%.1fx faster than avg %s)\n",
				   ncol, rst, rec->backup_id, dur_str, rec->multiplier, avg_dur_str);
		}
	}
}

/* ------------------------------------------------------------------ *
 * Section: orphaned backups
 * ------------------------------------------------------------------ */

static int
print_orphans_section(const BackupChain *orphan_chain)
{
	if (orphan_chain == NULL || orphan_chain->count == 0)
		return 0;

	const char *col = use_color ? COLOR_CYAN : "";
	const char *rst = use_color ? COLOR_RESET : "";
	printf("%sOrphaned Backups (%d)%s\n", col, orphan_chain->count, rst);
	printf("  ");
	for (int i = 0; i < orphan_chain->count; i++)
	{
		if (i > 0)
			printf(", ");
		printf("%s", orphan_chain->members[i]->backup_id);
	}
	printf("\n");
	printf("  These backups cannot be used for restore without their parent FULL backup\n");

	return orphan_chain->count;
}

/* ------------------------------------------------------------------ *
 * Section: WAL archive
 * ------------------------------------------------------------------ */

static bool
in_group(const BackupInfo *backup, const void *group)
{
	return wal_archive_group_has(group, backup);
}

/* One group's archive: segments, size and WAL between its backups */
static bool
print_wal_group(const WalArchiveGroup *group, BackupInfo *backups)
{
	WALArchiveInfo *wal_info = group->wal_info;
	bool            wal_ok = true;
	char            label[160];

	wal_archive_group_label(group, label, sizeof(label));
	printf("  %s\n", label);

	if (group->not_scanned)
	{
		printf("    Coverage:   %s[NOT CHECKED]%s %s WAL archive format is not scanned\n",
			   use_color ? COLOR_YELLOW : "", use_color ? COLOR_RESET : "",
			   backup_tool_to_string(group->tool));
		return true;
	}

	if (wal_archive_group_missing(group))
	{
		char problem[PATH_MAX + 64];

		wal_archive_group_problem(group, problem, sizeof(problem));
		printf("    Coverage:   %s[NOT FOUND]%s %s\n",
			   use_color ? COLOR_RED : "", use_color ? COLOR_RESET : "", problem);
		return false;
	}

	printf("    Archive:    %s\n", group->archive_path);
	printf("    Segments:   %d\n", wal_info->segment_count);

	uint64_t wal_size = get_directory_size(group->archive_path);
	char     size_str[32];
	format_bytes(wal_size, size_str, sizeof(size_str));
	printf("    Size:       %s\n", size_str);

	/* WAL restore chain coverage */
	WalRestoreChainInfo chain;
	ValidationResult *chain_result =
		check_wal_restore_chain_filtered(backups, wal_info, in_group, group, &chain);
	if (chain_result != NULL)
	{
		/* Gaps break point-in-time recovery across them, not a restore */
		if (chain_result->warning_count > 0)
		{
			printf("    Coverage:   %s[GAPS]%s point-in-time recovery is not possible "
				   "across these gaps:\n",
				   use_color ? COLOR_YELLOW : "", use_color ? COLOR_RESET : "");
			for (int i = 0; i < chain_result->warning_count; i++)
				printf("                %s\n", chain_result->warnings[i]);
			wal_ok = false;
		}
		else if (chain.backup_count < 2)
		{
			printf("    Coverage:   %s[NOT CHECKED]%s needs at least 2 completed backups "
				   "(OK, DONE or WARNING), found %d%s%s\n",
				   use_color ? COLOR_YELLOW : "", use_color ? COLOR_RESET : "",
				   chain.backup_count,
				   chain.first != NULL ? ": " : "",
				   chain.first != NULL ? chain.first->backup_id : "");
		}
		else
		{
			printf("    Coverage:   %s[OK]%s no WAL gaps between %s and %s (%d completed backups)\n",
				   use_color ? COLOR_GREEN : "", use_color ? COLOR_RESET : "",
				   chain.first->backup_id, chain.last->backup_id, chain.backup_count);
		}
		free_validation_result(chain_result);
	}

	return wal_ok;
}

/* Verdict reason: each expected WAL archive that is absent or unreadable */
static void
print_missing_archives(WalArchiveGroups *groups)
{
	for (int gi = 0; groups != NULL && gi < groups->count; gi++)
	{
		char problem[PATH_MAX + 64];

		if (!wal_archive_group_missing(&groups->groups[gi]))
			continue;
		wal_archive_group_problem(&groups->groups[gi], problem, sizeof(problem));
		printf("  %s\n", problem);
	}
}

static bool
print_wal_section(WalArchiveGroups *groups, BackupInfo *backups)
{
	bool wal_ok = true;
	bool shown = false;

	const char *col = use_color ? COLOR_CYAN : "";
	const char *rst = use_color ? COLOR_RESET : "";
	printf("%sWAL%s\n", col, rst);

	for (int gi = 0; groups != NULL && gi < groups->count; gi++)
	{
		const WalArchiveGroup *group = &groups->groups[gi];

		if (group->wal_info == NULL && !group->not_scanned &&
			!wal_archive_group_missing(group))
			continue;
		if (!print_wal_group(group, backups))
			wal_ok = false;
		shown = true;
	}

	if (!shown)
		printf("  No WAL archive provided (use --wal-archive to enable)\n");

	return wal_ok;
}

/* ------------------------------------------------------------------ *
 * Section: storage
 * ------------------------------------------------------------------ */

static void
print_storage_section(const char *backup_dir, BackupInfo *backups)
{
	const char *col = use_color ? COLOR_CYAN : "";
	const char *rst = use_color ? COLOR_RESET : "";
	printf("%sSTORAGE%s\n", col, rst);

	/* Sum backup sizes from metadata */
	uint64_t data_bytes    = 0;
	uint64_t wal_bytes     = 0;
	int      running_count = 0;

	for (BackupInfo *b = backups; b != NULL; b = b->next)
	{
		data_bytes += b->data_bytes;
		wal_bytes  += b->wal_bytes;
		if (b->status == BACKUP_STATUS_RUNNING)
			running_count++;
	}

	/* Data and WAL apart, as list shows them in SIZE and WAL SIZE */
	char size_str[32], data_str[32], wal_str[32];
	format_bytes(data_bytes + wal_bytes, size_str, sizeof(size_str));
	format_bytes(data_bytes, data_str, sizeof(data_str));
	format_bytes(wal_bytes, wal_str, sizeof(wal_str));
	printf("  Total backup size:   %s (data %s, WAL %s)\n", size_str, data_str, wal_str);

	/* Disk usage via statvfs */
	struct statvfs vfs;
	if (statvfs(backup_dir, &vfs) == 0)
	{
		uint64_t disk_total = (uint64_t)vfs.f_blocks * vfs.f_frsize;
		uint64_t disk_free  = (uint64_t)vfs.f_bavail * vfs.f_frsize;
		double   pct_free   = disk_total > 0 ? 100.0 * disk_free / disk_total : 0.0;

		char total_str[32], free_str[32];
		format_bytes(disk_total, total_str, sizeof(total_str));
		format_bytes(disk_free,  free_str,  sizeof(free_str));

		printf("  Disk total:          %s\n", total_str);
		printf("  Disk free:           %s (%.1f%%)\n", free_str, pct_free);
	}
	else
	{
		printf("  Disk usage:          unavailable\n");
	}

	/* RUNNING backups */
	if (running_count > 0)
		printf("  %s[WARNING]%s %d backup%s currently RUNNING\n",
			   use_color ? COLOR_YELLOW : "", use_color ? COLOR_RESET : "",
			   running_count, running_count == 1 ? " is" : "s are");
	else
		printf("  Backups RUNNING:     none\n");
}

/* ------------------------------------------------------------------ *
 * Main entry point
 * ------------------------------------------------------------------ */

int
cmd_audit_main(int argc, char **argv)
{
	AuditOptions    opts;
	BackupInfo     *backups         = NULL;
	int ret;

	init_options(&opts);

	ret = parse_arguments(argc, argv, &opts);
	if (ret == EXIT_SUCCESS)   /* --help was shown */
		return EXIT_SUCCESS;
	if (ret != -1)             /* error occurred */
		return ret;

	ret = validate_options(&opts);
	if (ret != EXIT_SUCCESS)
		return ret;

	/* Scan backup directory */
	log_info("Scanning backup directory: %s", opts.backup_dir);
	backups = scan_backup_directory(opts.backup_dir, -1);
	if (backups == NULL)
	{
		fprintf(stderr, "Error: No backups found in: %s\n", opts.backup_dir);
		return EXIT_GENERAL_ERROR;
	}

	/* WAL archive of each (tool, instance) group, or the explicit one */
	WalArchiveGroups *wal_groups = wal_archive_groups_build(backups, opts.wal_archive, true);

	/* Build chains */
	int          nchains = 0;
	BackupChain *chains  = backup_chain_build(backups, &nchains);
	if (chains == NULL)
	{
		fprintf(stderr, "Error: Failed to build backup chains\n");
		free_backup_list(backups);
		wal_archive_groups_free(wal_groups);
		return EXIT_GENERAL_ERROR;
	}

	/* Header */
	{
		time_t now = time(NULL);
		char   now_str[32];
		format_local_time(now, now_str, sizeof(now_str));

		const char *title_col = use_color ? COLOR_CYAN : "";
		const char *rst = use_color ? COLOR_RESET : "";

		printf("%sBackup Audit%s\n", title_col, rst);
		char resolved_dir[PATH_MAX];
		const char *display_dir = opts.backup_dir;
		if (realpath(opts.backup_dir, resolved_dir) != NULL)
			display_dir = resolved_dir;
		printf("Directory:  %s\n", display_dir);
		printf("Time:       %s\n", now_str);
		{
			char zone_name[64];
			host_time_zone_name(zone_name, sizeof(zone_name));
			printf("Times are local to this host (%s)\n", zone_name);
		}
	}

	printf("\n");

	/* Separate FULL chains from the orphaned bucket (always last if non-empty) */
	int              full_count    = nchains;
	const BackupChain *orphan_bucket = NULL;

	if (nchains > 0 && chains[nchains - 1].root == NULL)
	{
		full_count    = nchains - 1;
		orphan_bucket = &chains[nchains - 1];
	}

	/* Track overall status */
	bool has_broken   = (full_count == 0);
	bool has_degraded = false;
	bool wal_ok       = true;

	/* CHAINS section */
	{
		const char *col = use_color ? COLOR_CYAN : "";
		const char *rst = use_color ? COLOR_RESET : "";
		printf("%sCHAINS%s\n", col, rst);
	}

	for (int ci = 0; ci < full_count; ci++)
	{
		WalArchiveGroup *group = wal_archive_group_for(wal_groups, chains[ci].root);
		ChainStatus cs = print_chain_audit(&chains[ci], ci + 1, group);
		if (cs == CHAIN_STATUS_BROKEN)   has_broken   = true;
		if (cs == CHAIN_STATUS_DEGRADED) has_degraded = true;
	}

	printf("\n────────────────────────────────────────────────────────────────\n");

	/* Orphaned backups */
	if (orphan_bucket != NULL && orphan_bucket->count > 0)
	{
		print_orphans_section(orphan_bucket);
		printf("────────────────────────────────────────────────────────────────\n");
		has_degraded = true;
	}

	/* Anomaly detection */
	int stats_count = 0;
	BackupTypeStats *stats = calculate_backup_stats(backups, &stats_count);
	AnomalyList *anomalies = NULL;
	if (stats != NULL && stats_count > 0)
	{
		anomalies = detect_anomalies(backups, stats, stats_count, opts.detect_size_small);
	}
	if (anomalies != NULL && anomalies->count > 0)
	{
		/* Notices: unusual, but nothing to restore or RPO, so not the verdict */
		print_anomalies_section(anomalies);
		printf("────────────────────────────────────────────────────────────────\n");
	}
	int notice_count = anomalies != NULL ? anomalies->count : 0;

	/* WAL section */
	wal_ok = print_wal_section(wal_groups, backups);
	if (!wal_ok)
		has_degraded = true;

	printf("────────────────────────────────────────────────────────────────\n");

	/* STORAGE section */
	print_storage_section(opts.backup_dir, backups);

	printf("\n────────────────────────────────────────────────────────────────\n");

	/* Verdict */
	if (has_broken)
	{
		const char *col = use_color ? COLOR_RED    : "";
		const char *rst = use_color ? COLOR_RESET  : "";
		printf("%s✗ Verdict: CRITICAL%s\n", col, rst);
		if (full_count == 0)
			printf("  No complete backup chains found.\n");
		else
			printf("  One or more backup chains are BROKEN and cannot be restored.\n");
		print_missing_archives(wal_groups);
	}
	else if (has_degraded)
	{
		const char *col = use_color ? COLOR_YELLOW : "";
		const char *rst = use_color ? COLOR_RESET  : "";
		printf("%s⚠ Verdict: WARNING%s\n", col, rst);
		printf("  Backup chains are restorable but issues were detected.\n");
		print_missing_archives(wal_groups);
	}
	else
	{
		const char *col = use_color ? COLOR_GREEN  : "";
		const char *rst = use_color ? COLOR_RESET  : "";
		printf("%s✓ Verdict: OK%s\n", col, rst);
		printf("  All backup chains are healthy and restorable.\n");
	}
	if (notice_count > 0)
		printf("  %d notice%s in Anomalies\n", notice_count, notice_count == 1 ? "" : "s");

	/* Cleanup */
	if (anomalies != NULL)
	{
		free(anomalies->items);
		free(anomalies);
	}
	if (stats != NULL)
		free(stats);
	backup_chain_free(chains, nchains);
	free_backup_list(backups);
	wal_archive_groups_free(wal_groups);

	return (has_broken || has_degraded) ? EXIT_VALIDATION_FAILED : EXIT_SUCCESS;
}
