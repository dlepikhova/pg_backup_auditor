/*
 * cmd_check.c
 *
 * Implementation of 'check' command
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
#include <getopt.h>

/* Command-line options */
typedef struct {
	char *backup_dir;
	char *backup_id;
	char *wal_archive;
	ValidationLevel level;
	bool skip_wal;
} CheckOptions;

/*
 * Statuses for which validation is pointless: the tool itself will not
 * restore such a backup.  Returns a hint for the user, or NULL if the
 * backup should be validated.  UNKNOWN is validated on purpose so the
 * metadata error is reported instead of being hidden as SKIPPED.
 */
static const char *
skip_hint(BackupStatus status)
{
	switch (status)
	{
		case BACKUP_STATUS_ERROR:
		case BACKUP_STATUS_CORRUPT:
		case BACKUP_STATUS_DELETING:
		case BACKUP_STATUS_DELETED:
			return "validation not performed";
		case BACKUP_STATUS_MERGING:
		case BACKUP_STATUS_MERGED:
			return "merge was interrupted, rerun pg_probackup merge";
		case BACKUP_STATUS_UNKNOWN:
		case BACKUP_STATUS_OK:
		case BACKUP_STATUS_DONE:
		case BACKUP_STATUS_WARNING:
		case BACKUP_STATUS_RUNNING:
		case BACKUP_STATUS_ORPHAN:
			return NULL;
	}
	return NULL;
}

static void
init_options(CheckOptions *opts)
{
	opts->backup_dir = NULL;
	opts->backup_id = NULL;
	opts->wal_archive = NULL;
	opts->level = VALIDATION_LEVEL_STANDARD;  /* default: level 2 */
	opts->skip_wal = false;
}

static int
parse_arguments(int argc, char **argv, CheckOptions *opts)
{
	int c;
	int option_index = 0;
	bool backup_dir_seen = false;
	bool backup_id_seen = false;
	bool wal_archive_seen = false;
	bool level_seen = false;
	bool skip_wal_seen = false;

	static struct option long_options[] = {
		{"backup-dir",      required_argument, 0, 'B'},
		{"backup-id",       required_argument, 0, 'i'},
		{"wal-archive",     required_argument, 0, 'w'},
		{"level",           required_argument, 0, 'l'},
		{"skip-wal",        no_argument,       0, 'S'},
		{"help",            no_argument,       0, 'h'},
		{0, 0, 0, 0}
	};

	while ((c = getopt_long(argc, argv, "B:i:w:l:h",
							long_options, &option_index)) != -1)
	{
		switch (c)
		{
			case 'B':
				if (!parse_string_option("--backup-dir", optarg, &opts->backup_dir, &backup_dir_seen))
					return EXIT_INVALID_ARGUMENTS;
				break;
			case 'i':
				if (!parse_string_option("--backup-id", optarg, &opts->backup_id, &backup_id_seen))
					return EXIT_INVALID_ARGUMENTS;
				break;
			case 'w':
				if (!parse_string_option("--wal-archive", optarg, &opts->wal_archive, &wal_archive_seen))
					return EXIT_INVALID_ARGUMENTS;
				break;
			case 'l':
				if (check_duplicate_option(level_seen, "--level"))
					return EXIT_INVALID_ARGUMENTS;
				if (!validation_level_from_string(optarg, &opts->level))
				{
					fprintf(stderr, "Error: Invalid validation level: %s\n", optarg);
					fprintf(stderr, "Valid levels: basic, standard, checksums, full\n");
					return EXIT_INVALID_ARGUMENTS;
				}
				level_seen = true;
				break;
			case 'S':
				if (check_duplicate_option(skip_wal_seen, "--skip-wal"))
					return EXIT_INVALID_ARGUMENTS;
				opts->skip_wal = true;
				skip_wal_seen = true;
				break;
			case 'h':
				print_check_usage();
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
validate_options(const CheckOptions *opts)
{
	/* backup-dir is required */
	if (!validate_required_option(opts->backup_dir, "--backup-dir"))
		return EXIT_INVALID_ARGUMENTS;

	/* Validate paths exist */
	if (opts->backup_dir != NULL && !is_directory(opts->backup_dir))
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


/* Print [OK]/[ERROR]/[WARNING] results for one backup */
static void
print_validation_result(ValidationResult *result, const char *indent)
{
	for (int i = 0; i < result->error_count; i++)
		printf("%s  %s[ERROR]%s %s\n",
			   indent,
			   use_color ? COLOR_RED   : "", use_color ? COLOR_RESET : "",
			   result->errors[i]);
	for (int i = 0; i < result->warning_count; i++)
		printf("%s  %s[WARNING]%s %s\n",
			   indent,
			   use_color ? COLOR_YELLOW : "", use_color ? COLOR_RESET : "",
			   result->warnings[i]);
	if (result->error_count == 0 && result->warning_count == 0)
		printf("%s  %s[OK]%s Backup validation: passed\n",
			   indent,
			   use_color ? COLOR_GREEN : "", use_color ? COLOR_RESET : "");
}

/*
 * cmd_check_main - Main function for the 'check' command
 *
 * Performs validation and consistency checks of backups and WAL archive.
 *
 * Return codes:
 * - EXIT_SUCCESS (0) if all checks pass successfully
 * - 2 (EXIT_VALIDATION_FAILED) if validation issues are detected
 * - EXIT_FAILURE (1) on critical error
 * - 4 (EXIT_INVALID_ARGUMENTS) on invalid arguments
 */
/* WAL archive for a backup: the one of its (tool, instance) group */
static WALArchiveInfo *
group_wal(WalArchiveGroups *groups, const BackupInfo *backup)
{
	WalArchiveGroup *group = wal_archive_group_for(groups, backup);

	return group != NULL ? group->wal_info : NULL;
}

/*
 * Archive-mode backup whose archive is absent or unreadable: restore lays
 * out the files, but PostgreSQL cannot reach the stop LSN at startup.
 */
static void
check_backup_archive(ValidationResult *result, WalArchiveGroups *groups,
					 const BackupInfo *backup)
{
	WalArchiveGroup *group = wal_archive_group_for(groups, backup);
	char             problem[PATH_MAX + 64];
	char             msg[PATH_MAX + 160];

	if (result == NULL || group == NULL || backup->wal_stream ||
		!wal_archive_group_missing(group))
		return;
	wal_archive_group_problem(group, problem, sizeof(problem));
	snprintf(msg, sizeof(msg),
			 "%s - backup cannot be restored, WAL up to its stop LSN is not available",
			 problem);
	validation_add_error(result, msg);
	result->status = BACKUP_STATUS_ERROR;
}

static bool
in_group(const BackupInfo *backup, const void *group)
{
	return wal_archive_group_has(group, backup);
}

/* Whether group holds a backup with this ID */
static bool
group_has_backup_id(const WalArchiveGroup *group, BackupInfo *backups,
					const char *backup_id)
{
	for (BackupInfo *b = backups; b != NULL; b = b->next)
		if (strcmp(b->backup_id, backup_id) == 0 && wal_archive_group_has(group, b))
			return true;
	return false;
}

/*
 * WAL archive checks of one group: WAL between its backups, archive
 * continuity and, at level full, every segment header.  Returns errors.
 */
static int
check_group_archive(WalArchiveGroup *group, BackupInfo *backups, ValidationLevel level,
					int *warnings)
{
	WALArchiveInfo *wal_info = group->wal_info;
	int             errors = 0;
	char            label[160];

	wal_archive_group_label(group, label, sizeof(label));
	printf("\n");
	printf("WAL Archive: %s\n", label);
	printf("----------------------------------------------------\n");

	if (group->not_scanned)
	{
		printf("  %s[NOT CHECKED]%s %s WAL archive format is not scanned\n",
			   use_color ? COLOR_YELLOW : "", use_color ? COLOR_RESET : "",
			   backup_tool_to_string(group->tool));
		return 0;
	}

	if (wal_archive_group_missing(group))
	{
		char problem[PATH_MAX + 64];

		wal_archive_group_problem(group, problem, sizeof(problem));
		printf("  %s[ERROR]%s %s\n",
			   use_color ? COLOR_RED : "", use_color ? COLOR_RESET : "", problem);
		printf("  %s[NOT CHECKED]%s WAL between backups: no WAL archive\n",
			   use_color ? COLOR_YELLOW : "", use_color ? COLOR_RESET : "");
		return 1;
	}

	printf("  Archive:    %s\n", group->archive_path);

	/* Stream backups keep their own WAL inside the backup */
	bool chain_has_stream = false;
	for (BackupInfo *b = backups; b != NULL; b = b->next)
	{
		if (b->wal_stream && wal_archive_group_has(group, b))
		{
			chain_has_stream = true;
			break;
		}
	}

	WalRestoreChainInfo chain;
	ValidationResult *chain_result =
		check_wal_restore_chain_filtered(backups, wal_info, in_group, group, &chain);
	if (chain_result != NULL)
	{
		/* Gaps break point-in-time recovery across them, not a restore */
		if (chain_result->warning_count > 0)
		{
			printf("  %s[WARNING]%s WAL between backups has gaps, point-in-time "
				   "recovery is not possible across them:\n",
				   use_color ? COLOR_YELLOW : "", use_color ? COLOR_RESET : "");
			for (int i = 0; i < chain_result->warning_count; i++)
				printf("          %s\n", chain_result->warnings[i]);
			*warnings += chain_result->warning_count;
			if (chain_has_stream)
				printf("  %s[NOTE]%s Chain contains stream backups — WAL stored inside "
					   "a stream backup restores only that backup; recovery past it "
					   "replays WAL from the archive, so these segments must be there\n",
					   use_color ? COLOR_YELLOW : "", use_color ? COLOR_RESET : "");
		}
		else if (chain.backup_count < 2)
		{
			printf("  %s[NOT CHECKED]%s WAL between backups: needs at least 2 completed "
				   "backups (OK, DONE or WARNING), found %d%s%s\n",
				   use_color ? COLOR_YELLOW : "", use_color ? COLOR_RESET : "",
				   chain.backup_count,
				   chain.first != NULL ? ": " : "",
				   chain.first != NULL ? chain.first->backup_id : "");
		}
		else
		{
			printf("  %s[OK]%s WAL between backups: no gaps between %s and %s "
				   "(%d completed backups)\n",
				   use_color ? COLOR_GREEN : "", use_color ? COLOR_RESET : "",
				   chain.first->backup_id, chain.last->backup_id, chain.backup_count);
		}
		free_validation_result(chain_result);
	}

	ValidationResult *cont_result = check_wal_continuity(wal_info);
	if (cont_result != NULL)
	{
		if (cont_result->warning_count > 0)
		{
			printf("  %s[WARNING]%s WAL archive has gaps, point-in-time recovery is "
				   "not possible across them:\n",
				   use_color ? COLOR_YELLOW : "", use_color ? COLOR_RESET : "");
			for (int i = 0; i < cont_result->warning_count; i++)
				printf("          %s\n", cont_result->warnings[i]);
			*warnings += cont_result->warning_count;
		}
		else
		{
			printf("  %s[OK]%s WAL archive: no gaps detected (%d segment%s)\n",
				   use_color ? COLOR_GREEN : "", use_color ? COLOR_RESET : "",
				   wal_info->segment_count,
				   wal_info->segment_count == 1 ? "" : "s");
		}
		free_validation_result(cont_result);
	}

	/* Archive-wide header validation — catches segment swaps and other
	 * corruptions in segments that lie between backups and are therefore
	 * not covered by the per-backup check_wal_headers() pass. */
	if (level >= VALIDATION_LEVEL_FULL)
	{
		ValidationResult *arch_result = check_wal_archive_headers(wal_info);
		if (arch_result != NULL)
		{
			if (arch_result->error_count > 0)
			{
				printf("  %s[ERROR]%s WAL archive header validation failed:\n",
					   use_color ? COLOR_RED : "", use_color ? COLOR_RESET : "");
				for (int i = 0; i < arch_result->error_count; i++)
					printf("          %s\n", arch_result->errors[i]);
			}
			for (int i = 0; i < arch_result->warning_count; i++)
				printf("  %s[WARNING]%s %s\n",
					   use_color ? COLOR_YELLOW : "", use_color ? COLOR_RESET : "",
					   arch_result->warnings[i]);
			if (arch_result->error_count == 0 && arch_result->warning_count == 0)
			{
				printf("  %s[OK]%s WAL archive: all segment headers valid\n",
					   use_color ? COLOR_GREEN : "", use_color ? COLOR_RESET : "");
			}
			errors += arch_result->error_count;
			*warnings += arch_result->warning_count;
			free_validation_result(arch_result);
		}
	}
	return errors;
}

int
cmd_check_main(int argc, char **argv)
{
	CheckOptions opts;
	BackupInfo *backups = NULL;
	int ret;
	int total_errors = 0;
	int total_warnings = 0;

	/* Initialize options */
	init_options(&opts);

	/* Parse command-line arguments */
	ret = parse_arguments(argc, argv, &opts);
	if (ret == EXIT_SUCCESS)  /* --help was shown */
		return EXIT_SUCCESS;
	if (ret != -1)  /* Error occurred */
		return ret;

	/* Validate options */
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

	if (opts.backup_id != NULL &&
		backup_chain_find_backup(backups, opts.backup_id) == NULL)
	{
		fprintf(stderr, "Error: Backup not found: %s in %s\n",
				opts.backup_id, opts.backup_dir);
		free_backup_list(backups);
		return EXIT_GENERAL_ERROR;
	}

	/* WAL archive of each (tool, instance) group, or the explicit one */
	bool              wal_checks = !opts.skip_wal && opts.level >= VALIDATION_LEVEL_CHECKSUMS;
	WalArchiveGroups *wal_groups = wal_checks
		? wal_archive_groups_build(backups, opts.wal_archive, true) : NULL;

	/* Validate backups */
	const char *level_names[] = {"basic", "standard", "checksums", "full"};
	printf("====================================================\n");
	printf("Backup Validation\n");
	printf("====================================================\n");
	printf("Directory:        %s\n", opts.backup_dir);
	printf("Validation level: %s\n", level_names[opts.level]);
	{
		char zone_name[64];
		host_time_zone_name(zone_name, sizeof(zone_name));
		printf("Times are local to this host (%s)\n", zone_name);
	}
	printf("====================================================\n");

	int backup_count = 0;
	int backups_validated = 0;
	int backups_skipped = 0;

	if (opts.backup_id != NULL)
	{
		/*
		 * Single-backup mode (--backup-id): validate one backup without
		 * chain grouping.  The user wants to focus on a specific backup.
		 */
		for (BackupInfo *cur = backups; cur != NULL; cur = cur->next)
		{
			if (strcmp(cur->backup_id, opts.backup_id) != 0)
				continue;

			backup_count++;
			printf("\n%sBackup:%s %s (%s",
				   use_color ? COLOR_BOLD : "", use_color ? COLOR_RESET : "",
				   cur->backup_id, backup_tool_to_string(cur->tool));
			if (cur->instance_name[0] != '\0')
				printf(", instance %s", cur->instance_name);
			printf(")\n");

			const char *hint = skip_hint(cur->status);
			if (hint != NULL)
			{
				printf("  %s[SKIPPED]%s Status: %s - %s\n",
					   use_color ? COLOR_CYAN  : "", use_color ? COLOR_RESET : "",
					   backup_status_to_string(cur->status), hint);
				backups_skipped++;
			}
			else
			{
				backups_validated++;
				WALArchiveInfo   *chain_wal = group_wal(wal_groups, cur);
				ValidationResult *result    =
					validate_backup_chain(cur, backups, chain_wal, opts.level);
				check_backup_archive(result, wal_groups, cur);
				if (result != NULL)
				{
					print_validation_result(result, "");
					total_errors   += result->error_count;
					total_warnings += result->warning_count;
					free_validation_result(result);
				}
			}
			/* The same ID may exist in several instances: check each */
		}
	}
	else
	{
		/*
		 * Chain-grouped mode: group backups by FULL root, validate and
		 * display each chain as a unit.
		 */
		int          nchains = 0;
		BackupChain *chains  = backup_chain_build(backups, &nchains);

		if (chains == NULL)
		{
			fprintf(stderr, "Error: Failed to build backup chains\n");
			free_backup_list(backups);
			wal_archive_groups_free(wal_groups);
			return EXIT_GENERAL_ERROR;
		}

		for (int ci = 0; ci < nchains; ci++)
		{
			BackupChain *chain       = &chains[ci];
			bool         is_orphaned = (chain->root == NULL);

			/* Chain header */
			printf("\n");
			if (is_orphaned)
			{
				printf("Orphaned Backups\n");
			}
			else
			{
				char date_str[32] = "N/A";
				if (chain->root->start_time > 0)
					format_local_date(chain->root->start_time, date_str, sizeof(date_str));

				int incr_count = chain->count - 1;
				printf("Chain: %s  %s  %s",
					   chain->root->backup_id,
					   backup_tool_to_string(chain->root->tool),
					   date_str);
				if (incr_count > 0)
					printf("  (+%d incremental%s)",
						   incr_count, incr_count == 1 ? "" : "s");
				printf("\n");
			}
			printf("----------------------------------------------------\n");

			for (int mi = 0; mi < chain->count; mi++)
			{
				BackupInfo *cur    = chain->members[mi];
				bool        is_incr = (cur->type != BACKUP_TYPE_FULL && !is_orphaned);
				const char *indent = is_incr ? "  " : "";

				backup_count++;
				printf("\n");

				printf("%s%sBackup:%s %s (%s)",
					   indent,
					   use_color ? COLOR_BOLD  : "", use_color ? COLOR_RESET : "",
					   cur->backup_id,
					   backup_type_to_string(cur->type));
				if (cur->parent_backup_id[0] != '\0')
					printf("  ->  parent: %s", cur->parent_backup_id);
				printf("\n");

				const char *hint = skip_hint(cur->status);
				if (hint != NULL)
				{
					printf("%s  %s[SKIPPED]%s Status: %s - %s\n",
						   indent,
						   use_color ? COLOR_CYAN  : "", use_color ? COLOR_RESET : "",
						   backup_status_to_string(cur->status), hint);
					backups_skipped++;
					continue;
				}

				backups_validated++;

				WALArchiveInfo   *chain_wal = group_wal(wal_groups, cur);
				ValidationResult *result    =
					validate_backup_chain(cur, backups, chain_wal, opts.level);
				check_backup_archive(result, wal_groups, cur);
				if (result != NULL)
				{
					print_validation_result(result, indent);
					total_errors   += result->error_count;
					total_warnings += result->warning_count;
					free_validation_result(result);
				}
			}
		}

		backup_chain_free(chains, nchains);
	}

	/* WAL archive checks, once per group */
	if (wal_groups != NULL)
	{
		for (int gi = 0; gi < wal_groups->count; gi++)
		{
			WalArchiveGroup *group = &wal_groups->groups[gi];

			/* --backup-id: only the archives of the selected backups */
			if (opts.backup_id != NULL &&
				!group_has_backup_id(group, backups, opts.backup_id))
				continue;

			if (group->wal_info != NULL || group->not_scanned ||
				wal_archive_group_missing(group))
				total_errors += check_group_archive(group, backups, opts.level,
													&total_warnings);
		}
	}

	/* Print summary */
	printf("\n");
	printf("====================================================\n");
	printf("Validation Summary\n");
	printf("====================================================\n");
	printf("  Total backups found:    %d\n", backup_count);
	printf("  Backups validated:      %d\n", backups_validated);
	if (backups_skipped > 0)
		printf("  Backups skipped:        %d (status not eligible for validation)\n", backups_skipped);
	printf("----------------------------------------------------\n");
	printf("  Validation errors:      %d\n", total_errors);
	printf("  Validation warnings:    %d\n", total_warnings);
	printf("====================================================\n");

	/* Cleanup */
	free_backup_list(backups);
	wal_archive_groups_free(wal_groups);

	/* Return appropriate exit code */
	if (total_errors > 0)
	{
		printf("\n%sResult: FAILED%s\n",
			   use_color ? COLOR_RED : "", use_color ? COLOR_RESET : "");
		printf("  %d validation error%s found in checked backups.\n",
			   total_errors, total_errors == 1 ? "" : "s");
		if (backups_skipped > 0)
			printf("  %d backup%s skipped due to their status.\n",
				   backups_skipped, backups_skipped == 1 ? " was" : "s were");
		return EXIT_VALIDATION_FAILED;
	}
	else if (total_warnings > 0)
	{
		printf("\n%sResult: WARNING%s\n",
			   use_color ? COLOR_YELLOW : "", use_color ? COLOR_RESET : "");
		printf("  %d validation warning%s found in checked backups.\n",
			   total_warnings, total_warnings == 1 ? "" : "s");
		if (backups_skipped > 0)
			printf("  %d backup%s skipped due to their status.\n",
				   backups_skipped, backups_skipped == 1 ? " was" : "s were");
		return EXIT_VALIDATION_FAILED;
	}
	else
	{
		if (backups_validated == 0 && backups_skipped > 0)
		{
			printf("\n%sResult: NO VALIDATION PERFORMED%s\n",
				   use_color ? COLOR_CYAN : "", use_color ? COLOR_RESET : "");
			printf("  All %d backup%s skipped (status not eligible for validation).\n",
				   backups_skipped, backups_skipped == 1 ? " was" : "s were");
			printf("  No backups were available for validation.\n");
			return EXIT_VALIDATION_FAILED;
		}
		else
		{
			printf("\n%sResult: OK%s\n",
				   use_color ? COLOR_GREEN : "", use_color ? COLOR_RESET : "");
			printf("  All %d validated backup%s passed checks successfully.\n",
				   backups_validated, backups_validated == 1 ? "" : "s");
			if (backups_skipped > 0)
				printf("  %d backup%s skipped due to their status.\n",
					   backups_skipped, backups_skipped == 1 ? " was" : "s were");
		}
		return EXIT_SUCCESS;
	}
}
