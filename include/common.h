/*
 * common.h
 *
 * Common utility functions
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


#ifndef COMMON_H
#define COMMON_H

#include "types.h"
#include <stdbool.h>
#include <stddef.h>
#include <sys/types.h>

/* xlog.c - LSN and WAL utilities */
bool parse_lsn(const char *str, XLogRecPtr *lsn);
int lsn_compare(XLogRecPtr lsn1, XLogRecPtr lsn2);
void format_lsn(XLogRecPtr lsn, char *buf, size_t bufsize);
void lsn_to_seg(XLogRecPtr lsn, uint32_t timeline, WALSegmentName *seg, uint32_t wal_segment_size);
XLogSegNo lsn_to_segno(XLogRecPtr lsn, uint32_t wal_segment_size);
XLogRecPtr segno_to_lsn(XLogSegNo segno, uint32_t wal_segment_size);
void segno_to_seg(XLogSegNo segno, TimeLineID timeline, uint32_t wal_segment_size,
				  WALSegmentName *seg);
XLogSegNo seg_to_segno(const WALSegmentName *seg, uint32_t wal_segment_size);
uint32_t detect_wal_segment_size(const WALArchiveInfo *wal_info);
uint32_t wal_archive_segment_size(const WALArchiveInfo *wal_info);
bool parse_wal_filename(const char *filename, WALSegmentName *result);
void format_wal_filename(const WALSegmentName *seg, char *buf, size_t bufsize);

/* logging.c - Logging functions */
typedef enum {
	LOG_DEBUG,
	LOG_INFO,
	LOG_WARNING,
	LOG_ERROR
} LogLevel;

void log_init(void);
void log_set_level(LogLevel level);
void log_set_file(const char *filename);
void log_debug(const char *fmt, ...);
void log_info(const char *fmt, ...);
void log_warning(const char *fmt, ...);
void log_error(const char *fmt, ...);
void log_cleanup(void);

/* Color support */
extern bool use_color;

#define COLOR_RED     "\033[0;31m"
#define COLOR_GREEN   "\033[0;32m"
#define COLOR_YELLOW  "\033[0;33m"
#define COLOR_BLUE    "\033[0;34m"
#define COLOR_CYAN    "\033[0;36m"
#define COLOR_BOLD    "\033[1m"
#define COLOR_RESET   "\033[0m"

/* string_utils.c - String utilities */
char *str_trim(char *str);
char **str_split(char *str, char delimiter, int *count);
void str_copy(char *dest, const char *src, size_t destsize);
void format_duration(int64_t seconds, char *buf, size_t size);
void format_bytes(uint64_t bytes, char *buf, size_t size);

/* file_utils.c - File system utilities */
bool file_exists(const char *path);
bool is_directory(const char *path);
bool is_regular_file(const char *path);
off_t get_file_size(const char *path);
uint64_t get_directory_size(const char *path);
void path_join(char *dest, size_t destsize, const char *path1, const char *path2);
char *read_file_contents(const char *path);
bool compute_file_crc32c(const char *path, uint32_t *crc_out);

/* scanner/fs_scanner.c - Directory scanning */
BackupInfo* scan_backup_directory(const char *backup_dir, int max_depth);
WALArchiveInfo* scan_wal_archive(const char *wal_archive_dir);
void free_backup_list(BackupInfo *list);
void free_wal_archive_info(WALArchiveInfo *info);

/* validator/backup_validator.c - Backup validation */
ValidationResult* validate_backup_metadata(BackupInfo *info);
ValidationResult* check_backup_checksums(BackupInfo *backup);
ValidationResult* validate_single_backup(BackupInfo *backup, WALArchiveInfo *wal_info, ValidationLevel level);
ValidationResult* validate_backup_chain(BackupInfo *backup, BackupInfo *all_backups, WALArchiveInfo *wal_info, ValidationLevel level);
ValidationResult* check_retention_policy(BackupInfo *backups, int retention_days, int retention_weekly);
void free_validation_result(ValidationResult *result);
void validation_add_error(ValidationResult *result, const char *message);
bool validation_level_from_string(const char *str, ValidationLevel *out);

/* validator/pg_probackup_validator.c */
ValidationResult* pg_probackup_validate_structure(BackupInfo *backup);
WALArchiveInfo*   pg_probackup_get_embedded_wal(BackupInfo *backup);

/* validator/pg_basebackup_validator.c */
ValidationResult* pg_basebackup_validate_structure(BackupInfo *backup);
WALArchiveInfo*   pg_basebackup_get_embedded_wal(BackupInfo *backup);
ValidationResult* check_manifest_checksums(BackupInfo *backup);

/* validator/pgbackrest_validator.c */
ValidationResult* pgbackrest_validate_structure(BackupInfo *backup);
ValidationResult* pgbackrest_check_manifest_checksums(BackupInfo *backup);

/* validator/wal_validator.c - WAL validation */
ValidationResult* check_wal_continuity(WALArchiveInfo *wal_info);
ValidationResult* check_wal_availability(BackupInfo *backup, WALArchiveInfo *wal_info);
ValidationResult* check_wal_headers(BackupInfo *backup, WALArchiveInfo *wal_info);
ValidationResult* check_wal_timeline(BackupInfo *backup, WALArchiveInfo *wal_info);
ValidationResult* check_wal_archive_headers(WALArchiveInfo *wal_info);
/* Backups taken into check_wal_restore_chain (usable, with start and stop LSN) */
typedef struct {
	int               backup_count;
	const BackupInfo *first;    /* lowest (timeline, stop_lsn) */
	const BackupInfo *last;     /* highest (timeline, stop_lsn) */
} WalRestoreChainInfo;

ValidationResult* check_wal_restore_chain(BackupInfo *backups, WALArchiveInfo *wal_info,
										  WalRestoreChainInfo *info);
ValidationResult* check_wal_restore_chain_filtered(BackupInfo *backups, WALArchiveInfo *wal_info,
												   bool (*include)(const BackupInfo *, const void *),
												   const void *ctx, WalRestoreChainInfo *info);

#endif /* COMMON_H */
