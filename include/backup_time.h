/*
 * backup_time.h
 *
 * Timestamps from backup metadata and their display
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

#ifndef BACKUP_TIME_H
#define BACKUP_TIME_H

#include <stdbool.h>
#include <stddef.h>
#include <time.h>

typedef enum {
	BACKUP_TIME_OK,               /* time zone known */
	BACKUP_TIME_ZONE_AMBIGUOUS,   /* abbreviation with several meanings: PostgreSQL Default taken */
	BACKUP_TIME_ZONE_UNKNOWN,     /* zone not recognized: taken as local time of this host */
	BACKUP_TIME_NO_ZONE,          /* no zone given: taken as local time of this host */
	BACKUP_TIME_INVALID           /* not "YYYY-MM-DD HH:MM:SS..." */
} BackupTimeStatus;

/*
 * Parse "YYYY-MM-DD HH:MM:SS[.frac][ ]ZONE", optionally in single quotes.
 * ZONE is a numeric offset (+00, -03, +05:30, +0530), Z, or a time zone
 * abbreviation resolved with PostgreSQL's Default abbreviation set.
 * zone receives the zone text as found (may be empty), for messages.
 */
BackupTimeStatus parse_backup_time(const char *str, time_t *out,
								   char *zone, size_t zone_size);

/* Log a warning for a timestamp that was not read with a known time zone */
void warn_backup_time(BackupTimeStatus status, const char *backup_id,
					  const char *field, const char *source, const char *zone);

/* "YYYY-MM-DD HH:MM:SS" in local time of this host, with " +HH:MM" if with_offset; "N/A" for 0 */
void format_local_time(time_t t, bool with_offset, char *buf, size_t size);

/* "YYYY-MM-DD" in local time of this host */
void format_local_date(time_t t, char *buf, size_t size);

/* Time zone names of this host: "CET/CEST", or "UTC" */
void host_time_zone_name(char *buf, size_t size);

#endif /* BACKUP_TIME_H */
