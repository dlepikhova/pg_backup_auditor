/*
 * string_utils.c
 *
 * String manipulation utilities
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
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <ctype.h>

/*
 * Trim whitespace from both ends of string
 */
char *
str_trim(char *str)
{
	char *end;

	/* Trim leading space */
	while (isspace((unsigned char)*str))
		str++;

	if (*str == 0)
		return str;

	/* Trim trailing space */
	end = str + strlen(str) - 1;
	while (end > str && isspace((unsigned char)*end))
		end--;

	/* Write new null terminator */
	end[1] = '\0';

	return str;
}

/*
 * Split string by delimiter
 * Note: modifies the input string
 */
char **
str_split(char *str, char delimiter, int *count)
{
	/* TODO: Implement string splitting
	 *
	 * - Count occurrences of delimiter
	 * - Allocate array
	 * - Replace delimiters with \0
	 * - Store pointers
	 */

	(void) str;  /* unused for now */
	(void) delimiter;  /* unused for now */

	*count = 0;
	return NULL;
}

/*
 * Safe string copy; dest may be src (path_join(buf, ..., buf, name))
 */
void
str_copy(char *dest, const char *src, size_t destsize)
{
	size_t len = strlen(src);

	if (len >= destsize)
		len = destsize - 1;

	memmove(dest, src, len);
	dest[len] = '\0';
}

/*
 * Duration in the largest units that fit: "12s", "1m 5s", "2h 10m", "3d 4h 12m".
 * Negative is shown as "N/A".
 */
void
format_duration(int64_t seconds, char *buf, size_t size)
{
	if (seconds < 0)
		snprintf(buf, size, "N/A");
	else if (seconds < 60)
		snprintf(buf, size, "%llds", (long long)seconds);
	else if (seconds < 3600)
		snprintf(buf, size, "%lldm %llds",
				 (long long)(seconds / 60), (long long)(seconds % 60));
	else if (seconds < 86400)
		snprintf(buf, size, "%lldh %lldm",
				 (long long)(seconds / 3600), (long long)(seconds % 3600 / 60));
	else
		snprintf(buf, size, "%lldd %lldh %lldm",
				 (long long)(seconds / 86400), (long long)(seconds % 86400 / 3600),
				 (long long)(seconds % 3600 / 60));
}

/* Byte count with one decimal in the largest unit that fits: "464.8 MB" */
void
format_bytes(uint64_t bytes, char *buf, size_t size)
{
	if (bytes >= (uint64_t)1024 * 1024 * 1024 * 1024)
		snprintf(buf, size, "%.1f TB", bytes / (1024.0 * 1024.0 * 1024.0 * 1024.0));
	else if (bytes >= (uint64_t)1024 * 1024 * 1024)
		snprintf(buf, size, "%.1f GB", bytes / (1024.0 * 1024.0 * 1024.0));
	else if (bytes >= (uint64_t)1024 * 1024)
		snprintf(buf, size, "%.1f MB", bytes / (1024.0 * 1024.0));
	else if (bytes >= 1024)
		snprintf(buf, size, "%.1f KB", bytes / 1024.0);
	else
		snprintf(buf, size, "%llu B", (unsigned long long)bytes);
}
