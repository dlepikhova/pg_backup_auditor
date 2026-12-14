/*
 * xlog.c
 *
 * LSN and WAL utilities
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
#include <stdbool.h>

/*
 * Parse LSN from string format "X/X"
 * Returns true on success, false on error
 */
bool
parse_lsn(const char *str, XLogRecPtr *lsn)
{
	char *endptr;
	unsigned long upper, lower;
	char *slash_pos;

	if (str == NULL || lsn == NULL)
		return false;

	/* Find the slash separator */
	slash_pos = strchr(str, '/');
	if (slash_pos == NULL)
		return false;

	/* Parse upper part (before slash) as hex */
	upper = strtoul(str, &endptr, 16);
	if (endptr != slash_pos)
		return false;

	/* Parse lower part (after slash) as hex */
	lower = strtoul(slash_pos + 1, &endptr, 16);
	if (*endptr != '\0')
		return false;

	/* Combine into 64-bit LSN */
	*lsn = ((uint64_t)upper << 32) | lower;

	return true;
}

/*
 * Compare two LSN values
 * Returns: -1 if lsn1 < lsn2, 0 if equal, 1 if lsn1 > lsn2
 */
int
lsn_compare(XLogRecPtr lsn1, XLogRecPtr lsn2)
{
	if (lsn1 < lsn2)
		return -1;
	if (lsn1 > lsn2)
		return 1;
	return 0;
}

/*
 * Format LSN as string
 */
void
format_lsn(XLogRecPtr lsn, char *buf, size_t bufsize)
{
	snprintf(buf, bufsize, "%X/%X",
			 (uint32_t) (lsn >> 32),
			 (uint32_t) lsn);
}

/*
 * WAL segment numbers, as in PostgreSQL's xlog_internal.h: a segment number
 * is LSN / segment size; a file name splits it into log_id and seg_id by
 * the number of segments per 4 GB (XLogSegmentsPerXLogId), e.g. 256 for
 * 16 MB segments, so seg_id never reaches that number.
 */

static uint32_t
segment_size_or_default(uint32_t wal_segment_size)
{
	return wal_segment_size != 0 ? wal_segment_size : DEFAULT_WAL_SEGMENT_SIZE;
}

static uint64_t
segments_per_xlog_id(uint32_t wal_segment_size)
{
	return 0x100000000ULL / segment_size_or_default(wal_segment_size);
}

XLogSegNo
lsn_to_segno(XLogRecPtr lsn, uint32_t wal_segment_size)
{
	return lsn / segment_size_or_default(wal_segment_size);
}

/* LSN of the first byte of the segment */
XLogRecPtr
segno_to_lsn(XLogSegNo segno, uint32_t wal_segment_size)
{
	return segno * segment_size_or_default(wal_segment_size);
}

void
segno_to_seg(XLogSegNo segno, TimeLineID timeline, uint32_t wal_segment_size,
			 WALSegmentName *seg)
{
	uint64_t per_id = segments_per_xlog_id(wal_segment_size);

	seg->timeline = timeline;
	seg->log_id = (uint32_t) (segno / per_id);
	seg->seg_id = (uint32_t) (segno % per_id);
}

XLogSegNo
seg_to_segno(const WALSegmentName *seg, uint32_t wal_segment_size)
{
	return (XLogSegNo) seg->log_id * segments_per_xlog_id(wal_segment_size) + seg->seg_id;
}

/* Name of the segment holding lsn; wal_segment_size 0 means 16 MB */
void
lsn_to_seg(XLogRecPtr lsn, uint32_t timeline, WALSegmentName *seg, uint32_t wal_segment_size)
{
	if (seg == NULL)
		return;
	segno_to_seg(lsn_to_segno(lsn, wal_segment_size), timeline, wal_segment_size, seg);
}

/* xlp_seg_size: offset 32 in XLogLongPageHeaderData */
#define WAL_LONG_HDR_SIZE  40
#define WAL_OFF_SEG_SIZE   32

static bool
valid_segment_size(uint32_t size)
{
	return size != 0 && (size & (size - 1)) == 0 &&
		   size >= (1U << 20) && size <= (1U << 30);
}

/*
 * Segment size from xlp_seg_size of the first readable segment with a valid
 * value (power of two in [1 MB, 1 GB]); 16 MB if there is none.
 */
uint32_t
detect_wal_segment_size(const WALArchiveInfo *wal_info)
{
	char     seg_path[PATH_MAX];
	char     seg_filename[32];
	uint8_t  buf[WAL_LONG_HDR_SIZE];

	if (wal_info == NULL)
		return DEFAULT_WAL_SEGMENT_SIZE;

	for (int i = 0; i < wal_info->segment_count; i++)
	{
		FILE    *fp;
		size_t   n;
		uint32_t size;

		format_wal_filename(&wal_info->segments[i], seg_filename, sizeof(seg_filename));
		path_join(seg_path, sizeof(seg_path), wal_info->archive_path, seg_filename);
		fp = fopen(seg_path, "rb");
		if (fp == NULL)
			continue;
		n = fread(buf, 1, sizeof(buf), fp);
		fclose(fp);
		if (n != sizeof(buf))
			continue;

		size = (uint32_t) buf[WAL_OFF_SEG_SIZE] |
			   ((uint32_t) buf[WAL_OFF_SEG_SIZE + 1] << 8) |
			   ((uint32_t) buf[WAL_OFF_SEG_SIZE + 2] << 16) |
			   ((uint32_t) buf[WAL_OFF_SEG_SIZE + 3] << 24);
		if (valid_segment_size(size))
			return size;
	}
	return DEFAULT_WAL_SEGMENT_SIZE;
}

/* Segment size of the archive: detected at scan, or now if not set */
uint32_t
wal_archive_segment_size(const WALArchiveInfo *wal_info)
{
	if (wal_info != NULL && wal_info->segment_size != 0)
		return wal_info->segment_size;
	return detect_wal_segment_size(wal_info);
}

/*
 * Format WAL segment name from segment info
 * Produces a 24-character hex string: TTTTTTTTLLLLLLLLSSSSSSSS
 */
void
format_wal_filename(const WALSegmentName *seg, char *buf, size_t bufsize)
{
	snprintf(buf, bufsize, "%08X%08X%08X",
			 seg->timeline, seg->log_id, seg->seg_id);
}

/*
 * Check if string is valid hex
 */
static bool
is_hex_string(const char *str, int len)
{
	int i;

	for (i = 0; i < len; i++)
	{
		if (!isxdigit((unsigned char) str[i]))
			return false;
	}

	return true;
}

/*
 * Parse WAL filename
 * Returns true on success, false on error
 */
bool
parse_wal_filename(const char *filename, WALSegmentName *result)
{
	size_t len;
	char timeline_str[9];
	char log_id_str[9];
	char seg_id_str[9];
	unsigned long timeline, log_id, seg_id;
	char *endptr;

	if (filename == NULL || result == NULL)
		return false;

	/* WAL filename format: TTTTTTTTLLLLLLLLSSSSSSSS (24 hex chars)
	 * where:
	 *   TTTTTTTT = timeline ID (8 hex digits)
	 *   LLLLLLLL = log file ID (8 hex digits)
	 *   SSSSSSSS = segment ID (8 hex digits)
	 */
	len = strlen(filename);

	/* Check if filename is exactly 24 characters */
	if (len != 24)
		return false;

	/* Check if all characters are hex digits */
	if (!is_hex_string(filename, 24))
		return false;

	/* Extract timeline (first 8 chars) */
	memcpy(timeline_str, filename, 8);
	timeline_str[8] = '\0';
	timeline = strtoul(timeline_str, &endptr, 16);
	if (*endptr != '\0')
		return false;

	/* Extract log ID (next 8 chars) */
	memcpy(log_id_str, filename + 8, 8);
	log_id_str[8] = '\0';
	log_id = strtoul(log_id_str, &endptr, 16);
	if (*endptr != '\0')
		return false;

	/* Extract segment ID (last 8 chars) */
	memcpy(seg_id_str, filename + 16, 8);
	seg_id_str[8] = '\0';
	seg_id = strtoul(seg_id_str, &endptr, 16);
	if (*endptr != '\0')
		return false;

	/* Store results */
	result->timeline = (uint32_t)timeline;
	result->log_id = (uint32_t)log_id;
	result->seg_id = (uint32_t)seg_id;

	return true;
}
