/*
 * wal_validator.c
 *
 * WAL archive validation logic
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
#include "crc32c.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <inttypes.h>

/* -----------------------------------------------------------------------
 * Internal helpers
 * ----------------------------------------------------------------------- */

static bool history_page_tli(const char *archive_path, uint32_t file_tli,
							 XLogRecPtr lsn, uint32_t *tli_out);

/*
 * Add error message to a ValidationResult
 */
static void
add_error(ValidationResult *result, const char *msg)
{
	if (result == NULL || msg == NULL)
		return;

	char **tmp = realloc(result->errors,
						 sizeof(char *) * (result->error_count + 1));
	if (tmp == NULL)
		return;
	result->errors = tmp;

	result->errors[result->error_count] = strdup(msg);
	result->error_count++;
	result->status = BACKUP_STATUS_ERROR;
}

/* Add warning message to a ValidationResult */
static void
add_warning(ValidationResult *result, const char *msg)
{
	if (result == NULL || msg == NULL)
		return;

	char **tmp = realloc(result->warnings,
						 sizeof(char *) * (result->warning_count + 1));
	if (tmp == NULL)
		return;
	result->warnings = tmp;

	result->warnings[result->warning_count] = strdup(msg);
	result->warning_count++;
	if (result->status == BACKUP_STATUS_OK)
		result->status = BACKUP_STATUS_WARNING;
}

/*
 * Little-endian read helpers (used for WAL page header parsing)
 */
static uint16_t
read_u16le(const uint8_t *buf, int off)
{
	return (uint16_t)(buf[off] | ((uint16_t)buf[off + 1] << 8));
}

static uint32_t
read_u32le(const uint8_t *buf, int off)
{
	return (uint32_t)(buf[off]
					  | ((uint32_t)buf[off + 1] << 8)
					  | ((uint32_t)buf[off + 2] << 16)
					  | ((uint32_t)buf[off + 3] << 24));
}

static uint64_t
read_u64le(const uint8_t *buf, int off)
{
	return (uint64_t)buf[off]
		| ((uint64_t)buf[off + 1] << 8)
		| ((uint64_t)buf[off + 2] << 16)
		| ((uint64_t)buf[off + 3] << 24)
		| ((uint64_t)buf[off + 4] << 32)
		| ((uint64_t)buf[off + 5] << 40)
		| ((uint64_t)buf[off + 6] << 48)
		| ((uint64_t)buf[off + 7] << 56);
}

/*
 * XLogLongPageHeaderData field offsets (verified against real PG17 segment).
 *
 * XLogPageHeaderData (std, 20 bytes of fields, padded to 24 by the compiler
 * to satisfy the alignment of the embedded XLogRecPtr):
 *   offset  0: xlp_magic       (uint16)
 *   offset  2: xlp_info        (uint16)   XLP_LONG_HEADER = 0x0002
 *   offset  4: xlp_tli         (uint32)
 *   offset  8: xlp_pageaddr    (uint64)
 *   offset 16: xlp_rem_len     (uint32)
 *   offset 20: [4 bytes padding]
 * XLogLongPageHeaderData continuation:
 *   offset 24: xlp_sysid       (uint64)
 *   offset 32: xlp_seg_size    (uint32)
 *   offset 36: xlp_xlog_blcksz (uint32)
 * Total: 40 bytes
 */
#define WAL_LONG_HDR_SIZE   40
#define WAL_OFF_MAGIC        0
#define WAL_OFF_INFO         2
#define WAL_OFF_TLI          4
#define WAL_OFF_PAGEADDR     8
#define WAL_OFF_REM_LEN     16   /* xlp_rem_len */
#define WAL_OFF_SEG_SIZE    32
#define WAL_OFF_BLCKSZ      36   /* xlp_xlog_blcksz */

/* First page of every WAL segment must have this flag in xlp_info */
#define XLP_LONG_HEADER  0x0002

/* First XLogRecord starts right after the long page header */
#define WAL_RECORD_OFFSET   WAL_LONG_HDR_SIZE  /* 40 */

/* XLogRecord field offsets (within the record) */
#define WAL_XLOG_HDR_SIZE    24   /* sizeof(XLogRecord) */
#define WAL_XLOG_OFF_TOTLEN   0   /* xl_tot_len */
#define WAL_XLOG_OFF_CRC     20   /* xl_crc */

/* Buffer size for reading page header + first XLogRecord */
#define WAL_READ_BUF_SIZE  8192

/* Short page header on continuation pages (XLogPageHeaderData, MAXALIGN'd to 24) */
#define WAL_SHORT_HDR_SIZE  24

/* Align n up to the nearest 8-byte boundary (mirrors PostgreSQL MAXALIGN on 64-bit) */
#define WAL_MAXALIGN(n)  (((uint32_t)(n) + 7U) & ~7U)

/*
 * Read and validate the XLogLongPageHeaderData from one WAL segment,
 * plus CRC32C of the first XLogRecord if it fits in the read buffer.
 * expected_tli is the timeline in the segment name; the first segment of a
 * new timeline starts with pages of its parent, checked by the history file
 * in archive_path.  Returns true if everything looks valid.
 */
static bool
validate_wal_segment_header(const char *seg_path,
							const char *seg_filename,
							const char *archive_path,
							uint32_t expected_tli,
							uint64_t expected_pageaddr,
							ValidationResult *result)
{
	FILE	   *f;
	uint8_t		buf[WAL_READ_BUF_SIZE];
	size_t		n;
	uint16_t	xlp_magic;
	uint16_t	xlp_info;
	uint32_t	xlp_tli;
	uint64_t	xlp_pageaddr;
	uint32_t	xlp_rem_len;
	uint32_t	xlp_seg_size;
	uint32_t	xlp_xlog_blcksz;
	char		msg[512];
	bool		ok = true;

	f = fopen(seg_path, "rb");
	if (f == NULL)
	{
		snprintf(msg, sizeof(msg),
				 "WAL segment %s: cannot open for header check", seg_filename);
		add_error(result, msg);
		return false;
	}

	n = fread(buf, 1, sizeof(buf), f);
	fclose(f);

	if (n < (size_t) WAL_LONG_HDR_SIZE)
	{
		snprintf(msg, sizeof(msg),
				 "WAL segment %s: file too small to read header "
				 "(got %zu bytes, need %d)",
				 seg_filename, n, WAL_LONG_HDR_SIZE);
		add_error(result, msg);
		return false;
	}

	xlp_magic       = read_u16le(buf, WAL_OFF_MAGIC);
	xlp_info        = read_u16le(buf, WAL_OFF_INFO);
	xlp_tli         = read_u32le(buf, WAL_OFF_TLI);
	xlp_pageaddr    = read_u64le(buf, WAL_OFF_PAGEADDR);
	xlp_rem_len     = read_u32le(buf, WAL_OFF_REM_LEN);
	xlp_seg_size    = read_u32le(buf, WAL_OFF_SEG_SIZE);
	xlp_xlog_blcksz = read_u32le(buf, WAL_OFF_BLCKSZ);

	/* Magic must be non-zero */
	if (xlp_magic == 0)
	{
		snprintf(msg, sizeof(msg),
				 "WAL segment %s: zero magic value (not a WAL file?)",
				 seg_filename);
		add_error(result, msg);
		ok = false;
	}

	/* First page must have XLP_LONG_HEADER */
	if (!(xlp_info & XLP_LONG_HEADER))
	{
		snprintf(msg, sizeof(msg),
				 "WAL segment %s: XLP_LONG_HEADER flag missing "
				 "(xlp_info=0x%04X, magic=0x%04X)",
				 seg_filename, xlp_info, xlp_magic);
		add_error(result, msg);
		ok = false;
	}

	/* Timeline must match the segment name, or its history at a switch */
	if (xlp_tli != expected_tli)
	{
		uint32_t page_tli = expected_tli;

		if (xlp_tli < expected_tli &&
			!history_page_tli(archive_path, expected_tli,
							  expected_pageaddr, &page_tli))
		{
			snprintf(msg, sizeof(msg),
					 "WAL segment %s: timeline switch from %u to %u, "
					 "%08X.history not found, cannot be restored",
					 seg_filename, xlp_tli, expected_tli, expected_tli);
			add_error(result, msg);
			ok = false;
		}
		else if (xlp_tli != page_tli)
		{
			snprintf(msg, sizeof(msg),
					 "WAL segment %s: timeline mismatch "
					 "(header=%u, backup expects %u)",
					 seg_filename, xlp_tli, page_tli);
			add_error(result, msg);
			ok = false;
		}
	}

	/* Page address must match the start of this segment */
	if (xlp_pageaddr != expected_pageaddr)
	{
		snprintf(msg, sizeof(msg),
				 "WAL segment %s: page address mismatch "
				 "(header=0x%" PRIx64 ", expected=0x%" PRIx64 ")",
				 seg_filename, xlp_pageaddr, expected_pageaddr);
		add_error(result, msg);
		ok = false;
	}

	/* Segment size must be a power of two between 1 MB and 1 GB */
	if (xlp_seg_size == 0 ||
		(xlp_seg_size & (xlp_seg_size - 1)) != 0 ||
		xlp_seg_size < (1U << 20) ||
		xlp_seg_size > (1U << 30))
	{
		snprintf(msg, sizeof(msg),
				 "WAL segment %s: unexpected segment size in header "
				 "(xlp_seg_size=0x%X)",
				 seg_filename, xlp_seg_size);
		add_error(result, msg);
		ok = false;
	}

	/*
	 * File size must equal the segment size declared in the header.
	 *
	 * We only do this check when xlp_seg_size itself is valid (power-of-two,
	 * 1 MB–1 GB), so we never chase a corrupt value.  Any segment in a
	 * proper archive must be complete; a truncated file cannot be replayed
	 * past the point of truncation.
	 *
	 * NOTE: The current segment in a live pg_wal directory is being written
	 * to and will be smaller than xlp_seg_size.  Archives should only contain
	 * completed segments, so truncation is an error in that context.
	 */
	if (xlp_seg_size != 0 &&
		(xlp_seg_size & (xlp_seg_size - 1)) == 0 &&
		xlp_seg_size >= (1U << 20) &&
		xlp_seg_size <= (1U << 30))
	{
		off_t actual_size = get_file_size(seg_path);

		if (actual_size >= 0 && (uint64_t)actual_size < (uint64_t)xlp_seg_size)
		{
			snprintf(msg, sizeof(msg),
					 "WAL segment %s: truncated "
					 "(%lld bytes, expected %u per header)",
					 seg_filename, (long long)actual_size, xlp_seg_size);
			add_error(result, msg);
			ok = false;
		}
	}

	/* Block size must be a power of two in [512, 65536] */
	if (xlp_xlog_blcksz == 0 ||
		(xlp_xlog_blcksz & (xlp_xlog_blcksz - 1)) != 0 ||
		xlp_xlog_blcksz < 512 ||
		xlp_xlog_blcksz > 65536)
	{
		snprintf(msg, sizeof(msg),
				 "WAL segment %s: invalid block size in header "
				 "(xlp_xlog_blcksz=%u)",
				 seg_filename, xlp_xlog_blcksz);
		add_error(result, msg);
		ok = false;
	}

	/*
	 * CRC32C check of the first XLogRecord.
	 *
	 * Only attempted when:
	 *   - The page header looks valid so far (ok == true).
	 *   - xlp_rem_len == 0, meaning the page starts with a complete record,
	 *     not a continuation fragment from the previous segment.
	 *   - We have read at least enough bytes to inspect the record header.
	 *
	 * PostgreSQL computes the CRC over:
	 *   - XLogRecord bytes [0..19]  (everything before xl_crc)
	 *   - XLogRecord bytes [24..xl_tot_len-1]  (record data payload)
	 */
	if (ok && xlp_rem_len == 0 &&
		n >= (size_t)(WAL_RECORD_OFFSET + WAL_XLOG_HDR_SIZE))
	{
		const uint8_t *rec      = buf + WAL_RECORD_OFFSET;
		uint32_t       xl_tot_len = read_u32le(rec, WAL_XLOG_OFF_TOTLEN);

		if (xl_tot_len == 0)
		{
			/*
			 * Zero xl_tot_len means the page tail is zero-filled: the segment
			 * is either pre-allocated but not yet written (valid for the
			 * current segment in pg_wal) or the archive contains only a page
			 * header with no records.  Not an error; validate_wal_segment_records
			 * will iterate through pages and find nothing to check.
			 */
			log_debug("WAL segment %s: first page zero-filled (no records)",
					  seg_filename);
		}
		else if (xl_tot_len < (uint32_t) WAL_XLOG_HDR_SIZE)
		{
			snprintf(msg, sizeof(msg),
					 "WAL segment %s: first XLogRecord has implausible "
					 "xl_tot_len=%u",
					 seg_filename, xl_tot_len);
			add_error(result, msg);
			ok = false;
		}
		else if ((size_t)(WAL_RECORD_OFFSET + xl_tot_len) <= n)
		{
			/* Record fully buffered — verify CRC32C */
			uint32_t stored_crc = read_u32le(rec, WAL_XLOG_OFF_CRC);

			/*
			 * xl_crc == 0 means the record was written without a CRC
			 * (e.g. pg_probackup synthetic WAL records).  Skip check.
			 */
			if (stored_crc == 0)
			{
				log_debug("WAL segment %s: first XLogRecord CRC is zero "
						  "— skipping CRC check", seg_filename);
			}
			else
			{
				uint32_t crc = ~0U;

				/*
				 * PostgreSQL computes xl_crc in the following order:
				 *   1. data payload: bytes [SizeOfXLogRecord .. xl_tot_len-1]
				 *   2. record header: bytes [0 .. offsetof(xl_crc)-1] = [0..19]
				 * We must follow the same order.
				 */

				/* 1. Data payload: bytes 24..xl_tot_len-1 */
				if (xl_tot_len > (uint32_t) WAL_XLOG_HDR_SIZE)
					crc = crc32c_update(crc,
										rec + WAL_XLOG_HDR_SIZE,
										xl_tot_len - WAL_XLOG_HDR_SIZE);

				/* 2. Record header bytes 0..19 (before xl_crc) */
				crc = crc32c_update(crc, rec, 20);

				uint32_t computed_crc = ~crc;

				if (computed_crc != stored_crc)
				{
					snprintf(msg, sizeof(msg),
							 "WAL segment %s: first XLogRecord CRC mismatch "
							 "(stored=0x%08X, computed=0x%08X, xl_tot_len=%u)",
							 seg_filename, stored_crc, computed_crc, xl_tot_len);
					add_error(result, msg);
					ok = false;
				}
				else
					log_debug("WAL segment %s: first XLogRecord CRC OK "
							  "(xl_tot_len=%u)", seg_filename, xl_tot_len);
			}
		}
		else
		{
			/* Record doesn't fit in our read buffer — skip CRC check */
			log_debug("WAL segment %s: first XLogRecord too large for CRC check "
					  "(xl_tot_len=%u, buffered=%zu)",
					  seg_filename, xl_tot_len, n - WAL_RECORD_OFFSET);
		}
	}

	if (ok)
		log_debug("WAL segment %s: header OK "
				  "(magic=0x%04X tli=%u seg_size=0x%X blcksz=%u)",
				  seg_filename, xlp_magic, xlp_tli, xlp_seg_size,
				  xlp_xlog_blcksz);

	return ok;
}

/*
 * validate_wal_segment_records
 *
 * Read the WAL segment at seg_path page by page and validate the CRC32C of
 * every XLogRecord that fits entirely within one page.
 *
 * Records that span a page boundary (xl_tot_len > bytes remaining on the
 * current page) are intentionally skipped: their presence is already verified
 * by check_wal_availability(), and assembling cross-page fragments requires
 * significantly more complexity for rarely-encountered large records.
 *
 * Also skipped: records whose stored xl_crc == 0.  pg_probackup writes
 * synthetic WAL records without a checksum; treating them as errors would
 * produce false positives.
 *
 * Returns the number of records whose CRC was actually checked.
 * Errors are appended to *result.
 */
static int
validate_wal_segment_records(const char *seg_path,
							 const char *seg_filename,
							 ValidationResult *result)
{
	FILE	   *fp;
	uint8_t		hdr_peek[WAL_LONG_HDR_SIZE];
	uint8_t    *page_buf;
	size_t		n_read;
	uint32_t	blcksz;
	int			page_no = 0;
	int			records_checked = 0;
	char		msg[512];

	fp = fopen(seg_path, "rb");
	if (fp == NULL)
		return 0;

	/* Peek at the first page header to learn the block size. */
	n_read = fread(hdr_peek, 1, sizeof(hdr_peek), fp);
	if (n_read < (size_t) WAL_LONG_HDR_SIZE)
	{
		fclose(fp);
		return 0;	/* too small — already reported by validate_wal_segment_header */
	}

	blcksz = read_u32le(hdr_peek, WAL_OFF_BLCKSZ);
	if (blcksz < 512 || blcksz > 65536)
	{
		fclose(fp);
		return 0;	/* invalid — already reported */
	}

	page_buf = (uint8_t *) malloc(blcksz);
	if (page_buf == NULL)
	{
		fclose(fp);
		return 0;
	}

	rewind(fp);

	while ((n_read = fread(page_buf, 1, blcksz, fp)) >= (size_t) WAL_LONG_HDR_SIZE)
	{
		uint32_t	hdr_size   = (page_no == 0) ? WAL_LONG_HDR_SIZE : WAL_SHORT_HDR_SIZE;
		uint32_t	xlp_rem_len;
		uint32_t	rec_off;

		if (n_read < hdr_size)
			break;	/* truncated page header */

		xlp_rem_len = read_u32le(page_buf, WAL_OFF_REM_LEN);

		/*
		 * First complete record on this page starts after the page header
		 * plus any continuation bytes from a record that began on the previous
		 * page, aligned up to the next 8-byte boundary.
		 */
		rec_off = WAL_MAXALIGN(hdr_size + xlp_rem_len);

		while (rec_off + (uint32_t) WAL_XLOG_HDR_SIZE <= (uint32_t) n_read)
		{
			const uint8_t *rec        = page_buf + rec_off;
			uint32_t       xl_tot_len = read_u32le(rec, WAL_XLOG_OFF_TOTLEN);
			uint32_t       bytes_avail;
			uint32_t       xl_crc;

			if (xl_tot_len == 0)
				break;	/* zero-fill or end of valid records on this page */

			if (xl_tot_len < (uint32_t) WAL_XLOG_HDR_SIZE)
			{
				snprintf(msg, sizeof(msg),
						 "WAL segment %s page %d offset %u: "
						 "invalid xl_tot_len=%u (minimum %d)",
						 seg_filename, page_no, rec_off,
						 xl_tot_len, WAL_XLOG_HDR_SIZE);
				add_error(result, msg);
				break;
			}

			bytes_avail = (uint32_t) n_read - rec_off;
			if (xl_tot_len > bytes_avail)
				break;	/* record crosses page boundary — skip */

			xl_crc = read_u32le(rec, WAL_XLOG_OFF_CRC);

			if (xl_crc == 0)
			{
				/*
				 * Stored CRC is zero → synthetic record (e.g. written by
				 * pg_probackup).  Skip the checksum comparison.
				 */
				log_debug("WAL segment %s page %d offset %u: xl_crc=0, skipping",
						  seg_filename, page_no, rec_off);
			}
			else
			{
				uint32_t crc = ~0U;
				uint32_t computed_crc;

				/* PostgreSQL order: payload first, then header */

				/* 1. Bytes [24..xl_tot_len-1] — data payload */
				if (xl_tot_len > (uint32_t) WAL_XLOG_HDR_SIZE)
					crc = crc32c_update(crc,
										rec + WAL_XLOG_HDR_SIZE,
										xl_tot_len - WAL_XLOG_HDR_SIZE);

				/* 2. Bytes [0..19] — header fields before xl_crc */
				crc = crc32c_update(crc, rec, 20);

				computed_crc = ~crc;

				if (computed_crc != xl_crc)
				{
					snprintf(msg, sizeof(msg),
							 "WAL segment %s page %d offset %u: "
							 "CRC mismatch (stored=0x%08X, computed=0x%08X, "
							 "xl_tot_len=%u)",
							 seg_filename, page_no, rec_off,
							 xl_crc, computed_crc, xl_tot_len);
					add_error(result, msg);
				}
			}

			records_checked++;
			rec_off += WAL_MAXALIGN(xl_tot_len);
		}

		page_no++;
	}

	free(page_buf);
	fclose(fp);

	log_debug("WAL segment %s: %d record%s checked across %d page%s",
			  seg_filename,
			  records_checked, records_checked == 1 ? "" : "s",
			  page_no, page_no == 1 ? "" : "s");

	return records_checked;
}

/* WAL gap (a contiguous range of missing segments within a timeline) */
typedef struct WALGap {
	WALSegmentName start;
	WALSegmentName end;
	struct WALGap *next;
} WALGap;

/* Forward declaration — defined after check_wal_continuity */
static void free_wal_gaps(WALGap *gaps);

/*
 * Find gaps in a sorted WAL archive.
 *
 * Iterates through the pre-sorted segment array and reports any range of
 * segment names that are absent between two consecutive present segments
 * (within the same timeline).  Timeline switches are not considered gaps.
 *
 * Returns a linked list of WALGap structs (or NULL if no gaps / nothing to
 * check).  Caller must free with free_wal_gaps().
 */
static WALGap*
find_wal_gaps(WALArchiveInfo *wal_info)
{
	WALGap  *gaps = NULL;
	WALGap  *last_gap = NULL;
	int      i;
	uint32_t seg_size;

	if (wal_info == NULL || wal_info->segments == NULL ||
		wal_info->segment_count < 2)
		return NULL;

	seg_size = wal_archive_segment_size(wal_info);

	for (i = 0; i < wal_info->segment_count - 1; i++)
	{
		WALSegmentName *cur = &wal_info->segments[i];
		WALSegmentName *nxt = &wal_info->segments[i + 1];
		XLogSegNo       cur_no, nxt_no;

		/* Timeline switch — not a gap */
		if (cur->timeline != nxt->timeline)
			continue;

		cur_no = seg_to_segno(cur, seg_size);
		nxt_no = seg_to_segno(nxt, seg_size);
		if (nxt_no <= cur_no + 1)
			continue;

		/* Gap: missing range is [cur + 1 .. nxt - 1] */
		WALGap *gap = calloc(1, sizeof(WALGap));
		if (gap == NULL)
			break;

		segno_to_seg(cur_no + 1, cur->timeline, seg_size, &gap->start);
		segno_to_seg(nxt_no - 1, cur->timeline, seg_size, &gap->end);
		gap->next = NULL;

		if (last_gap == NULL)
			gaps = gap;
		else
			last_gap->next = gap;
		last_gap = gap;
	}

	return gaps;
}

/*
 * Check WAL archive for gaps in segment continuity.
 *
 * Uses find_wal_gaps() on the pre-sorted segment list and reports every
 * missing range as a warning: point-in-time recovery is not possible across
 * it; a segment a backup needs is an error of that backup's own WAL check.
 */
ValidationResult*
check_wal_continuity(WALArchiveInfo *wal_info)
{
	ValidationResult *result;
	WALGap           *gaps, *g;
	char              msg[256];

	if (wal_info == NULL)
		return NULL;

	result = calloc(1, sizeof(ValidationResult));
	if (result == NULL)
		return NULL;

	result->status = BACKUP_STATUS_OK;

	gaps = find_wal_gaps(wal_info);

	for (g = gaps; g != NULL; g = g->next)
	{
		if (g->start.log_id == g->end.log_id &&
			g->start.seg_id == g->end.seg_id)
			snprintf(msg, sizeof(msg),
					 "WAL gap: missing segment %08X%08X%08X",
					 g->start.timeline, g->start.log_id, g->start.seg_id);
		else
			snprintf(msg, sizeof(msg),
					 "WAL gap: missing segments "
					 "%08X%08X%08X .. %08X%08X%08X",
					 g->start.timeline, g->start.log_id, g->start.seg_id,
					 g->end.timeline,   g->end.log_id,   g->end.seg_id);

		add_warning(result, msg);
		log_warning("%s", msg);
	}

	free_wal_gaps(gaps);

	if (result->warning_count == 0)
		log_debug("WAL archive continuity OK (%d segment%s)",
				  wal_info->segment_count,
				 wal_info->segment_count == 1 ? "" : "s");
	else
		log_warning("WAL archive has %d gap%s",
					result->warning_count,
					result->warning_count == 1 ? "" : "s");

	return result;
}

/*
 * Check if a WAL segment is present in the archive.
 * Segments are sorted by (timeline, log_id, seg_id) — use binary search.
 */
static bool
segment_exists_in_archive(WALSegmentName *seg, WALArchiveInfo *wal_info)
{
	int lo, hi;

	if (seg == NULL || wal_info == NULL || wal_info->segments == NULL)
		return false;

	lo = 0;
	hi = wal_info->segment_count - 1;

	while (lo <= hi)
	{
		int mid = lo + (hi - lo) / 2;
		WALSegmentName *archived = &wal_info->segments[mid];

		if (archived->timeline != seg->timeline)
		{
			if (archived->timeline < seg->timeline)
				lo = mid + 1;
			else
				hi = mid - 1;
		}
		else if (archived->log_id != seg->log_id)
		{
			if (archived->log_id < seg->log_id)
				lo = mid + 1;
			else
				hi = mid - 1;
		}
		else if (archived->seg_id != seg->seg_id)
		{
			if (archived->seg_id < seg->seg_id)
				lo = mid + 1;
			else
				hi = mid - 1;
		}
		else
		{
			return true;
		}
	}

	return false;
}

/*
 * Segments a backup needs: from start_lsn (or redo_lsn, if it lies in an
 * earlier segment: START WAL LOCATION from backup_label is the oldest WAL
 * location recovery reads) to stop_lsn.  last < first if stop_lsn precedes
 * the start.
 */
static void
backup_segno_range(const BackupInfo *backup, uint32_t seg_size,
				   XLogSegNo *first, XLogSegNo *last)
{
	XLogRecPtr start = backup->start_lsn;

	if (backup->redo_lsn != 0 &&
		lsn_to_segno(backup->redo_lsn, seg_size) < lsn_to_segno(start, seg_size))
	{
		start = backup->redo_lsn;
		log_debug("Backup %s: redo_lsn precedes start_lsn by a segment "
				  "— extending WAL range to redo segment", backup->backup_id);
	}
	*first = lsn_to_segno(start, seg_size);
	*last = lsn_to_segno(backup->stop_lsn, seg_size);
}

/*
 * Check if required WAL segments are available for backup
 */
ValidationResult*
check_wal_availability(BackupInfo *backup, WALArchiveInfo *wal_info)
{
	ValidationResult *result;
	WALSegmentName start_seg, stop_seg, current_seg;
	int missing_count = 0;
	char lsn_buf[64];
	char msg_buf[512];

	if (backup == NULL || wal_info == NULL)
		return NULL;

	/* Allocate result structure */
	result = calloc(1, sizeof(ValidationResult));
	if (result == NULL)
		return NULL;

	result->status = BACKUP_STATUS_OK;
	result->error_count = 0;
	result->warning_count = 0;
	result->errors = NULL;
	result->warnings = NULL;

	/* Check if backup has LSN information */
	if (backup->start_lsn == 0 && backup->stop_lsn == 0)
	{
		result->status = BACKUP_STATUS_WARNING;
		result->warning_count = 1;
		result->warnings = malloc(sizeof(char *));
		result->warnings[0] = strdup("Backup has no LSN information");
		return result;
	}

	uint32_t  seg_size = wal_archive_segment_size(wal_info);
	XLogSegNo first, last;

	backup_segno_range(backup, seg_size, &first, &last);
	lsn_to_seg(backup->start_lsn, backup->timeline, &start_seg, seg_size);
	lsn_to_seg(backup->stop_lsn, backup->timeline, &stop_seg, seg_size);

	log_debug("Checking WAL availability for backup %s", backup->backup_id);
	format_lsn(backup->start_lsn, lsn_buf, sizeof(lsn_buf));
	log_debug("  Start LSN: %s (timeline=%u, log=%08X, seg=%08X)",
			  lsn_buf, start_seg.timeline, start_seg.log_id, start_seg.seg_id);
	format_lsn(backup->stop_lsn, lsn_buf, sizeof(lsn_buf));
	log_debug("  Stop LSN:  %s (timeline=%u, log=%08X, seg=%08X)",
			  lsn_buf, stop_seg.timeline, stop_seg.log_id, stop_seg.seg_id);

	for (XLogSegNo segno = first; segno <= last; segno++)
	{
		segno_to_seg(segno, backup->timeline, seg_size, &current_seg);
		if (segment_exists_in_archive(&current_seg, wal_info))
			continue;

		missing_count++;
		snprintf(msg_buf, sizeof(msg_buf),
				 "Missing WAL segment: %08X%08X%08X",
				 current_seg.timeline, current_seg.log_id, current_seg.seg_id);
		add_error(result, msg_buf);
		log_warning("%s", msg_buf);
	}

	/* Set final status */
	if (missing_count > 0)
	{
		result->status = BACKUP_STATUS_ERROR;
		log_error("Backup %s is missing %d WAL segments", backup->backup_id, missing_count);
	}
	else
	{
		log_debug("Backup %s has all required WAL segments", backup->backup_id);
	}

	return result;
}

/*
 * Free WAL gap list
 */
static void
free_wal_gaps(WALGap *gaps)
{
	WALGap *current = gaps;
	WALGap *next;

	while (current != NULL)
	{
		next = current->next;
		free(current);
		current = next;
	}
}

/* Archived as <name>.gz: present, but its headers cannot be read */
static bool
compressed_segment_exists(const char *seg_path)
{
	char gz_path[PATH_MAX + 4];

	snprintf(gz_path, sizeof(gz_path), "%s.gz", seg_path);
	return file_exists(gz_path);
}

static void
warn_compressed_not_checked(ValidationResult *result, int compressed)
{
	char msg[128];

	if (compressed == 0)
		return;
	snprintf(msg, sizeof(msg),
			 "WAL headers not checked: %d segment%s compressed (.gz)",
			 compressed, compressed == 1 ? " is" : "s are");
	add_warning(result, msg);
}

/*
 * Check WAL segment file headers for validity.
 *
 * For each required segment in the range [start_lsn, stop_lsn]:
 *   - Skip segments that are not present in the archive (check_wal_availability
 *     already handles reporting those as missing).
 *   - Open the segment and read the first 40 bytes (XLogLongPageHeaderData).
 *   - Validate: non-zero magic, XLP_LONG_HEADER flag, matching timeline,
 *     matching page address, and a plausible segment size value.
 *
 */
ValidationResult*
check_wal_headers(BackupInfo *backup, WALArchiveInfo *wal_info)
{
	ValidationResult   *result;
	WALSegmentName		start_seg, stop_seg, cur;
	char				seg_filename[32];
	char				seg_path[PATH_MAX];
	int					checked = 0;
	int					compressed = 0;
	uint32_t			seg_size;
	XLogSegNo			first, last;

	if (backup == NULL || wal_info == NULL)
		return NULL;

	result = calloc(1, sizeof(ValidationResult));
	if (result == NULL)
		return NULL;

	result->status = BACKUP_STATUS_OK;

	if (backup->start_lsn == 0 && backup->stop_lsn == 0)
		return result;  /* No LSN info — nothing to check */

	seg_size = wal_archive_segment_size(wal_info);
	backup_segno_range(backup, seg_size, &first, &last);
	segno_to_seg(first, backup->timeline, seg_size, &start_seg);
	segno_to_seg(last, backup->timeline, seg_size, &stop_seg);

	log_debug("Checking WAL headers for backup %s "
			  "(segments %08X%08X%08X .. %08X%08X%08X)",
			  backup->backup_id,
			  start_seg.timeline, start_seg.log_id, start_seg.seg_id,
			  stop_seg.timeline,  stop_seg.log_id,  stop_seg.seg_id);

	for (XLogSegNo segno = first; segno <= last; segno++)
	{
		segno_to_seg(segno, backup->timeline, seg_size, &cur);
		format_wal_filename(&cur, seg_filename, sizeof(seg_filename));
		path_join(seg_path, sizeof(seg_path),
				  wal_info->archive_path, seg_filename);

		if (!file_exists(seg_path))
		{
			if (compressed_segment_exists(seg_path))
				compressed++;
		}
		else
		{
			uint64_t expected_pageaddr = segno_to_lsn(segno, seg_size);
			int      errors_before = result->error_count;

			validate_wal_segment_header(seg_path, seg_filename,
										wal_info->archive_path,
										backup->timeline, expected_pageaddr,
										result);

			/*
			 * Only validate individual record CRCs when the page header is
			 * clean — a corrupt header makes record offsets unreliable.
			 */
			if (result->error_count == errors_before)
				validate_wal_segment_records(seg_path, seg_filename, result);

			checked++;
		}
		/* Missing segments are skipped — check_wal_availability reports them */
	}

	warn_compressed_not_checked(result, compressed);

	if (result->error_count == 0)
		log_debug("Backup %s: WAL headers OK (%d segment%s checked)",
				  backup->backup_id, checked, checked == 1 ? "" : "s");
	else
		log_error("Backup %s: %d WAL header error%s (%d segment%s checked)",
				  backup->backup_id,
				  result->error_count, result->error_count == 1 ? "" : "s",
				  checked, checked == 1 ? "" : "s");

	return result;
}

/* -----------------------------------------------------------------------
 * WAL restore-chain continuity
 * ----------------------------------------------------------------------- */

/*
 * Open NNNNNNNN.history of timeline tli in the WAL archive, or NULL.
 * Non-comment lines: <parent_tli><whitespace><switch_lsn><whitespace><reason>
 * Example: "1\t0/5000000\tno recovery target specified\n"
 */
static FILE *
open_history_file(const char *archive_path, uint32_t tli)
{
	char   history_filename[32];
	char   history_path[PATH_MAX];

	snprintf(history_filename, sizeof(history_filename), "%08X.history", tli);
	path_join(history_path, sizeof(history_path),
			  archive_path, history_filename);
	return fopen(history_path, "r");
}

/*
 * Parse one history file line into its parent timeline and switch LSN.
 * Returns false for comment, blank and malformed lines.
 */
static bool
parse_history_line(const char *line, uint32_t *tli_out, XLogRecPtr *lsn_out)
{
	const char   *p = line;
	const char   *end;
	char         *num_end;
	unsigned long tli_val;
	char          lsn_buf[32];
	size_t        lsn_len;

	while (*p == ' ' || *p == '\t') p++;
	if (*p == '#' || *p == '\n' || *p == '\r' || *p == '\0')
		return false;

	tli_val = strtoul(p, &num_end, 10);
	if (num_end == p)
		return false;

	p = num_end;
	while (*p == ' ' || *p == '\t') p++;

	end = p;
	while (*end && *end != ' ' && *end != '\t' &&
		   *end != '\n' && *end != '\r')
		end++;

	lsn_len = (size_t)(end - p);
	if (lsn_len == 0 || lsn_len >= sizeof(lsn_buf))
		return false;

	memcpy(lsn_buf, p, lsn_len);
	lsn_buf[lsn_len] = '\0';
	if (!parse_lsn(lsn_buf, lsn_out))
		return false;

	*tli_out = (uint32_t)tli_val;
	return true;
}

/*
 * Return the switch LSN at which parent_tli transitioned to new_tli, read
 * from new_tli's history file.  Returns false if the file is absent or the
 * parent timeline entry is missing / unparseable.
 */
static bool
parse_history_switchpoint(const char *archive_path, uint32_t new_tli,
						  uint32_t parent_tli, XLogRecPtr *switch_lsn_out)
{
	FILE       *fp = open_history_file(archive_path, new_tli);
	char        line[256];
	uint32_t    tli;
	XLogRecPtr  lsn;
	bool        found = false;

	if (fp == NULL)
		return false;

	while (!found && fgets(line, sizeof(line), fp) != NULL)
	{
		if (parse_history_line(line, &tli, &lsn) && tli == parent_tli)
		{
			*switch_lsn_out = lsn;
			found = true;
		}
	}

	fclose(fp);
	return found;
}

/*
 * Timeline of the WAL at lsn as seen from file_tli: the parent of the first
 * history entry whose switch LSN lies after lsn, otherwise file_tli itself
 * (same rule as PostgreSQL's tliOfPointInHistory).  Returns false if the
 * history file of file_tli cannot be opened.
 */
static bool
history_page_tli(const char *archive_path, uint32_t file_tli,
				 XLogRecPtr lsn, uint32_t *tli_out)
{
	FILE       *fp = open_history_file(archive_path, file_tli);
	char        line[256];
	uint32_t    tli;
	XLogRecPtr  switch_lsn;

	if (fp == NULL)
		return false;

	*tli_out = file_tli;
	while (fgets(line, sizeof(line), fp) != NULL)
	{
		if (parse_history_line(line, &tli, &switch_lsn) && lsn < switch_lsn)
		{
			*tli_out = tli;
			break;
		}
	}

	fclose(fp);
	return true;
}

/*
 * qsort comparator: sort BackupInfo pointers by (timeline, stop_lsn).
 * Determines the order in which consecutive backups should be bridged.
 */
static int
compare_backup_by_lsn(const void *a, const void *b)
{
	const BackupInfo *ba = *(const BackupInfo * const *)a;
	const BackupInfo *bb = *(const BackupInfo * const *)b;

	if (ba->timeline < bb->timeline) return -1;
	if (ba->timeline > bb->timeline) return  1;
	if (ba->stop_lsn < bb->stop_lsn) return -1;
	if (ba->stop_lsn > bb->stop_lsn) return  1;
	return 0;
}

/*
 * Verify that WAL is continuously available between every pair of consecutive
 * backups, for point-in-time recovery across them.
 *
 * Restoring a backup to its own point needs only its own WAL, checked per
 * backup, so a missing segment here is a warning: point-in-time recovery is
 * not possible across it, every backup is still restorable.
 *
 * For each consecutive pair (prev, next) sorted by (timeline, stop_lsn):
 *   - Range: segments [lsn_to_seg(prev.stop_lsn)+1,
 *                      lsn_to_seg(next.start_lsn)-1]
 *   - Every segment in this range must exist in the archive.
 *
 * The range is intentionally exclusive of both endpoints:
 *   - prev's stop segment is already covered by check_wal_availability for prev.
 *   - next's start segment is already covered by check_wal_availability for next.
 *
 * The range is empty if the backups are adjacent or overlap.
 *
 * The own range of every backup except the first and the last is checked too,
 * so WAL is checked without holes from the first backup's stop to the last
 * backup's start.
 *
 * If info is not NULL, it receives the number of backups taken into the check
 * and the first and last of them; fewer than 2 means nothing was checked.
 */
static bool
chain_eligible(const BackupInfo *b)
{
	return backup_status_is_usable(b->status) &&
		   b->start_lsn > 0 && b->stop_lsn > 0;
}

ValidationResult*
check_wal_restore_chain(BackupInfo *backups, WALArchiveInfo *wal_info,
						WalRestoreChainInfo *info)
{
	return check_wal_restore_chain_filtered(backups, wal_info, NULL, NULL, info);
}

/* Same, over the backups for which include(backup, ctx) is true */
ValidationResult*
check_wal_restore_chain_filtered(BackupInfo *backups, WALArchiveInfo *wal_info,
								 bool (*include)(const BackupInfo *, const void *),
								 const void *ctx, WalRestoreChainInfo *info)
{
	ValidationResult   *result;
	BackupInfo        **arr;
	int					n, i;
	int					gaps = 0;
	char				msg[512];
	char				lsn_a[32], lsn_b[32];
	uint32_t			seg_size;

	if (info != NULL)
		memset(info, 0, sizeof(*info));

	if (backups == NULL || wal_info == NULL)
		return NULL;

	result = calloc(1, sizeof(ValidationResult));
	if (result == NULL)
		return NULL;

	result->status = BACKUP_STATUS_OK;

	/*
	 * Only completed backups (OK, DONE, WARNING) with both LSNs: a restore
	 * cannot start from ERROR/CORRUPT/ORPHAN/RUNNING ones, and keeping them
	 * would leave their own LSN range out of every bridge.
	 */
	n = 0;
	for (BackupInfo *b = backups; b != NULL; b = b->next)
		if (chain_eligible(b) && (include == NULL || include(b, ctx)))
			n++;

	if (n < 2)
	{
		if (info != NULL)
		{
			info->backup_count = n;
			for (BackupInfo *b = backups; b != NULL && n == 1; b = b->next)
				if (chain_eligible(b) && (include == NULL || include(b, ctx)))
					info->first = info->last = b;
		}
		log_debug("WAL between backups: fewer than 2 eligible backups — skipping");
		return result;
	}

	arr = malloc((size_t)n * sizeof(*arr));
	if (arr == NULL)
		return result;

	i = 0;
	for (BackupInfo *b = backups; b != NULL; b = b->next)
		if (chain_eligible(b) && (include == NULL || include(b, ctx)))
			arr[i++] = b;

	qsort(arr, (size_t)n, sizeof(*arr), compare_backup_by_lsn);

	if (info != NULL)
	{
		info->backup_count = n;
		info->first = arr[0];
		info->last = arr[n - 1];
	}

	seg_size = wal_archive_segment_size(wal_info);

	for (i = 0; i < n - 1; i++)
	{
		BackupInfo     *prev = arr[i];
		BackupInfo     *next = arr[i + 1];
		WALSegmentName	cur;

		if (prev->timeline != next->timeline)
		{
			/*
			 * Cross-timeline bridge: to recover from prev (on tli A) to
			 * next (on tli B) we need:
			 *  1. WAL on tli A from prev.stop_lsn to the switch point
			 *     (pre-switch bridge).
			 *  2. WAL on tli B from the switch point to next.start_lsn
			 *     (post-switch bridge; may be empty).
			 *
			 * The switch LSN is read from next->timeline's history file.
			 */
			XLogRecPtr		switch_lsn;
			XLogSegNo		prev_stop_no, switch_no, next_start_no;
			char			lsn_sw[32];

			if (!parse_history_switchpoint(wal_info->archive_path,
										  next->timeline, prev->timeline,
										  &switch_lsn))
			{
				snprintf(msg, sizeof(msg),
						 "%s (tli=%u) → %s (tli=%u): cannot determine the "
						 "switch point, %08X.history missing or entry for "
						 "tli=%u not found",
						 prev->backup_id, prev->timeline,
						 next->backup_id, next->timeline,
						 next->timeline, prev->timeline);
				add_warning(result, msg);
				gaps++;
				continue;
			}

			format_lsn(switch_lsn, lsn_sw, sizeof(lsn_sw));
			prev_stop_no  = lsn_to_segno(prev->stop_lsn, seg_size);
			switch_no     = lsn_to_segno(switch_lsn, seg_size);
			next_start_no = lsn_to_segno(next->start_lsn, seg_size);

			/* --- 1. Pre-switch bridge on prev->timeline ---
			 * Range: [prev stop segment + 1, switch segment]  (inclusive) */
			for (XLogSegNo segno = prev_stop_no + 1; segno <= switch_no; segno++)
			{
				segno_to_seg(segno, prev->timeline, seg_size, &cur);
				if (!segment_exists_in_archive(&cur, wal_info))
				{
					char seg_fname[32];
					format_wal_filename(&cur, seg_fname, sizeof(seg_fname));
					format_lsn(prev->stop_lsn, lsn_a, sizeof(lsn_a));
					snprintf(msg, sizeof(msg),
							 "%s (tli=%u, stop=%s) → %s (tli=%u): "
							 "missing pre-switch segment %s (switch at %s)",
							 prev->backup_id, prev->timeline, lsn_a,
							 next->backup_id, next->timeline,
							 seg_fname, lsn_sw);
					add_warning(result, msg);
					gaps++;
				}
			}

			/* --- 2. Post-switch bridge on next->timeline ---
			 * Range: [switch segment + 1, next start segment - 1]
			 * Empty when switch and next.start fall in the same or adjacent
			 * segment. */
			for (XLogSegNo segno = switch_no + 1; segno < next_start_no; segno++)
			{
				segno_to_seg(segno, next->timeline, seg_size, &cur);
				if (!segment_exists_in_archive(&cur, wal_info))
				{
					char seg_fname[32];
					format_wal_filename(&cur, seg_fname, sizeof(seg_fname));
					format_lsn(next->start_lsn, lsn_b, sizeof(lsn_b));
					snprintf(msg, sizeof(msg),
							 "%s (tli=%u, start=%s): missing post-switch "
							 "segment %s (switch at %s)",
							 next->backup_id, next->timeline, lsn_b,
							 seg_fname, lsn_sw);
					add_warning(result, msg);
					gaps++;
				}
			}

			continue;
		}

		/*
		 * From one segment after prev's stop segment to one segment before
		 * next's start segment; empty if the backups are adjacent or overlap.
		 */
		for (XLogSegNo segno = lsn_to_segno(prev->stop_lsn, seg_size) + 1;
			 segno < lsn_to_segno(next->start_lsn, seg_size); segno++)
		{
			segno_to_seg(segno, prev->timeline, seg_size, &cur);
			if (!segment_exists_in_archive(&cur, wal_info))
			{
				char seg_filename[32];

				format_wal_filename(&cur, seg_filename, sizeof(seg_filename));
				format_lsn(prev->stop_lsn,  lsn_a, sizeof(lsn_a));
				format_lsn(next->start_lsn, lsn_b, sizeof(lsn_b));

				snprintf(msg, sizeof(msg),
						 "%s (stop=%s) → %s (start=%s): missing segment %s",
						 prev->backup_id, lsn_a,
						 next->backup_id, lsn_b,
						 seg_filename);
				add_warning(result, msg);
				gaps++;
			}
		}
	}

	/*
	 * Own LSN range of every backup between the first and the last.  Recovery
	 * from an earlier backup replays it from the archive via restore_command,
	 * whether that backup took its WAL in archive or stream mode.
	 */
	for (i = 1; i < n - 1; i++)
	{
		BackupInfo     *mid = arr[i];
		WALSegmentName	cur;

		for (XLogSegNo segno = lsn_to_segno(mid->start_lsn, seg_size);
			 segno <= lsn_to_segno(mid->stop_lsn, seg_size); segno++)
		{
			segno_to_seg(segno, mid->timeline, seg_size, &cur);
			if (!segment_exists_in_archive(&cur, wal_info))
			{
				char seg_filename[32];

				format_wal_filename(&cur, seg_filename, sizeof(seg_filename));
				format_lsn(mid->start_lsn, lsn_a, sizeof(lsn_a));
				format_lsn(mid->stop_lsn,  lsn_b, sizeof(lsn_b));

				snprintf(msg, sizeof(msg),
						 "%s (start=%s, stop=%s): missing segment %s in the archive",
						 mid->backup_id, lsn_a, lsn_b, seg_filename);
				add_warning(result, msg);
				gaps++;
			}
		}
	}

	free(arr);

	if (gaps == 0)
		log_debug("WAL between backups: no gaps (%d backup%s checked)",
				  n, n == 1 ? "" : "s");
	else
		log_warning("WAL between backups: %d missing segment%s, point-in-time "
					"recovery is not possible across them",
					gaps, gaps == 1 ? "" : "s");

	return result;
}

/*
 * Check WAL segment file headers for ALL segments in the archive.
 *
 * Unlike check_wal_headers() (which only validates segments within a specific
 * backup's LSN window), this function iterates over every segment present in
 * the archive and validates its page header.  It detects corruptions such as
 * segment-file swaps, where the content of one segment ends up in another
 * file — something that check_wal_headers() misses for segments that fall
 * between backups.
 *
 * For each segment the expected page address is the start LSN of its segment
 * number, with the segment size of the archive.
 *
 * Per-record CRC validation is also run on each segment whose page header
 * passes cleanly.
 */
ValidationResult*
check_wal_archive_headers(WALArchiveInfo *wal_info)
{
	ValidationResult   *result;
	int					i, checked = 0, compressed = 0;
	char				seg_filename[32];
	char				seg_path[PATH_MAX];

	if (wal_info == NULL)
		return NULL;

	result = calloc(1, sizeof(ValidationResult));
	if (result == NULL)
		return NULL;

	result->status = BACKUP_STATUS_OK;

	uint32_t seg_size = wal_archive_segment_size(wal_info);

	for (i = 0; i < wal_info->segment_count; i++)
	{
		WALSegmentName *seg = &wal_info->segments[i];

		format_wal_filename(seg, seg_filename, sizeof(seg_filename));
		path_join(seg_path, sizeof(seg_path),
				  wal_info->archive_path, seg_filename);

		if (!file_exists(seg_path))
		{
			if (compressed_segment_exists(seg_path))
				compressed++;
			continue;
		}

		uint64_t expected_pageaddr = segno_to_lsn(seg_to_segno(seg, seg_size), seg_size);

		int errors_before = result->error_count;

		validate_wal_segment_header(seg_path, seg_filename,
									wal_info->archive_path,
									seg->timeline, expected_pageaddr,
									result);

		/*
		 * Only run per-record CRC validation when the page header is clean —
		 * a corrupt header makes record offsets unreliable.
		 */
		if (result->error_count == errors_before)
			validate_wal_segment_records(seg_path, seg_filename, result);

		checked++;
	}

	warn_compressed_not_checked(result, compressed);

	if (result->error_count == 0)
		log_debug("WAL archive headers OK (%d segment%s checked)",
				  checked, checked == 1 ? "" : "s");
	else
		log_error("WAL archive has %d header error%s (%d segment%s checked)",
				  result->error_count, result->error_count == 1 ? "" : "s",
				  checked, checked == 1 ? "" : "s");

	return result;
}

/*
 * Check that a timeline history file exists in the WAL archive.
 *
 * For timeline 1 there is no history file, so the check is skipped.
 * For timeline N > 1, PostgreSQL writes an N-digit hex file named
 * NNNNNNNN.history (e.g. "00000002.history") to the WAL archive
 * when a standby is promoted.  Its absence means the archive is
 * incomplete or the backup was taken on an untracked timeline branch.
 */
ValidationResult*
check_wal_timeline(BackupInfo *backup, WALArchiveInfo *wal_info)
{
	ValidationResult *result;
	char              history_filename[32];
	char              history_path[PATH_MAX];
	char              msg[512];

	if (backup == NULL || wal_info == NULL)
		return NULL;

	result = calloc(1, sizeof(ValidationResult));
	if (result == NULL)
		return NULL;

	result->status = BACKUP_STATUS_OK;

	/* Timeline 1 never has a history file */
	if (backup->timeline <= 1)
	{
		log_debug("Backup %s: timeline 1 — no history file expected",
				  backup->backup_id);
		return result;
	}

	/* History file name: 8 hex digits + ".history" */
	snprintf(history_filename, sizeof(history_filename),
			 "%08X.history", backup->timeline);

	path_join(history_path, sizeof(history_path),
			  wal_info->archive_path, history_filename);

	if (!file_exists(history_path))
	{
		snprintf(msg, sizeof(msg),
				 "Timeline %u history file missing in WAL archive: %s",
				 backup->timeline, history_filename);
		add_error(result, msg);
		log_error("Backup %s: %s", backup->backup_id, msg);
	}
	else
		log_debug("Backup %s: timeline history file %s present",
				  backup->backup_id, history_filename);

	return result;
}
