/*
 * test_xlog.c
 *
 * Unit tests for LSN and WAL utilities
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


#include <stdlib.h>
#include <string.h>
#include <check.h>
#include "../../include/types.h"
#include "../../include/common.h"

/*
 * Test: Parse valid LSN format
 */
START_TEST(test_parse_lsn_valid)
{
	XLogRecPtr lsn;
	bool result;

	/* Test standard format */
	result = parse_lsn("0/F000028", &lsn);
	ck_assert(result == true);
	ck_assert_uint_eq(lsn, 0x0F000028);

	/* Test with larger upper part */
	result = parse_lsn("1/2000000", &lsn);
	ck_assert(result == true);
	ck_assert_uint_eq(lsn, 0x102000000);

	/* Test zero LSN */
	result = parse_lsn("0/0", &lsn);
	ck_assert(result == true);
	ck_assert_uint_eq(lsn, 0);

	/* Test uppercase hex */
	result = parse_lsn("ABCD/EF123456", &lsn);
	ck_assert(result == true);
	ck_assert_uint_eq(lsn, 0xABCDEF123456);
}
END_TEST

/*
 * Test: Parse invalid LSN formats
 */
START_TEST(test_parse_lsn_invalid)
{
	XLogRecPtr lsn;
	bool result;

	/* Missing slash */
	result = parse_lsn("0F000028", &lsn);
	ck_assert(result == false);

	/* Empty string */
	result = parse_lsn("", &lsn);
	ck_assert(result == false);

	/* NULL pointer */
	result = parse_lsn(NULL, &lsn);
	ck_assert(result == false);

	/* Invalid hex characters */
	result = parse_lsn("0/G000028", &lsn);
	ck_assert(result == false);

	/* Extra characters */
	result = parse_lsn("0/F000028extra", &lsn);
	ck_assert(result == false);
}
END_TEST

/*
 * Test: Parse real-world LSN values
 */
START_TEST(test_parse_lsn_real_world)
{
	XLogRecPtr lsn;
	bool result;

	/* From pg_probackup backup.control */
	result = parse_lsn("0/100000B8", &lsn);
	ck_assert(result == true);
	ck_assert_uint_eq(lsn, 0x0100000B8);

	/* From another backup */
	result = parse_lsn("0/2000028", &lsn);
	ck_assert(result == true);
	ck_assert_uint_eq(lsn, 0x02000028);
}
END_TEST

/*
 * Test: Convert LSN to WAL segment
 */
START_TEST(test_lsn_to_seg_basic)
{
	WALSegmentName seg;

	/* Test LSN at start of first segment
	 * LSN 0x0 / 16MB (0x1000000) = segment 0 */
	lsn_to_seg(0x0, 1, &seg, 0x1000000);
	ck_assert_uint_eq(seg.timeline, 1);
	ck_assert_uint_eq(seg.log_id, 0);
	ck_assert_uint_eq(seg.seg_id, 0);

	/* Test LSN in third segment
	 * LSN 0x2000028 / 16MB = segment 2 */
	lsn_to_seg(0x2000028, 1, &seg, 0x1000000);
	ck_assert_uint_eq(seg.timeline, 1);
	ck_assert_uint_eq(seg.log_id, 0);
	ck_assert_uint_eq(seg.seg_id, 2);

	/* Test LSN at start of second segment
	 * LSN 0x1000000 / 16MB = segment 1 */
	lsn_to_seg(0x1000000, 1, &seg, 0x1000000);
	ck_assert_uint_eq(seg.timeline, 1);
	ck_assert_uint_eq(seg.log_id, 0);
	ck_assert_uint_eq(seg.seg_id, 1);
}
END_TEST

/*
 * Test: Convert LSN to WAL segment with different timelines
 */
START_TEST(test_lsn_to_seg_timeline)
{
	WALSegmentName seg;

	/* Same LSN, different timeline */
	lsn_to_seg(0x1000000, 2, &seg, 0x1000000);
	ck_assert_uint_eq(seg.timeline, 2);
	ck_assert_uint_eq(seg.log_id, 0);
	ck_assert_uint_eq(seg.seg_id, 1);
}
END_TEST

/* File name PostgreSQL gives the segment holding lsn */
static void
assert_segment_name(XLogRecPtr lsn, uint32_t seg_size, const char *expected)
{
	WALSegmentName seg;
	char           name[32];

	lsn_to_seg(lsn, 1, &seg, seg_size);
	format_wal_filename(&seg, name, sizeof(name));
	ck_assert_str_eq(name, expected);
}

/*
 * Test: names past 4 GB of WAL.  PostgreSQL's XLogFileName splits the segment
 * number by the segments per 4 GB (256 for 16 MB), not by 2^32.
 */
START_TEST(test_lsn_to_seg_above_4gb)
{
	/* 16 MB */
	assert_segment_name(0xFF000028ULL, 0x1000000, "0000000100000000000000FF");
	assert_segment_name(0x100000000ULL, 0x1000000, "000000010000000100000000");
	assert_segment_name(0x2FE000028ULL, 0x1000000, "0000000100000002000000FE");
	/* 1 MB: 4096 segments per 4 GB */
	assert_segment_name(0xFFF00028ULL, 0x100000, "000000010000000000000FFF");
	assert_segment_name(0x100100000ULL, 0x100000, "000000010000000100000001");
	/* 64 MB: 64 segments per 4 GB */
	assert_segment_name(0x3FC000000ULL, 0x4000000, "00000001000000030000003F");
	/* 0 means 16 MB */
	assert_segment_name(0x100000000ULL, 0, "000000010000000100000000");
}
END_TEST

/*
 * Test: segment number <-> name <-> LSN for several segment sizes
 */
START_TEST(test_segno_round_trip)
{
	const uint32_t sizes[] = {0x100000, 0x1000000, 0x4000000, 0x40000000};
	const XLogRecPtr lsns[] = {0x0ULL, 0xFFFFFFFFULL, 0x100000000ULL,
							   0x2FE000028ULL, 0xABCDEF123456ULL};

	for (size_t i = 0; i < sizeof(sizes) / sizeof(sizes[0]); i++)
		for (size_t j = 0; j < sizeof(lsns) / sizeof(lsns[0]); j++)
		{
			XLogSegNo      segno = lsn_to_segno(lsns[j], sizes[i]);
			WALSegmentName seg;

			segno_to_seg(segno, 1, sizes[i], &seg);
			ck_assert_uint_lt(seg.seg_id, 0x100000000ULL / sizes[i]);
			ck_assert_uint_eq(seg_to_segno(&seg, sizes[i]), segno);
			ck_assert_uint_le(segno_to_lsn(segno, sizes[i]), lsns[j]);
			ck_assert_uint_gt(segno_to_lsn(segno + 1, sizes[i]), lsns[j]);
		}
}
END_TEST

/*
 * Test Suite
 */
Suite*
xlog_suite(void)
{
	Suite *s;
	TCase *tc_core;
	TCase *tc_conversion;

	s = suite_create("XLog");

	/* LSN parsing tests */
	tc_core = tcase_create("Core");
	tcase_add_test(tc_core, test_parse_lsn_valid);
	tcase_add_test(tc_core, test_parse_lsn_invalid);
	tcase_add_test(tc_core, test_parse_lsn_real_world);
	suite_add_tcase(s, tc_core);

	/* LSN to segment conversion tests */
	tc_conversion = tcase_create("Conversion");
	tcase_add_test(tc_conversion, test_lsn_to_seg_basic);
	tcase_add_test(tc_conversion, test_lsn_to_seg_timeline);
	tcase_add_test(tc_conversion, test_lsn_to_seg_above_4gb);
	tcase_add_test(tc_conversion, test_segno_round_trip);
	suite_add_tcase(s, tc_conversion);

	return s;
}
