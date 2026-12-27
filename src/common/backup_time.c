/*
 * backup_time.c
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

#define _POSIX_C_SOURCE 200809L

#include "backup_time.h"
#include "common.h"
#include <ctype.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/*
 * Time zone abbreviations of PostgreSQL's "Default" set
 * (src/timezone/tznames/Default, PostgreSQL 502e7bf7f09): the meaning
 * PostgreSQL itself gives them with timezone_abbreviations = 'Default'.
 * An entry has either a fixed UTC offset or a time zone whose offset
 * depends on the date.
 *
 * The tables tz_abbrevs and ambiguous_abbrevs are taken from PostgreSQL
 * and are covered by the PostgreSQL License below; the rest of this file
 * is under the GPL as stated above.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 *
 * Portions Copyright (c) 1994, The Regents of the University of California
 *
 * Permission to use, copy, modify, and distribute this software and its
 * documentation for any purpose, without fee, and without a written agreement
 * is hereby granted, provided that the above copyright notice and this
 * paragraph and the following two paragraphs appear in all copies.
 *
 * IN NO EVENT SHALL THE UNIVERSITY OF CALIFORNIA BE LIABLE TO ANY PARTY FOR
 * DIRECT, INDIRECT, SPECIAL, INCIDENTAL, OR CONSEQUENTIAL DAMAGES, INCLUDING
 * LOST PROFITS, ARISING OUT OF THE USE OF THIS SOFTWARE AND ITS
 * DOCUMENTATION, EVEN IF THE UNIVERSITY OF CALIFORNIA HAS BEEN ADVISED OF THE
 * POSSIBILITY OF SUCH DAMAGE.
 *
 * THE UNIVERSITY OF CALIFORNIA SPECIFICALLY DISCLAIMS ANY WARRANTIES,
 * INCLUDING, BUT NOT LIMITED TO, THE IMPLIED WARRANTIES OF MERCHANTABILITY
 * AND FITNESS FOR A PARTICULAR PURPOSE.  THE SOFTWARE PROVIDED HEREUNDER IS
 * ON AN "AS IS" BASIS, AND THE UNIVERSITY OF CALIFORNIA HAS NO OBLIGATIONS TO
 * PROVIDE MAINTENANCE, SUPPORT, UPDATES, ENHANCEMENTS, OR MODIFICATIONS.
 */
typedef struct {
	const char *abbrev;
	int         offset;     /* seconds east of UTC, if zone is NULL */
	const char *zone;       /* IANA time zone name */
} TzAbbrev;

static const TzAbbrev tz_abbrevs[] = {
	{"EAT",     10800, NULL},
	{"SAST",     7200, NULL},
	{"WAT",      3600, NULL},
	{"ACT",    -18000, NULL},
	{"AKDT",   -28800, NULL},
	{"AKST",   -32400, NULL},
	{"ART",         0, "America/Argentina/Buenos_Aires"},
	{"ARST",        0, "America/Argentina/Buenos_Aires"},
	{"BOT",    -14400, NULL},
	{"BRA",    -10800, NULL},
	{"BRST",    -7200, NULL},
	{"BRT",    -10800, NULL},
	{"COT",    -18000, NULL},
	{"CDT",    -18000, NULL},
	{"CLST",   -10800, NULL},
	{"CLT",         0, "America/Santiago"},
	{"CST",    -21600, NULL},
	{"EDT",    -14400, NULL},
	{"EGST",        0, NULL},
	{"EGT",     -3600, NULL},
	{"EST",    -18000, NULL},
	{"FNT",     -7200, NULL},
	{"FNST",    -3600, NULL},
	{"GFT",    -10800, NULL},
	{"GYT",         0, "America/Guyana"},
	{"MDT",    -21600, NULL},
	{"MST",    -25200, NULL},
	{"NDT",     -9000, NULL},
	{"NFT",    -12600, NULL},
	{"NST",    -12600, NULL},
	{"PET",    -18000, NULL},
	{"PDT",    -25200, NULL},
	{"PMDT",    -7200, NULL},
	{"PMST",   -10800, NULL},
	{"PST",    -28800, NULL},
	{"PYST",   -10800, NULL},
	{"PYT",         0, "America/Asuncion"},
	{"UYST",    -7200, NULL},
	{"UYT",    -10800, NULL},
	{"VET",         0, "America/Caracas"},
	{"WGST",    -7200, NULL},
	{"WGT",    -10800, NULL},
	{"DAVT",        0, "Antarctica/Davis"},
	{"DDUT",    36000, NULL},
	{"MAWT",        0, "Antarctica/Mawson"},
	{"AFT",     16200, NULL},
	{"ALMT",    21600, NULL},
	{"ALMST",   25200, NULL},
	{"AMST",        0, "Asia/Yerevan"},
	{"AMT",    -14400, NULL},
	{"ANAST",       0, "Asia/Anadyr"},
	{"ANAT",        0, "Asia/Anadyr"},
	{"AZST",        0, "Asia/Baku"},
	{"AZT",         0, "Asia/Baku"},
	{"BDT",     21600, NULL},
	{"BNT",     28800, NULL},
	{"BORT",    28800, NULL},
	{"BTT",     21600, NULL},
	{"CCT",     28800, NULL},
	{"GEST",        0, "Asia/Tbilisi"},
	{"GET",         0, "Asia/Tbilisi"},
	{"HKT",     28800, NULL},
	{"ICT",     25200, NULL},
	{"IDT",     10800, NULL},
	{"IRKST",       0, "Asia/Irkutsk"},
	{"IRKT",        0, "Asia/Irkutsk"},
	{"IRT",     12600, NULL},
	{"IST",      7200, NULL},
	{"JAYT",    32400, NULL},
	{"JST",     32400, NULL},
	{"KDT",     36000, NULL},
	{"KGST",    21600, NULL},
	{"KGT",         0, "Asia/Bishkek"},
	{"KRAST",       0, "Asia/Krasnoyarsk"},
	{"KRAT",        0, "Asia/Krasnoyarsk"},
	{"KST",     32400, NULL},
	{"LKT",         0, "Asia/Colombo"},
	{"MAGST",       0, "Asia/Magadan"},
	{"MAGT",        0, "Asia/Magadan"},
	{"MMT",     23400, NULL},
	{"MYT",     28800, NULL},
	{"NOVST",       0, "Asia/Novosibirsk"},
	{"NOVT",        0, "Asia/Novosibirsk"},
	{"NPT",     20700, NULL},
	{"OMSST",       0, "Asia/Omsk"},
	{"OMST",        0, "Asia/Omsk"},
	{"PETST",       0, "Asia/Kamchatka"},
	{"PETT",        0, "Asia/Kamchatka"},
	{"PHT",     28800, NULL},
	{"PKT",     18000, NULL},
	{"PKST",    21600, NULL},
	{"SGT",         0, "Asia/Singapore"},
	{"TJT",     18000, NULL},
	{"TMT",         0, "Asia/Ashgabat"},
	{"ULAST",   32400, NULL},
	{"ULAT",        0, "Asia/Ulaanbaatar"},
	{"UZST",    21600, NULL},
	{"UZT",     18000, NULL},
	{"VLAST",       0, "Asia/Vladivostok"},
	{"VLAT",        0, "Asia/Vladivostok"},
	{"XJT",     21600, NULL},
	{"YAKST",       0, "Asia/Yakutsk"},
	{"YAKT",        0, "Asia/Yakutsk"},
	{"YEKST",   21600, NULL},
	{"YEKT",        0, "Asia/Yekaterinburg"},
	{"ADT",    -10800, NULL},
	{"AST",    -14400, NULL},
	{"AZOST",       0, NULL},
	{"AZOT",    -3600, NULL},
	{"FKST",        0, "Atlantic/Stanley"},
	{"FKT",         0, "Atlantic/Stanley"},
	{"ACSST",   37800, NULL},
	{"ACDT",    37800, NULL},
	{"ACST",    34200, NULL},
	{"ACWST",   31500, NULL},
	{"AESST",   39600, NULL},
	{"AEDT",    39600, NULL},
	{"AEST",    36000, NULL},
	{"AWSST",   32400, NULL},
	{"AWST",    28800, NULL},
	{"CADT",    37800, NULL},
	{"CAST",    34200, NULL},
	{"LHDT",        0, "Australia/Lord_Howe"},
	{"LHST",    37800, NULL},
	{"LIGT",    36000, NULL},
	{"NZT",     43200, NULL},
	{"SADT",    37800, NULL},
	{"WADT",    28800, NULL},
	{"WAST",    25200, NULL},
	{"WDT",     32400, NULL},
	{"GMT",         0, NULL},
	{"UCT",         0, NULL},
	{"UT",          0, NULL},
	{"UTC",         0, NULL},
	{"Z",           0, NULL},
	{"ZULU",        0, NULL},
	{"BST",      3600, NULL},
	{"BDST",     7200, NULL},
	{"CEST",     7200, NULL},
	{"CET",      3600, NULL},
	{"CETDST",   7200, NULL},
	{"EEST",    10800, NULL},
	{"EET",      7200, NULL},
	{"EETDST",  10800, NULL},
	{"FET",     10800, NULL},
	{"MEST",     7200, NULL},
	{"MESZ",     7200, NULL},
	{"MET",      3600, NULL},
	{"METDST",   7200, NULL},
	{"MEZ",      3600, NULL},
	{"MSD",     14400, NULL},
	{"MSK",         0, "Europe/Moscow"},
	{"VOLT",        0, "Europe/Volgograd"},
	{"WET",         0, NULL},
	{"WETDST",   3600, NULL},
	{"CXT",     25200, NULL},
	{"IOT",         0, "Indian/Chagos"},
	{"MUT",     14400, NULL},
	{"MUST",    18000, NULL},
	{"MVT",     18000, NULL},
	{"RET",     14400, NULL},
	{"SCT",     14400, NULL},
	{"TFT",     18000, NULL},
	{"CHADT",   49500, NULL},
	{"CHAST",   45900, NULL},
	{"CHUT",    36000, NULL},
	{"CKT",         0, "Pacific/Rarotonga"},
	{"EASST",       0, "Pacific/Easter"},
	{"EAST",        0, "Pacific/Easter"},
	{"FJST",    46800, NULL},
	{"FJT",     43200, NULL},
	{"GALT",   -21600, NULL},
	{"GAMT",   -32400, NULL},
	{"GILT",    43200, NULL},
	{"HST",    -36000, NULL},
	{"KOST",        0, "Pacific/Kosrae"},
	{"LINT",        0, "Pacific/Kiritimati"},
	{"MART",   -34200, NULL},
	{"MHT",     43200, NULL},
	{"MPT",     36000, NULL},
	{"NUT",         0, "Pacific/Niue"},
	{"NZDT",    46800, NULL},
	{"NZST",    43200, NULL},
	{"PGT",     36000, NULL},
	{"PONT",    39600, NULL},
	{"PWT",     32400, NULL},
	{"TAHT",   -36000, NULL},
	{"TKT",         0, "Pacific/Fakaofo"},
	{"TOT",     46800, NULL},
	{"TRUT",    36000, NULL},
	{"TVT",     43200, NULL},
	{"VUT",     39600, NULL},
	{"WAKT",    43200, NULL},
	{"WFT",     43200, NULL},
	{"YAPT",    36000, NULL},
};

/*
 * Abbreviations that PostgreSQL's alternative sets (India, Australia) give
 * another meaning and that the IANA database also writes with that meaning:
 * IST is Israel in Default but India for Asia/Kolkata.
 */
static const char *const ambiguous_abbrevs[] = {"IST"};

/* Days since 1970-01-01 of a proleptic Gregorian date */
static long
days_from_civil(long y, int m, int d)
{
	long     era;
	unsigned yoe, doy, doe;

	y -= m <= 2;
	era = (y >= 0 ? y : y - 399) / 400;
	yoe = (unsigned) (y - era * 400);
	doy = (unsigned) ((153 * (m + (m > 2 ? -3 : 9)) + 2) / 5 + d - 1);
	doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
	return era * 146097 + (long) doe - 719468;
}

/* struct tm read as UTC -> time_t (timegm is not portable) */
static time_t
tm_to_utc(const struct tm *tm)
{
	long days = days_from_civil(tm->tm_year + 1900L, tm->tm_mon + 1, tm->tm_mday);

	return (time_t) (days * 86400L + tm->tm_hour * 3600L + tm->tm_min * 60L + tm->tm_sec);
}

static time_t
tm_to_host_local(const struct tm *wall)
{
	struct tm tmp = *wall;

	tmp.tm_isdst = -1;
	return mktime(&tmp);
}

/* Wall time in an IANA zone -> time_t, by switching TZ for the call */
static bool
tm_in_zone(const struct tm *wall, const char *zone, time_t *out)
{
	const char *old = getenv("TZ");
	char        saved[256];
	bool        had_tz = old != NULL;
	time_t      t;

	if (had_tz)
		str_copy(saved, old, sizeof(saved));
	setenv("TZ", zone, 1);
	tzset();
	t = tm_to_host_local(wall);
	if (had_tz)
		setenv("TZ", saved, 1);
	else
		unsetenv("TZ");
	tzset();

	*out = t;
	return t != (time_t) -1;
}

/* "+03", "-0330", "+05:30" -> seconds east of UTC */
static bool
parse_offset(const char *s, int *offset)
{
	int sign, hh, mm = 0, digits = 0;

	if (*s != '+' && *s != '-')
		return false;
	sign = *s++ == '-' ? -1 : 1;
	while (isdigit((unsigned char) s[digits]))
		digits++;
	if (digits == 2 || digits == 4)
	{
		hh = (s[0] - '0') * 10 + (s[1] - '0');
		if (digits == 4)
			mm = (s[2] - '0') * 10 + (s[3] - '0');
		s += digits;
	}
	else
		return false;
	if (digits == 2 && s[0] == ':' && isdigit((unsigned char) s[1]) &&
		isdigit((unsigned char) s[2]))
	{
		mm = (s[1] - '0') * 10 + (s[2] - '0');
		s += 3;
	}
	if (*s != '\0' || hh > 15 || mm > 59)
		return false;
	*offset = sign * (hh * 3600 + mm * 60);
	return true;
}

BackupTimeStatus
parse_backup_time(const char *str, time_t *out, char *zone, size_t zone_size)
{
	struct tm   wall = {0};
	int         year, mon, mday, hour, min, sec, consumed = 0;
	char        zbuf[64];
	size_t      zlen = 0;
	const char *p;
	int         offset;

	if (zone != NULL && zone_size > 0)
		zone[0] = '\0';
	*out = 0;
	if (str == NULL)
		return BACKUP_TIME_INVALID;

	while (*str == ' ' || *str == '\t' || *str == '\'')
		str++;
	if (sscanf(str, "%4d-%2d-%2d %2d:%2d:%2d%n",
			   &year, &mon, &mday, &hour, &min, &sec, &consumed) != 6 ||
		mon < 1 || mon > 12 || mday < 1 || mday > 31 ||
		hour > 23 || min > 59 || sec > 60)
		return BACKUP_TIME_INVALID;

	wall.tm_year = year - 1900;
	wall.tm_mon = mon - 1;
	wall.tm_mday = mday;
	wall.tm_hour = hour;
	wall.tm_min = min;
	wall.tm_sec = sec;

	/* Zone text: after optional fraction and spaces, up to quote or end */
	p = str + consumed;
	if (*p == '.')
		while (isdigit((unsigned char) *++p))
			;
	while (*p == ' ')
		p++;
	while (p[zlen] != '\0' && p[zlen] != '\'' && p[zlen] != ' ' &&
		   p[zlen] != '\n' && p[zlen] != '\r' && zlen < sizeof(zbuf) - 1)
		zlen++;
	memcpy(zbuf, p, zlen);
	zbuf[zlen] = '\0';
	if (zone != NULL && zone_size > 0)
		str_copy(zone, zbuf, zone_size);

	if (zlen == 0)
	{
		*out = tm_to_host_local(&wall);
		return BACKUP_TIME_NO_ZONE;
	}

	if (strcmp(zbuf, "Z") == 0 || parse_offset(zbuf, &offset))
	{
		if (strcmp(zbuf, "Z") == 0)
			offset = 0;
		*out = tm_to_utc(&wall) - offset;
		return BACKUP_TIME_OK;
	}

	for (size_t i = 0; i < sizeof(tz_abbrevs) / sizeof(tz_abbrevs[0]); i++)
	{
		const TzAbbrev *a = &tz_abbrevs[i];

		if (strcmp(a->abbrev, zbuf) != 0)
			continue;
		if (a->zone != NULL)
		{
			if (!tm_in_zone(&wall, a->zone, out))
				break;
		}
		else
			*out = tm_to_utc(&wall) - a->offset;

		for (size_t j = 0; j < sizeof(ambiguous_abbrevs) / sizeof(ambiguous_abbrevs[0]); j++)
			if (strcmp(ambiguous_abbrevs[j], zbuf) == 0)
				return BACKUP_TIME_ZONE_AMBIGUOUS;
		return BACKUP_TIME_OK;
	}

	*out = tm_to_host_local(&wall);
	return BACKUP_TIME_ZONE_UNKNOWN;
}

void
warn_backup_time(BackupTimeStatus status, const char *backup_id,
				 const char *field, const char *source, const char *zone)
{
	switch (status)
	{
		case BACKUP_TIME_OK:
			break;
		case BACKUP_TIME_ZONE_AMBIGUOUS:
			for (size_t i = 0; i < sizeof(tz_abbrevs) / sizeof(tz_abbrevs[0]); i++)
				if (strcmp(tz_abbrevs[i].abbrev, zone) == 0 && tz_abbrevs[i].zone == NULL)
				{
					int off = tz_abbrevs[i].offset;

					log_warning("Backup %s: time zone \"%s\" in %s is ambiguous, %s taken as "
								"UTC%c%02d:%02d (PostgreSQL Default set)",
								backup_id, zone, source, field, off < 0 ? '-' : '+',
								abs(off) / 3600, (abs(off) % 3600) / 60);
					break;
				}
			break;
		case BACKUP_TIME_ZONE_UNKNOWN:
			log_warning("Backup %s: time zone \"%s\" in %s not recognized, %s taken as "
						"local time of this host", backup_id, zone, source, field);
			break;
		case BACKUP_TIME_NO_ZONE:
			log_warning("Backup %s: no time zone in %s, %s taken as local time of this host",
						backup_id, source, field);
			break;
		case BACKUP_TIME_INVALID:
			log_warning("Backup %s: cannot read %s in %s", backup_id, field, source);
			break;
	}
}

void
format_local_time(time_t t, bool with_offset, char *buf, size_t size)
{
	struct tm local;
	size_t    len;
	long      offset;

	if (t == 0 || localtime_r(&t, &local) == NULL)
	{
		snprintf(buf, size, "N/A");
		return;
	}
	len = strftime(buf, size, "%Y-%m-%d %H:%M:%S", &local);
	if (!with_offset || len == 0)
		return;

	offset = (long) (tm_to_utc(&local) - t);
	snprintf(buf + len, size - len, " %c%02ld:%02ld",
			 offset < 0 ? '-' : '+', labs(offset) / 3600, (labs(offset) % 3600) / 60);
}

void
format_local_date(time_t t, char *buf, size_t size)
{
	struct tm local;

	if (t == 0 || localtime_r(&t, &local) == NULL)
		snprintf(buf, size, "N/A");
	else
		strftime(buf, size, "%Y-%m-%d", &local);
}

void
host_time_zone_name(char *buf, size_t size)
{
	time_t    now = time(NULL);
	struct tm local;
	char      winter[16] = "", summer[16] = "";

	/* Names in effect this year (tzname[] also lists historic ones) */
	if (localtime_r(&now, &local) == NULL)
	{
		snprintf(buf, size, "unknown");
		return;
	}
	local.tm_mon = 0;
	local.tm_mday = 1;
	local.tm_hour = 12;
	local.tm_min = local.tm_sec = 0;
	local.tm_isdst = -1;
	if (mktime(&local) != (time_t) -1)
		strftime(winter, sizeof(winter), "%Z", &local);
	local.tm_mon = 6;
	local.tm_isdst = -1;
	if (mktime(&local) != (time_t) -1)
		strftime(summer, sizeof(summer), "%Z", &local);

	if (summer[0] == '\0' || strcmp(winter, summer) == 0)
		snprintf(buf, size, "%s", winter);
	else
		snprintf(buf, size, "%s/%s", winter, summer);
}
