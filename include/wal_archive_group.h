/*
 * wal_archive_group.h
 *
 * WAL archive of each (tool, instance) group of backups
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

#ifndef WAL_ARCHIVE_GROUP_H
#define WAL_ARCHIVE_GROUP_H

#include "types.h"
#include <stdbool.h>
#include <stddef.h>

/*
 * Backups of one tool and instance (pg_probackup instance, pgBackRest
 * stanza) share one WAL archive.  With an explicit --wal-archive there is a
 * single group holding every backup.
 */
typedef struct {
	bool            all_backups;      /* explicit --wal-archive: every backup */
	BackupTool      tool;
	char            instance_name[64];
	char           *archive_path;     /* NULL if no archive was found */
	WALArchiveInfo *wal_info;         /* NULL if not found or not scanned */
	bool            not_scanned;      /* tool's WAL archive format is not supported */
} WalArchiveGroup;

typedef struct {
	WalArchiveGroup *groups;
	int              count;
} WalArchiveGroups;

/* explicit_archive: --wal-archive or NULL; scan = false leaves archives unscanned */
WalArchiveGroups *wal_archive_groups_build(BackupInfo *backups,
										   const char *explicit_archive, bool scan);
WalArchiveGroup *wal_archive_group_for(WalArchiveGroups *groups, const BackupInfo *backup);
bool wal_archive_group_has(const WalArchiveGroup *group, const BackupInfo *backup);
/* Heading for output: "pg_probackup, instance node1", "pgBackRest, stanza main" */
void wal_archive_group_label(const WalArchiveGroup *group, char *buf, size_t size);
void wal_archive_groups_free(WalArchiveGroups *groups);

#endif /* WAL_ARCHIVE_GROUP_H */
