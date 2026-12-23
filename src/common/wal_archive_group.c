/*
 * wal_archive_group.c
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

#define _POSIX_C_SOURCE 200809L

#include "pg_backup_auditor.h"
#include "wal_archive_group.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

bool
wal_archive_group_has(const WalArchiveGroup *group, const BackupInfo *backup)
{
	return group->all_backups ||
		   (group->tool == backup->tool &&
			strcmp(group->instance_name, backup->instance_name) == 0);
}

WalArchiveGroup *
wal_archive_group_for(WalArchiveGroups *groups, const BackupInfo *backup)
{
	if (groups == NULL)
		return NULL;
	for (int i = 0; i < groups->count; i++)
		if (wal_archive_group_has(&groups->groups[i], backup))
			return &groups->groups[i];
	return NULL;
}

static void
scan_group(WalArchiveGroup *group)
{
	if (group->archive_path == NULL || !is_directory(group->archive_path))
	{
		group->state = WAL_ARCHIVE_NOT_FOUND;
		return;
	}
	log_info("WAL archive: %s", group->archive_path);
	group->wal_info = scan_wal_archive(group->archive_path);
	if (group->wal_info == NULL)
	{
		group->state = WAL_ARCHIVE_UNREADABLE;
		return;
	}
	group->state = WAL_ARCHIVE_FOUND;
	log_info("Found %d WAL segments in archive", group->wal_info->segment_count);
}

bool
wal_archive_group_missing(const WalArchiveGroup *group)
{
	return group->state == WAL_ARCHIVE_NOT_FOUND ||
		   group->state == WAL_ARCHIVE_UNREADABLE;
}

void
wal_archive_group_problem(const WalArchiveGroup *group, char *buf, size_t size)
{
	if (group->archive_path == NULL)
		snprintf(buf, size, "WAL archive not found (location unknown, use --wal-archive)");
	else if (group->state == WAL_ARCHIVE_UNREADABLE)
		snprintf(buf, size, "WAL archive cannot be read: %s", group->archive_path);
	else
		snprintf(buf, size, "WAL archive not found: %s", group->archive_path);
}

/*
 * Archive of the group, needed only by archive-mode backups: its location
 * from the first one with LSN info.  Returns whether an archive is expected:
 * pg_probackup keeps it in the catalog (wal/<instance>; location unknown for
 * a backup outside the catalog), pg_basebackup only if a directory was found
 * next to the backup.  A group of stream backups has none unless
 * --wal-archive is given.
 */
static bool
find_group_archive(WalArchiveGroup *group, BackupInfo *backups)
{
	bool expected = false;

	for (BackupInfo *b = backups; b != NULL; b = b->next)
	{
		BackupAdapter *adapter;

		if (!wal_archive_group_has(group, b) || b->wal_stream || b->start_lsn == 0)
			continue;
		if (b->tool == BACKUP_TOOL_PG_PROBACKUP)
			expected = true;
		adapter = get_adapter_for_tool(b->tool);
		if (adapter == NULL || adapter->get_wal_archive_path == NULL)
			continue;
		group->archive_path = adapter->get_wal_archive_path(b->backup_path,
															b->instance_name);
		if (group->archive_path != NULL)
			return true;
	}
	return expected;
}

WalArchiveGroups *
wal_archive_groups_build(BackupInfo *backups, const char *explicit_archive, bool scan)
{
	WalArchiveGroups *groups = calloc(1, sizeof(*groups));
	int               capacity = 0;

	if (groups == NULL)
		return NULL;

	if (explicit_archive != NULL)
	{
		groups->groups = calloc(1, sizeof(WalArchiveGroup));
		if (groups->groups == NULL)
		{
			free(groups);
			return NULL;
		}
		groups->count = 1;
		groups->groups[0].all_backups = true;
		groups->groups[0].archive_path = strdup(explicit_archive);
		if (scan)
			scan_group(&groups->groups[0]);
		return groups;
	}

	for (BackupInfo *b = backups; b != NULL; b = b->next)
	{
		WalArchiveGroup *g;

		if (wal_archive_group_for(groups, b) != NULL)
			continue;

		if (groups->count == capacity)
		{
			int              new_cap = capacity == 0 ? 4 : capacity * 2;
			WalArchiveGroup *grown = realloc(groups->groups,
											 (size_t) new_cap * sizeof(*grown));

			if (grown == NULL)
				break;
			groups->groups = grown;
			capacity = new_cap;
		}

		g = &groups->groups[groups->count++];
		memset(g, 0, sizeof(*g));
		g->tool = b->tool;
		str_copy(g->instance_name, b->instance_name, sizeof(g->instance_name));

		/* pgBackRest keeps WAL in hash-suffixed, compressed files */
		if (g->tool == BACKUP_TOOL_PGBACKREST)
		{
			g->not_scanned = true;
			continue;
		}

		if (find_group_archive(g, backups) && scan)
			scan_group(g);
	}

	return groups;
}

void
wal_archive_group_label(const WalArchiveGroup *group, char *buf, size_t size)
{
	const char *tool = backup_tool_to_string(group->tool);

	if (group->all_backups)
		snprintf(buf, size, "all backups (--wal-archive)");
	else if (group->instance_name[0] == '\0')
		snprintf(buf, size, "%s", tool);
	else if (group->tool == BACKUP_TOOL_PGBACKREST)
		snprintf(buf, size, "%s, stanza %s", tool, group->instance_name);
	else
		snprintf(buf, size, "%s, instance %s", tool, group->instance_name);
}

void
wal_archive_groups_free(WalArchiveGroups *groups)
{
	if (groups == NULL)
		return;
	for (int i = 0; i < groups->count; i++)
	{
		if (groups->groups[i].wal_info != NULL)
			free_wal_archive_info(groups->groups[i].wal_info);
		free(groups->groups[i].archive_path);
	}
	free(groups->groups);
	free(groups);
}
