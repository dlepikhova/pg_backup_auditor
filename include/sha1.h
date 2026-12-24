/*
 * sha1.h
 *
 * Minimal self-contained SHA-1 implementation (FIPS 180-4).
 * No external dependencies.  Used to check pgBackRest file checksums.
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

#ifndef SHA1_H
#define SHA1_H

#include <stddef.h>
#include <stdint.h>
#include <stdbool.h>
#include <sys/types.h>

#define SHA1_DIGEST_LENGTH  20
#define SHA1_HEX_LENGTH     40   /* 20 bytes × 2 hex digits, no NUL */

typedef struct {
	uint32_t state[5];
	uint64_t count;         /* total bits processed */
	uint8_t  buf[64];       /* partial block buffer */
	uint32_t buf_len;       /* bytes used in buf */
} SHA1Ctx;

void sha1_init(SHA1Ctx *ctx);
void sha1_update(SHA1Ctx *ctx, const void *data, size_t len);
void sha1_final(SHA1Ctx *ctx, uint8_t digest[SHA1_DIGEST_LENGTH]);

/*
 * sha1_file_range — hash length bytes of a file starting at offset, or the
 *                   rest of the file if length is negative; returns false on
 *                   I/O error or if the file is shorter than requested.
 * sha1_to_hex     — raw digest to a 41-byte NUL-terminated lowercase string.
 */
bool sha1_file_range(const char *path, off_t offset, int64_t length,
					 uint8_t digest[SHA1_DIGEST_LENGTH]);
void sha1_to_hex(const uint8_t digest[SHA1_DIGEST_LENGTH],
				 char hex[SHA1_HEX_LENGTH + 1]);

#endif /* SHA1_H */
