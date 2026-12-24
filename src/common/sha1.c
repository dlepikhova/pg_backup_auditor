/*
 * sha1.c
 *
 * Minimal self-contained SHA-1 implementation (FIPS 180-4 § 6.1).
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

#include "sha1.h"
#include <string.h>
#include <stdio.h>

#define ROL(x, n)  (((x) << (n)) | ((x) >> (32 - (n))))

static inline uint32_t
be32(const uint8_t *p)
{
	return ((uint32_t)p[0] << 24) | ((uint32_t)p[1] << 16) |
		   ((uint32_t)p[2] <<  8) |  (uint32_t)p[3];
}

static inline void
put_be32(uint8_t *p, uint32_t v)
{
	p[0] = (uint8_t)(v >> 24);
	p[1] = (uint8_t)(v >> 16);
	p[2] = (uint8_t)(v >>  8);
	p[3] = (uint8_t)(v);
}

static void
sha1_transform(SHA1Ctx *ctx, const uint8_t block[64])
{
	uint32_t w[80];
	uint32_t a, b, c, d, e, f, k, t;
	int      i;

	for (i = 0; i < 16; i++)
		w[i] = be32(block + i * 4);
	for (i = 16; i < 80; i++)
		w[i] = ROL(w[i-3] ^ w[i-8] ^ w[i-14] ^ w[i-16], 1);

	a = ctx->state[0];
	b = ctx->state[1];
	c = ctx->state[2];
	d = ctx->state[3];
	e = ctx->state[4];

	for (i = 0; i < 80; i++)
	{
		if (i < 20)
		{
			f = (b & c) | (~b & d);
			k = 0x5a827999;
		}
		else if (i < 40)
		{
			f = b ^ c ^ d;
			k = 0x6ed9eba1;
		}
		else if (i < 60)
		{
			f = (b & c) | (b & d) | (c & d);
			k = 0x8f1bbcdc;
		}
		else
		{
			f = b ^ c ^ d;
			k = 0xca62c1d6;
		}
		t = ROL(a, 5) + f + e + k + w[i];
		e = d;
		d = c;
		c = ROL(b, 30);
		b = a;
		a = t;
	}

	ctx->state[0] += a;
	ctx->state[1] += b;
	ctx->state[2] += c;
	ctx->state[3] += d;
	ctx->state[4] += e;
}

void
sha1_init(SHA1Ctx *ctx)
{
	ctx->state[0] = 0x67452301;
	ctx->state[1] = 0xefcdab89;
	ctx->state[2] = 0x98badcfe;
	ctx->state[3] = 0x10325476;
	ctx->state[4] = 0xc3d2e1f0;
	ctx->count   = 0;
	ctx->buf_len = 0;
}

void
sha1_update(SHA1Ctx *ctx, const void *data, size_t len)
{
	const uint8_t *p = (const uint8_t *)data;

	ctx->count += (uint64_t)len * 8;

	while (len > 0)
	{
		size_t room = 64 - ctx->buf_len;
		size_t copy = (len < room) ? len : room;

		memcpy(ctx->buf + ctx->buf_len, p, copy);
		ctx->buf_len += (uint32_t)copy;
		p   += copy;
		len -= copy;

		if (ctx->buf_len == 64)
		{
			sha1_transform(ctx, ctx->buf);
			ctx->buf_len = 0;
		}
	}
}

void
sha1_final(SHA1Ctx *ctx, uint8_t digest[SHA1_DIGEST_LENGTH])
{
	uint32_t used = ctx->buf_len;
	int      i;

	/* 0x80, zero padding to 56 bytes (mod 64), 64-bit big-endian bit count */
	ctx->buf[used++] = 0x80;
	if (used > 56)
	{
		memset(ctx->buf + used, 0, 64 - used);
		sha1_transform(ctx, ctx->buf);
		used = 0;
	}
	memset(ctx->buf + used, 0, 56 - used);
	put_be32(ctx->buf + 56, (uint32_t)(ctx->count >> 32));
	put_be32(ctx->buf + 60, (uint32_t)ctx->count);
	sha1_transform(ctx, ctx->buf);

	for (i = 0; i < 5; i++)
		put_be32(digest + i * 4, ctx->state[i]);
}

bool
sha1_file_range(const char *path, off_t offset, int64_t length,
				uint8_t digest[SHA1_DIGEST_LENGTH])
{
	FILE    *fp;
	SHA1Ctx  ctx;
	uint8_t  buf[65536];
	size_t   n;
	bool     ok;

	fp = fopen(path, "rb");
	if (fp == NULL)
		return false;
	if (offset > 0 && fseeko(fp, offset, SEEK_SET) != 0)
	{
		fclose(fp);
		return false;
	}

	sha1_init(&ctx);
	for (;;)
	{
		size_t want = sizeof(buf);

		if (length >= 0 && (uint64_t) length < want)
			want = (size_t) length;
		if (want == 0)
			break;
		n = fread(buf, 1, want, fp);
		if (n == 0)
			break;
		sha1_update(&ctx, buf, n);
		if (length >= 0)
			length -= (int64_t) n;
	}

	/* short read of a requested range is an error too */
	ok = !ferror(fp) && length <= 0;
	fclose(fp);
	if (ok)
		sha1_final(&ctx, digest);
	return ok;
}

void
sha1_to_hex(const uint8_t digest[SHA1_DIGEST_LENGTH],
			char hex[SHA1_HEX_LENGTH + 1])
{
	static const char hextab[] = "0123456789abcdef";
	int i;

	for (i = 0; i < SHA1_DIGEST_LENGTH; i++)
	{
		hex[i * 2]     = hextab[digest[i] >> 4];
		hex[i * 2 + 1] = hextab[digest[i] & 0x0f];
	}
	hex[SHA1_HEX_LENGTH] = '\0';
}
