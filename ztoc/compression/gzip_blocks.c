/*
   Copyright The Soci Snapshotter Authors.

   Licensed under the Apache License, Version 2.0 (the "License");
   you may not use this file except in compliance with the License.
   You may obtain a copy of the License at

       http://www.apache.org/licenses/LICENSE-2.0

   Unless required by applicable law or agreed to in writing, software
   distributed under the License is distributed on an "AS IS" BASIS,
   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
   See the License for the specific language governing permissions and
   limitations under the License.
*/

/* Block-granular access to gzip streams for the content-addressed chunk
   cache. The scan is the same Z_BLOCK inflate loop as gzip_zinfo.c, recording
   every block boundary instead of one per span; the inflate primes the bit
   position and installs a caller-supplied window exactly like
   extract_data_from_buffer does with a checkpoint's stored window. */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <zlib.h>
#include "gzip_blocks.h"

#define BLK_WINSIZE 32768U
#define BLK_CHUNK 16384

int gzip_block_boundaries(const char* path, struct gzip_block_boundary** out, int* n) {
    FILE* in = fopen(path, "rb");
    if (in == NULL)
        return Z_ERRNO;
    z_stream strm;
    memset(&strm, 0, sizeof(strm));
    int ret = inflateInit2(&strm, 47);
    if (ret != Z_OK) {
        fclose(in);
        return ret;
    }
    unsigned char input[BLK_CHUNK];
    unsigned char window[BLK_WINSIZE];
    int64_t totin = 0, totout = 0;
    int have = 0, cap = 1024;
    struct gzip_block_boundary* list = malloc(sizeof(*list) * cap);
    if (list == NULL) {
        ret = Z_MEM_ERROR;
        goto done;
    }
    strm.avail_out = 0;
    do {
        strm.avail_in = fread(input, 1, BLK_CHUNK, in);
        if (ferror(in)) {
            ret = Z_ERRNO;
            goto done;
        }
        if (strm.avail_in == 0) {
            ret = Z_DATA_ERROR;
            goto done;
        }
        strm.next_in = input;
        do {
            if (strm.avail_out == 0) {
                strm.avail_out = BLK_WINSIZE;
                strm.next_out = window;
            }
            totin += strm.avail_in;
            totout += strm.avail_out;
            ret = inflate(&strm, Z_BLOCK);
            totin -= strm.avail_in;
            totout -= strm.avail_out;
            if (ret == Z_NEED_DICT)
                ret = Z_DATA_ERROR;
            if (ret == Z_MEM_ERROR || ret == Z_DATA_ERROR)
                goto done;
            if (ret == Z_STREAM_END) {
                if (strm.avail_in > 0 || ungetc(getc(in), in) != EOF) {
                    ret = GZIP_BLOCKS_MULTI_MEMBER;
                    goto done;
                }
                break;
            }
            if ((strm.data_type & 128) && !(strm.data_type & 64)) {
                if (have == cap) {
                    cap *= 2;
                    struct gzip_block_boundary* grown = realloc(list, sizeof(*list) * cap);
                    if (grown == NULL) {
                        ret = Z_MEM_ERROR;
                        goto done;
                    }
                    list = grown;
                }
                list[have].in = totin;
                list[have].out = totout;
                list[have].bits = (uint8_t)(strm.data_type & 7);
                have++;
            }
        } while (strm.avail_in != 0);
    } while (ret != Z_STREAM_END);
    ret = Z_OK;
done:
    (void)inflateEnd(&strm);
    fclose(in);
    if (ret != Z_OK) {
        free(list);
        *out = NULL;
        *n = 0;
        return ret;
    }
    *out = list;
    *n = have;
    return have;
}

int64_t inflate_with_dictionary(const void* comp, int64_t complen, int bits,
                                const void* dict, int dictlen,
                                void* out, int64_t outlen) {
    if (complen <= 0 || outlen <= 0)
        return 0;
    z_stream strm;
    memset(&strm, 0, sizeof(strm));
    int ret = inflateInit2(&strm, -15); /* raw deflate */
    if (ret != Z_OK)
        return ret;
    const unsigned char* data = comp;
    int64_t remaining = complen;
    if (bits) {
        int byte_val = data[0];
        (void)inflatePrime(&strm, bits, byte_val >> (8 - bits));
        data++;
        remaining--;
    }
    if (dictlen > 0)
        (void)inflateSetDictionary(&strm, dict, (unsigned)dictlen);
    strm.next_out = out;
    strm.avail_out = (unsigned)outlen;
    int64_t produced = 0;
    while (strm.avail_out != 0) {
        if (strm.avail_in == 0) {
            if (remaining <= 0) {
                ret = Z_BUF_ERROR;
                break;
            }
            unsigned take = remaining > BLK_CHUNK ? BLK_CHUNK : (unsigned)remaining;
            strm.next_in = (unsigned char*)data;
            strm.avail_in = take;
            data += take;
            remaining -= take;
        }
        ret = inflate(&strm, Z_NO_FLUSH);
        if (ret == Z_NEED_DICT)
            ret = Z_DATA_ERROR;
        if (ret == Z_MEM_ERROR || ret == Z_DATA_ERROR)
            break;
        if (ret == Z_STREAM_END)
            break;
    }
    produced = outlen - strm.avail_out;
    (void)inflateEnd(&strm);
    if (produced == outlen)
        return produced;
    if (ret < 0)
        return ret;
    return Z_BUF_ERROR;
}
