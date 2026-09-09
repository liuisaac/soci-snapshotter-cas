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

#ifndef GZIP_BLOCKS_H
#define GZIP_BLOCKS_H

#include <stdint.h>

/* One deflate block boundary of a gzip stream, in the same terms as a zinfo
   checkpoint but without the 32 KiB window: `in` is the offset of the first
   full compressed byte of the block, `bits` the number of bits (1-7) of the
   block that live in byte `in - 1` (0 if byte aligned), `out` the
   uncompressed offset at which the block starts. */
struct gzip_block_boundary {
    int64_t in;
    int64_t out;
    uint8_t bits;
};

/* Scans a gzip file and returns every deflate block boundary (the very first
   block, at the end of the gzip header, included). The array is malloc'd and
   owned by the caller. Returns the number of boundaries, or a negative zlib
   error code. If the file holds more than one gzip member, returns
   GZIP_BLOCKS_MULTI_MEMBER: raw inflate cannot be resumed across a member
   boundary, so callers must not use block-granular access on such files. */
#define GZIP_BLOCKS_MULTI_MEMBER (-100)
int gzip_block_boundaries(const char* path, struct gzip_block_boundary** out, int* n);

/* Raw-inflates `complen` bytes starting at a block boundary described by
   `bits` (see above; if non-zero, the first byte of `comp` is the partial byte
   `in - 1`), using `dict` (the `dictlen` uncompressed bytes preceding the
   block; up to 32 KiB) as the LZ77 window, and writes exactly `outlen`
   uncompressed bytes to `out`. Returns the number of bytes produced, or a
   negative zlib error code. */
int64_t inflate_with_dictionary(const void* comp, int64_t complen, int bits,
                                const void* dict, int dictlen,
                                void* out, int64_t outlen);

#endif /* GZIP_BLOCKS_H */
