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

package compression

// #cgo CFLAGS: -I${SRCDIR}/
// #include "gzip_blocks.h"
// #include <stdlib.h>
import "C"

import (
	"errors"
	"fmt"
	"unsafe"
)

// BlockBoundary is one deflate block boundary of a gzip layer: the block
// starting at uncompressed offset Out begins at compressed byte In, with
// Bits (0-7) of it living in byte In-1. It is a zinfo checkpoint without the
// 32 KiB window; the content-addressed chunk cache supplies the window from
// resident chunks at runtime, which is what lets it fetch and inflate a
// single block instead of a whole span.
type BlockBoundary struct {
	In   Offset
	Out  Offset
	Bits uint8
}

// ErrMultiMemberGzip is returned by GzipBlockBoundaries for files made of
// several concatenated gzip members. Raw inflate cannot resume across a
// member boundary, so such layers keep span-granular access only.
var ErrMultiMemberGzip = errors.New("gzip: multiple members; block access unsupported")

// GzipBlockBoundaries scans a gzip file and returns every deflate block
// boundary in stream order.
func GzipBlockBoundaries(path string) ([]BlockBoundary, error) {
	cstr := C.CString(path)
	defer C.free(unsafe.Pointer(cstr))
	var arr *C.struct_gzip_block_boundary
	var n C.int
	ret := C.gzip_block_boundaries(cstr, &arr, &n)
	if ret == C.GZIP_BLOCKS_MULTI_MEMBER {
		return nil, ErrMultiMemberGzip
	}
	if ret < 0 {
		return nil, fmt.Errorf("gzip block scan failed: zlib error %d", int(ret))
	}
	defer C.free(unsafe.Pointer(arr))
	out := make([]BlockBoundary, int(n))
	cs := unsafe.Slice(arr, int(n))
	for i := range cs {
		out[i] = BlockBoundary{In: Offset(cs[i].in), Out: Offset(cs[i].out), Bits: uint8(cs[i].bits)}
	}
	return out, nil
}

// InflateWithDictionary raw-inflates comp, which must start at a block
// boundary with the given Bits (if non-zero, comp[0] is the partial byte
// In-1), using dict (the uncompressed bytes preceding the block, at most
// 32 KiB, may be shorter or nil at the start of a stream) as the LZ77 window,
// and returns exactly outLen bytes.
func InflateWithDictionary(comp []byte, bits uint8, dict []byte, outLen int) ([]byte, error) {
	if outLen <= 0 {
		return []byte{}, nil
	}
	if len(comp) == 0 {
		return nil, errors.New("gzip: empty compressed input")
	}
	if len(dict) > 32768 {
		dict = dict[len(dict)-32768:]
	}
	out := make([]byte, outLen)
	var dictPtr unsafe.Pointer
	if len(dict) > 0 {
		dictPtr = unsafe.Pointer(&dict[0])
	}
	ret := C.inflate_with_dictionary(
		unsafe.Pointer(&comp[0]), C.int64_t(len(comp)), C.int(bits),
		dictPtr, C.int(len(dict)),
		unsafe.Pointer(&out[0]), C.int64_t(outLen),
	)
	if int64(ret) != int64(outLen) {
		return nil, fmt.Errorf("gzip: block inflate produced %d of %d bytes (zlib %d)", int64(ret), outLen, int64(ret))
	}
	return out, nil
}
