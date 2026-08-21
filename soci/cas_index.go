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

package soci

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/awslabs/soci-snapshotter/cas"
	"github.com/awslabs/soci-snapshotter/soci/store"
	"github.com/awslabs/soci-snapshotter/ztoc/compression"
	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
)

// SCAFFOLD. Build-side of the CDC CAS overlay. This runs an additional FastCDC
// pass over the *uncompressed* layer and pushes a standalone CAS index blob
// (cas.CASIndexMediaType) referencing the ztoc it rides alongside. It is gated
// behind the --cas build flag; when off, nothing here executes and the output
// is byte-identical to stock SOCI.
//
// This is intentionally a second decompression pass rather than being fused
// into the ztoc builder (which decompresses in C). Fusing would be faster but
// would couple the optional feature to the ztoc build path; per the design,
// build-time cost is the acceptable sacrifice.

// IndexAnnotationCASLayerDigest links a CAS index blob to its layer.
const IndexAnnotationCASLayerDigest = "com.amazon.soci.cas-layer-digest"

// IndexAnnotationCASZtocDigest links a CAS index blob to its ztoc.
const IndexAnnotationCASZtocDigest = "com.amazon.soci.cas-ztoc-digest"

// buildAndPushCASIndex decompresses the layer at compressedPath, runs FastCDC,
// and pushes a CAS index blob. It is a no-op returning (nil, nil) for
// compression algorithms it can't decompress in-process.
func (b *IndexBuilder) buildAndPushCASIndex(ctx context.Context, layerDigest, ztocDigest digest.Digest, compressionAlgo, compressedPath string) (*ocispec.Descriptor, error) {
	// Decompress the whole layer to a temp file so we have a ReaderAt for
	// chunk hashing (FastCDC decides a boundary, then we hash [off, off+len)).
	uncompressed, size, err := decompressToTemp(compressionAlgo, compressedPath)
	if err != nil {
		return nil, err
	}
	if uncompressed == nil {
		// unsupported algo for the scaffold; skip silently.
		return nil, nil
	}
	defer os.Remove(uncompressed.Name())
	defer uncompressed.Close()

	entries, err := cas.BuildIndexFromReaderAt(uncompressed, size)
	if err != nil {
		return nil, fmt.Errorf("cas: build index: %w", err)
	}

	layerArr, err := digestToArray(layerDigest)
	if err != nil {
		return nil, err
	}
	ztocArr, err := digestToArray(ztocDigest)
	if err != nil {
		return nil, err
	}

	var buf bytes.Buffer
	if err := cas.WriteIndex(&buf, layerArr, ztocArr, entries); err != nil {
		return nil, err
	}

	blob := buf.Bytes()
	desc := ocispec.Descriptor{
		MediaType:    cas.CASIndexMediaType,
		ArtifactType: cas.CASIndexMediaType,
		Digest:       digest.FromBytes(blob),
		Size:         int64(len(blob)),
		Annotations: map[string]string{
			IndexAnnotationCASLayerDigest: layerDigest.String(),
			IndexAnnotationCASZtocDigest:  ztocDigest.String(),
		},
	}
	if err := b.blobStore.Push(ctx, desc, bytes.NewReader(blob)); err != nil && !store.IsErrAlreadyExists(err) {
		return nil, fmt.Errorf("cas: push index: %w", err)
	}

	entry := &ArtifactEntry{
		Size:           desc.Size,
		Digest:         desc.Digest.String(),
		OriginalDigest: layerDigest.String(),
		Type:           ArtifactEntryTypeLayer,
		Location:       layerDigest.String(),
		MediaType:      cas.CASIndexMediaType,
		CreatedAt:      time.Now(),
	}
	if err := b.config.artifactsDb.WriteArtifactEntry(entry); err != nil {
		return nil, err
	}

	b.casMu.Lock()
	b.casDescs = append(b.casDescs, desc)
	b.casMu.Unlock()

	fmt.Printf("layer %s -> cas index %s (%d chunks)\n", layerDigest, desc.Digest, len(entries))
	return &desc, nil
}

// decompressToTemp writes the decompressed layer to a temp file and returns it
// seeked to 0 along with its size. Returns (nil, 0, nil) for algorithms this
// scaffold does not decompress.
func decompressToTemp(compressionAlgo, compressedPath string) (*os.File, int64, error) {
	in, err := os.Open(compressedPath)
	if err != nil {
		return nil, 0, err
	}
	defer in.Close()

	var src io.Reader
	switch compressionAlgo {
	case compression.Gzip:
		gz, err := gzip.NewReader(in)
		if err != nil {
			return nil, 0, err
		}
		defer gz.Close()
		src = gz
	case compression.Uncompressed, compression.Unknown:
		src = in
	default:
		return nil, 0, nil
	}

	out, err := os.CreateTemp("", "cas-uncompressed.*")
	if err != nil {
		return nil, 0, err
	}
	n, err := io.Copy(out, src)
	if err != nil {
		out.Close()
		os.Remove(out.Name())
		return nil, 0, err
	}
	if _, err := out.Seek(0, io.SeekStart); err != nil {
		out.Close()
		os.Remove(out.Name())
		return nil, 0, err
	}
	return out, n, nil
}

// digestToArray converts a sha256 digest (algo:hex) into a fixed [32]byte.
func digestToArray(d digest.Digest) ([32]byte, error) {
	var a [32]byte
	if d.Algorithm() != digest.SHA256 {
		return a, fmt.Errorf("cas: unsupported digest algorithm %s", d.Algorithm())
	}
	b, err := hex.DecodeString(d.Encoded())
	if err != nil {
		return a, err
	}
	if len(b) != 32 {
		return a, fmt.Errorf("cas: unexpected digest length %d", len(b))
	}
	copy(a[:], b)
	return a, nil
}
