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
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/awslabs/soci-snapshotter/cas"
	"github.com/awslabs/soci-snapshotter/soci/store"
	"github.com/awslabs/soci-snapshotter/ztoc/compression"
	"github.com/containerd/errdefs"
	"github.com/containerd/log"
	"github.com/klauspost/compress/zstd"
	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
)

const (
	// SociChunkIndexMediaType is the media type of a chunk index: a sibling
	// artifact to the zTOC that maps a layer's regular-file payloads to
	// content-addressed chunks (see docs/design-docs/chunk-cache). It is not
	// application/octet-stream, so snapshotters that predate it ignore it.
	SociChunkIndexMediaType = "application/vnd.amazon.soci.chunk-index.v1+bin"
	// IndexAnnotationZtocDigest, on a chunk index descriptor, is the digest of
	// the zTOC whose offsets the chunk index is expressed in.
	IndexAnnotationZtocDigest = "com.amazon.soci.ztoc-digest"
	// IndexAnnotationChunkProfile, on a chunk index descriptor, describes the
	// chunking parameters used to build it.
	IndexAnnotationChunkProfile = "com.amazon.soci.chunk-profile"
)

// WithChunkIndex makes the builder emit a chunk index artifact next to every
// zTOC it builds (or reuses), enabling the content-addressed chunk cache for
// the image.
func WithChunkIndex(enabled bool) BuilderOption {
	return func(c *builderConfig) error {
		c.chunkIndex = enabled
		return nil
	}
}

// uncompressedTarReader returns a reader of the uncompressed tar for a layer
// file of the given compression algorithm.
func uncompressedTarReader(f *os.File, algo string) (io.Reader, error) {
	switch algo {
	case compression.Gzip:
		return gzip.NewReader(f)
	case compression.Zstd:
		return zstd.NewReader(f)
	case compression.Uncompressed:
		return f, nil
	default:
		return nil, fmt.Errorf("chunk index: unsupported compression %q", algo)
	}
}

// buildChunkIndex chunks the layer at layerFile and pushes the resulting
// index to the blob store, bound to layerDesc and ztocDesc.
func (b *IndexBuilder) buildChunkIndex(ctx context.Context, layerDesc, ztocDesc ocispec.Descriptor, compressionAlgo, layerFile string) (*ocispec.Descriptor, error) {
	f, err := os.Open(layerFile)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	r, err := uncompressedTarReader(f, compressionAlgo)
	if err != nil {
		return nil, err
	}
	opts := cas.DefaultBuildOptions()
	opts.LayerDigest = layerDesc.Digest
	opts.ZtocDigest = ztocDesc.Digest
	opts.CompressedSize = uint64(layerDesc.Size)
	switch compressionAlgo {
	case compression.Gzip:
		// Every deflate block boundary, so the runtime can fetch one block
		// instead of one span. Multi-member gzip (rare; some pigz modes)
		// gets no block table and keeps span-granular fetches.
		bbs, err := compression.GzipBlockBoundaries(layerFile)
		if err != nil && !errors.Is(err, compression.ErrMultiMemberGzip) {
			return nil, fmt.Errorf("chunk index: block scan: %w", err)
		}
		if err == nil {
			opts.Blocks = make([]cas.Block, len(bbs))
			for i, b := range bbs {
				opts.Blocks[i] = cas.Block{In: uint64(b.In), Out: uint64(b.Out), Bits: b.Bits}
			}
		} else {
			log.G(ctx).WithField("layer", layerDesc.Digest).Info("multi-member gzip layer: chunk index without block table")
		}
	case compression.Uncompressed:
		opts.LayerUncompressed = true
	}
	start := time.Now()
	m, err := cas.BuildFromTar(r, opts)
	if err != nil {
		return nil, fmt.Errorf("chunk index: build: %w", err)
	}
	raw, err := cas.Marshal(m, true)
	if err != nil {
		return nil, fmt.Errorf("chunk index: marshal: %w", err)
	}
	desc := ocispec.Descriptor{
		MediaType: SociChunkIndexMediaType,
		Digest:    digest.FromBytes(raw),
		Size:      int64(len(raw)),
		Annotations: map[string]string{
			IndexAnnotationImageLayerDigest: layerDesc.Digest.String(),
			IndexAnnotationZtocDigest:       ztocDesc.Digest.String(),
			IndexAnnotationChunkProfile:     m.Profile,
		},
	}
	if err := b.blobStore.Push(ctx, desc, bytes.NewReader(raw)); err != nil && !store.IsErrAlreadyExists(err) {
		return nil, fmt.Errorf("chunk index: push: %w", err)
	}
	if b.config.artifactsDb != nil {
		entry := &ArtifactEntry{
			Size:           desc.Size,
			Digest:         desc.Digest.String(),
			OriginalDigest: layerDesc.Digest.String(),
			Type:           ArtifactEntryTypeChunkIndex,
			// Location records the zTOC the index is bound to so it can be
			// reused only with that zTOC.
			Location:  ztocDesc.Digest.String(),
			MediaType: SociChunkIndexMediaType,
			CreatedAt: time.Now(),
			SpanSize:  b.config.spanSize,
		}
		if err := b.config.artifactsDb.WriteArtifactEntry(entry); err != nil {
			return nil, err
		}
	}
	log.G(ctx).WithFields(map[string]interface{}{
		"layer":    layerDesc.Digest,
		"chunks":   len(m.Chunks),
		"segments": len(m.Segments),
		"blocks":   len(m.Blocks),
		"payload":  m.PayloadBytes,
		"meta":     len(m.Meta),
		"size":     len(raw),
		"took":     time.Since(start),
	}).Debug("built chunk index")
	fmt.Printf("layer %s -> chunk index %s (%d chunks, %d blocks, %d bytes)\n", layerDesc.Digest, desc.Digest, len(m.Chunks), len(m.Blocks), len(raw))
	return &desc, nil
}

// getExistingChunkIndex returns a chunk index descriptor already built for
// the layer and bound to ztocDesc, if the artifacts DB and blob store still
// have one.
func (b *IndexBuilder) getExistingChunkIndex(ctx context.Context, layerDesc, ztocDesc ocispec.Descriptor) *ocispec.Descriptor {
	if b.config.forceRecreateZtocs || b.config.artifactsDb == nil {
		return nil
	}
	var found *ocispec.Descriptor
	b.config.artifactsDb.Walk(func(ae *ArtifactEntry) error {
		if ae.Type == ArtifactEntryTypeChunkIndex &&
			ae.OriginalDigest == layerDesc.Digest.String() &&
			ae.Location == ztocDesc.Digest.String() {
			found = &ocispec.Descriptor{
				MediaType: SociChunkIndexMediaType,
				Digest:    digest.Digest(ae.Digest),
				Size:      ae.Size,
			}
			return errors.New("found")
		}
		return nil
	})
	if found == nil {
		return nil
	}
	rc, err := b.blobStore.Fetch(ctx, *found)
	if err != nil {
		if !errors.Is(err, errdefs.ErrNotFound) {
			log.G(ctx).WithError(err).Debug("could not fetch existing chunk index; rebuilding")
		}
		return nil
	}
	defer rc.Close()
	head := make([]byte, 192)
	if _, err := io.ReadFull(rc, head); err != nil {
		return nil
	}
	h, err := cas.ParseHeader(head)
	if err != nil || h.LayerDigest != layerDesc.Digest || h.ZtocDigest != ztocDesc.Digest {
		return nil
	}
	found.Annotations = map[string]string{
		IndexAnnotationImageLayerDigest: layerDesc.Digest.String(),
		IndexAnnotationZtocDigest:       ztocDesc.Digest.String(),
		IndexAnnotationChunkProfile:     h.Profile,
	}
	return found
}

// ensureChunkIndex builds or reuses the chunk index for a layer whose zTOC
// is ztocDesc. layerFile may be empty, in which case the layer is copied out
// of the content store only if a build is actually needed.
func (b *IndexBuilder) ensureChunkIndex(ctx context.Context, layerDesc, ztocDesc ocispec.Descriptor, compressionAlgo, layerFile string) error {
	if !b.config.chunkIndex {
		return nil
	}
	desc := b.getExistingChunkIndex(ctx, layerDesc, ztocDesc)
	if desc != nil {
		fmt.Printf("layer %s -> chunk index %s (already exists)\n", layerDesc.Digest, desc.Digest)
	} else {
		if layerFile == "" {
			tmp, err := b.copyLayerToTemp(ctx, layerDesc)
			if err != nil {
				return err
			}
			defer os.Remove(tmp)
			layerFile = tmp
		}
		var err error
		desc, err = b.buildChunkIndex(ctx, layerDesc, ztocDesc, compressionAlgo, layerFile)
		if err != nil {
			return err
		}
	}
	b.chunkMu.Lock()
	b.chunkDescs = append(b.chunkDescs, *desc)
	b.chunkMu.Unlock()
	return nil
}

// copyLayerToTemp materialises a layer blob as a temp file.
func (b *IndexBuilder) copyLayerToTemp(ctx context.Context, desc ocispec.Descriptor) (string, error) {
	ra, err := b.contentStore.ReaderAt(ctx, desc)
	if err != nil {
		return "", err
	}
	defer ra.Close()
	tmp, err := os.CreateTemp("", "tmp.*")
	if err != nil {
		return "", err
	}
	defer tmp.Close()
	n, err := io.Copy(tmp, io.NewSectionReader(ra, 0, desc.Size))
	if err != nil {
		os.Remove(tmp.Name())
		return "", err
	}
	if n != desc.Size {
		os.Remove(tmp.Name())
		return "", errors.New("the size of the temp file doesn't match that of the layer")
	}
	return tmp.Name(), nil
}
