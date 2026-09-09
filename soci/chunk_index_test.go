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
	"fmt"
	"io"
	"testing"

	"github.com/awslabs/soci-snapshotter/cas"
	"github.com/awslabs/soci-snapshotter/util/testutil"
	"github.com/containerd/containerd/v2/core/content"
	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
)

// bytesContentStore serves real bytes for one blob.
type bytesContentStore struct {
	content.Store
	data map[digest.Digest][]byte
}

type bytesReaderAt struct {
	*bytes.Reader
}

func (bytesReaderAt) Close() error { return nil }

func (s bytesContentStore) ReaderAt(_ context.Context, desc ocispec.Descriptor) (content.ReaderAt, error) {
	b, ok := s.data[desc.Digest]
	if !ok {
		return nil, fmt.Errorf("no such blob %s", desc.Digest)
	}
	return bytesReaderAt{bytes.NewReader(b)}, nil
}

func TestBuildSociLayerWithChunkIndex(t *testing.T) {
	tRand := testutil.NewTestRand(t)
	entries := []testutil.TarEntry{
		testutil.File("big", string(tRand.RandomByteData(300*1024))),
		testutil.File("small", string(tRand.RandomByteData(700))),
		testutil.Dir("d/"),
		testutil.File("d/mid", string(tRand.RandomByteData(30*1024))),
	}
	layerBytes, err := io.ReadAll(testutil.BuildTarGz(entries, gzip.BestSpeed))
	if err != nil {
		t.Fatal(err)
	}
	layerDesc := ocispec.Descriptor{
		MediaType: ocispec.MediaTypeImageLayerGzip,
		Digest:    digest.FromBytes(layerBytes),
		Size:      int64(len(layerBytes)),
	}
	cs := bytesContentStore{Store: newFakeContentStore(), data: map[digest.Digest][]byte{layerDesc.Digest: layerBytes}}
	blobStore := NewOrasMemoryStore()
	artifactsDb, err := newTestableDb()
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	builder, err := NewIndexBuilder(cs, blobStore, WithArtifactsDb(artifactsDb), WithSpanSize(64*1024), WithMinLayerSize(0), WithChunkIndex(true))
	if err != nil {
		t.Fatal(err)
	}

	ztocDesc, _, err := builder.buildSociLayer(ctx, layerDesc)
	if err != nil {
		t.Fatal(err)
	}
	if len(builder.chunkDescs) != 1 {
		t.Fatalf("expected one chunk index descriptor, got %d", len(builder.chunkDescs))
	}
	cd := builder.chunkDescs[0]
	if cd.MediaType != SociChunkIndexMediaType {
		t.Fatalf("media type %s", cd.MediaType)
	}
	if cd.Annotations[IndexAnnotationImageLayerDigest] != layerDesc.Digest.String() ||
		cd.Annotations[IndexAnnotationZtocDigest] != ztocDesc.Digest.String() {
		t.Fatalf("annotations %v", cd.Annotations)
	}
	rc, err := blobStore.Fetch(ctx, cd)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := io.ReadAll(rc)
	rc.Close()
	rt, err := cas.Expand(raw)
	if err != nil {
		t.Fatal(err)
	}
	ix, err := cas.Parse(rt)
	if err != nil {
		t.Fatal(err)
	}
	if ix.NumBlocks() == 0 || ix.CompressedSize() != uint64(len(layerBytes)) || ix.MetaBytes() == 0 {
		t.Fatalf("blocks %d compressed %d meta %d", ix.NumBlocks(), ix.CompressedSize(), ix.MetaBytes())
	}
	if ix.LayerDigest() != layerDesc.Digest || ix.ZtocDigest() != ztocDesc.Digest {
		t.Fatal("index not bound to layer and ztoc")
	}
	if ix.PayloadBytes() != 300*1024+700+30*1024 {
		t.Fatalf("payload bytes %d", ix.PayloadBytes())
	}
	if ix.NumChunks() < 3 {
		t.Fatalf("expected at least three chunks, got %d", ix.NumChunks())
	}
	// artifacts DB entry bound to the ztoc
	entry, err := artifactsDb.GetArtifactEntry(cd.Digest.String())
	if err != nil {
		t.Fatal(err)
	}
	if entry.Type != ArtifactEntryTypeChunkIndex || entry.Location != ztocDesc.Digest.String() {
		t.Fatalf("artifact entry %+v", entry)
	}

	// Second build reuses both the zTOC and the chunk index.
	builder.chunkDescs = nil
	ztocDesc2, _, err := builder.buildSociLayer(ctx, layerDesc)
	if err != nil {
		t.Fatal(err)
	}
	if ztocDesc2.Digest != ztocDesc.Digest || len(builder.chunkDescs) != 1 || builder.chunkDescs[0].Digest != cd.Digest {
		t.Fatal("second build should reuse the existing ztoc and chunk index")
	}

	// Without the flag nothing is emitted.
	plain, _ := NewIndexBuilder(cs, blobStore, WithArtifactsDb(artifactsDb), WithSpanSize(64*1024), WithMinLayerSize(0))
	if _, _, err := plain.buildSociLayer(ctx, layerDesc); err != nil {
		t.Fatal(err)
	}
	if len(plain.chunkDescs) != 0 {
		t.Fatal("chunk index built without the option")
	}
}
