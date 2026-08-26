// Package digest defines the SHA-256 identifiers used by the semantic CAS.
package digest

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
)

// Digest is the raw 32-byte SHA-256 of an uncompressed content chunk.
type Digest [sha256.Size]byte

// Sum returns the SHA-256 digest of p.
func Sum(p []byte) Digest { return sha256.Sum256(p) }

// SumReader hashes exactly size bytes from r. It returns an error when the
// reader ends before size bytes are consumed.
func SumReader(r io.Reader, size int64) (Digest, error) {
	if size < 0 {
		return Digest{}, fmt.Errorf("digest: negative size %d", size)
	}
	h := sha256.New()
	n, err := io.CopyN(h, r, size)
	if err != nil {
		return Digest{}, fmt.Errorf("digest: read %d of %d bytes: %w", n, size, err)
	}
	return FromHash(h), nil
}

// FromHash converts a completed SHA-256 hash into a Digest.
func FromHash(h hash.Hash) Digest {
	var d Digest
	copy(d[:], h.Sum(nil))
	return d
}

// Parse accepts a 64-character lowercase or uppercase SHA-256 string, with an
// optional "sha256:" prefix.
func Parse(s string) (Digest, error) {
	const prefix = "sha256:"
	if len(s) >= len(prefix) && s[:len(prefix)] == prefix {
		s = s[len(prefix):]
	}
	if len(s) != sha256.Size*2 {
		return Digest{}, fmt.Errorf("digest: expected 64 hex characters, got %d", len(s))
	}
	b, err := hex.DecodeString(s)
	if err != nil {
		return Digest{}, fmt.Errorf("digest: invalid SHA-256: %w", err)
	}
	var d Digest
	copy(d[:], b)
	return d, nil
}

// MustParse is Parse for constants and tests.
func MustParse(s string) Digest {
	d, err := Parse(s)
	if err != nil {
		panic(err)
	}
	return d
}

// IsZero reports whether d is the all-zero sentinel.
func (d Digest) IsZero() bool { return d == Digest{} }

// String returns the lowercase hexadecimal digest without an algorithm prefix.
func (d Digest) String() string { return hex.EncodeToString(d[:]) }

// OCIString returns the standard "sha256:<hex>" spelling.
func (d Digest) OCIString() string { return "sha256:" + d.String() }

// MarshalText implements encoding.TextMarshaler.
func (d Digest) MarshalText() ([]byte, error) { return []byte(d.String()), nil }

// UnmarshalText implements encoding.TextUnmarshaler.
func (d *Digest) UnmarshalText(text []byte) error {
	if d == nil {
		return errors.New("digest: nil receiver")
	}
	parsed, err := Parse(string(text))
	if err != nil {
		return err
	}
	*d = parsed
	return nil
}
