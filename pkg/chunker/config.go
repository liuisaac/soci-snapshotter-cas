package chunker

import (
	"fmt"
	"strings"
)

const (
	KiB = 1024
	MiB = 1024 * KiB
)

// Algorithm selects the boundary detector used inside a regular file.
type Algorithm string

const (
	AlgorithmNSeq    Algorithm = "nseq-1m"
	AlgorithmFastCDC Algorithm = "fastcdc"
	AlgorithmFixed   Algorithm = "fixed"
)

// Config controls file-internal chunking. The defaults target approximately
// one MiB chunks while bounding every non-tail chunk to four MiB.
type Config struct {
	Algorithm Algorithm
	Min       int
	Target    int
	Rescue    int
	Max       int

	// StrictSequence and LooseSequence are the monotone-run lengths used by
	// NSeq before and after Target.
	StrictSequence int
	LooseSequence  int

	// RescueGearBits is the number of high Gear-fingerprint bits that must be
	// zero in NSeq's late rescue region.
	RescueGearBits uint

	// FastNormalization controls the strict/loose FastCDC masks around Target.
	FastNormalization uint
}

// DefaultConfig returns the production configuration. File-scoped FastCDC is
// the default because the repository benchmark/evaluation gate currently shows
// better end-to-end throughput and reuse than the scalar NSeq implementation.
func DefaultConfig() Config {
	return Config{
		Algorithm:         AlgorithmFastCDC,
		Min:               128 * KiB,
		Target:            512 * KiB,
		Rescue:            1 * MiB,
		Max:               2 * MiB,
		StrictSequence:    10,
		LooseSequence:     9,
		RescueGearBits:    18,
		FastNormalization: 2,
	}
}

// NSeqConfig returns the probability-tuned experimental sequence-first
// configuration. It is complete and deterministic, but remains opt-in pending
// a vectorized implementation and representative OCI-corpus validation.
func NSeqConfig() Config {
	c := DefaultConfig()
	c.Algorithm = AlgorithmNSeq
	c.Min = 256 * KiB
	c.Target = 1 * MiB
	c.Rescue = 2 * MiB
	c.Max = 4 * MiB
	return c
}

// ConfigForAlgorithm returns the tuned built-in profile for a selected
// algorithm. FastCDC and fixed use the production 512 KiB target; NSeq keeps
// its probability-derived one-MiB profile.
func ConfigForAlgorithm(a Algorithm) Config {
	if a == AlgorithmNSeq {
		return NSeqConfig()
	}
	c := DefaultConfig()
	c.Algorithm = a
	return c
}

// ParseAlgorithm validates a command-line algorithm name.
func ParseAlgorithm(s string) (Algorithm, error) {
	a := Algorithm(strings.ToLower(strings.TrimSpace(s)))
	switch a {
	case AlgorithmNSeq, AlgorithmFastCDC, AlgorithmFixed:
		return a, nil
	default:
		return "", fmt.Errorf("chunker: unsupported algorithm %q", s)
	}
}

// Validate checks all size and algorithm invariants.
func (c Config) Validate() error {
	if _, err := ParseAlgorithm(string(c.Algorithm)); err != nil {
		return err
	}
	if c.Min <= 0 || c.Target <= 0 || c.Max <= 0 {
		return fmt.Errorf("chunker: sizes must be positive")
	}
	if !(c.Min <= c.Target && c.Target <= c.Max) {
		return fmt.Errorf("chunker: require min <= target <= max, got %d <= %d <= %d", c.Min, c.Target, c.Max)
	}
	if c.Rescue == 0 {
		c.Rescue = c.Target
	}
	if !(c.Target <= c.Rescue && c.Rescue <= c.Max) {
		return fmt.Errorf("chunker: require target <= rescue <= max, got %d <= %d <= %d", c.Target, c.Rescue, c.Max)
	}
	if c.StrictSequence < 2 || c.LooseSequence < 2 {
		return fmt.Errorf("chunker: sequence lengths must be at least two")
	}
	if c.StrictSequence < c.LooseSequence {
		return fmt.Errorf("chunker: strict sequence length %d must be >= loose length %d", c.StrictSequence, c.LooseSequence)
	}
	if c.RescueGearBits == 0 || c.RescueGearBits > 63 {
		return fmt.Errorf("chunker: rescue Gear bits must be in [1,63]")
	}
	if c.FastNormalization >= 20 {
		return fmt.Errorf("chunker: unreasonable FastCDC normalization %d", c.FastNormalization)
	}
	return nil
}
