package chunker

// fastScanner is a normalized FastCDC reference implementation. It uses a
// stricter mask below Target and a looser mask above Target.
type fastScanner struct {
	cfg         Config
	length      int
	fingerprint uint64
	strictMask  uint64
	looseMask   uint64
}

func newFastScanner(cfg Config) *fastScanner {
	bits := floorLog2(cfg.Target)
	strictBits := bits + cfg.FastNormalization
	looseBits := uint(1)
	if bits > cfg.FastNormalization {
		looseBits = bits - cfg.FastNormalization
	}
	return &fastScanner{
		cfg:        cfg,
		strictMask: highMask(strictBits),
		looseMask:  highMask(looseBits),
	}
}

func (s *fastScanner) Push(b byte) (Flags, bool) {
	s.length++
	if s.length < s.cfg.Min {
		return 0, false
	}
	if s.length >= s.cfg.Max {
		return FlagFastCDC | FlagForcedMaximum, true
	}
	s.fingerprint = (s.fingerprint << 1) + gearTable[b]
	if s.length < s.cfg.Target {
		if s.fingerprint&s.strictMask == 0 {
			return FlagFastCDC, true
		}
		return 0, false
	}
	if s.fingerprint&s.looseMask == 0 {
		return FlagFastCDC, true
	}
	return 0, false
}

func (s *fastScanner) Length() int     { return s.length }
func (s *fastScanner) BaseFlag() Flags { return FlagFastCDC }
func (s *fastScanner) Reset() {
	s.length = 0
	s.fingerprint = 0
}
