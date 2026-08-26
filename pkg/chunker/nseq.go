package chunker

const gearWindow = 64

// nseqScanner implements the sequence-first, Gear-rescued one-MiB chunker.
// Monotone sequence anchors perform nearly all cuts; Gear is activated only in
// the late rescue region and is initialized from the preceding 64 bytes.
type nseqScanner struct {
	cfg Config

	length     int
	prev       byte
	havePrev   bool
	increasing int
	decreasing int

	ring       [gearWindow]byte
	ringPos    int
	ringCount  int
	gear       uint64
	gearActive bool
	gearMask   uint64
}

func newNSeqScanner(cfg Config) *nseqScanner {
	return &nseqScanner{cfg: cfg, gearMask: highMask(cfg.RescueGearBits)}
}

func (s *nseqScanner) Push(b byte) (Flags, bool) {
	s.length++
	s.updateRuns(b)
	s.addRing(b)

	if s.length < s.cfg.Min {
		return 0, false
	}
	if s.length >= s.cfg.Max {
		return FlagNSeq | FlagForcedMaximum, true
	}

	if s.length < s.cfg.Target {
		if s.increasing >= s.cfg.StrictSequence || s.decreasing >= s.cfg.StrictSequence {
			return FlagNSeq | FlagSequenceStrict, true
		}
		return 0, false
	}

	if s.length < s.cfg.Rescue {
		if s.increasing >= s.cfg.LooseSequence || s.decreasing >= s.cfg.LooseSequence {
			return FlagNSeq | FlagSequenceLoose, true
		}
		return 0, false
	}

	if s.increasing >= s.cfg.LooseSequence || s.decreasing >= s.cfg.LooseSequence {
		return FlagNSeq | FlagSequenceLoose, true
	}
	if !s.gearActive {
		s.initializeGear()
	} else {
		s.gear = (s.gear << 1) + gearTable[b]
	}
	if s.gear&s.gearMask == 0 {
		return FlagNSeq | FlagGearRescue, true
	}
	return 0, false
}

func (s *nseqScanner) updateRuns(b byte) {
	if !s.havePrev {
		s.prev = b
		s.havePrev = true
		s.increasing = 1
		s.decreasing = 1
		return
	}
	if s.prev < b {
		s.increasing++
	} else {
		s.increasing = 1
	}
	if s.prev > b {
		s.decreasing++
	} else {
		s.decreasing = 1
	}
	s.prev = b
}

func (s *nseqScanner) addRing(b byte) {
	s.ring[s.ringPos] = b
	s.ringPos = (s.ringPos + 1) % gearWindow
	if s.ringCount < gearWindow {
		s.ringCount++
	}
}

func (s *nseqScanner) initializeGear() {
	s.gear = 0
	start := s.ringPos - s.ringCount
	if start < 0 {
		start += gearWindow
	}
	for i := 0; i < s.ringCount; i++ {
		b := s.ring[(start+i)%gearWindow]
		s.gear = (s.gear << 1) + gearTable[b]
	}
	s.gearActive = true
}

func (s *nseqScanner) Length() int     { return s.length }
func (s *nseqScanner) BaseFlag() Flags { return FlagNSeq }
func (s *nseqScanner) Reset() {
	s.length = 0
	s.havePrev = false
	s.increasing = 0
	s.decreasing = 0
	s.ringPos = 0
	s.ringCount = 0
	s.gear = 0
	s.gearActive = false
}
