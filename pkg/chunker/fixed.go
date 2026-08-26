package chunker

type fixedScanner struct {
	target int
	length int
}

func newFixedScanner(cfg Config) *fixedScanner { return &fixedScanner{target: cfg.Target} }

func (s *fixedScanner) Push(byte) (Flags, bool) {
	s.length++
	return FlagFixed, s.length >= s.target
}
func (s *fixedScanner) Length() int     { return s.length }
func (s *fixedScanner) BaseFlag() Flags { return FlagFixed }
func (s *fixedScanner) Reset()          { s.length = 0 }
