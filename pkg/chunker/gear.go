package chunker

// The table is generated deterministically with SplitMix64. It must never
// change: boundary reproducibility across hosts is required for deduplication.
var gearTable = buildGearTable(0x9e3779b97f4a7c15)

func buildGearTable(seed uint64) [256]uint64 {
	var table [256]uint64
	x := seed
	for i := range table {
		x += 0x9e3779b97f4a7c15
		z := x
		z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
		z = (z ^ (z >> 27)) * 0x94d049bb133111eb
		table[i] = z ^ (z >> 31)
	}
	return table
}

func highMask(bits uint) uint64 {
	if bits == 0 {
		return 0
	}
	return ^uint64(0) << (64 - bits)
}

func floorLog2(n int) uint {
	var bits uint
	for n > 1 {
		n >>= 1
		bits++
	}
	return bits
}
