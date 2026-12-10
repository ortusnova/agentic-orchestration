//go:build !linux

package hostinfo

import "math"

// psiAvg10 is NaN on a host with no pressure stall information: macOS
// measures none.
func psiAvg10() (cpu, mem, io float64, err error) {
	n := math.NaN()
	return n, n, n, nil
}
