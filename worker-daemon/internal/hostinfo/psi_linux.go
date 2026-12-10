//go:build linux

package hostinfo

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"math"
	"os"
	"strconv"
	"strings"
)

// psiRoot is where the kernel reports pressure stall information, kept
// as a variable so a test reads its own fixture (adaptive-resource-
// allocation).
const psiRoot = "/proc/pressure"

// psiAvg10 reads the avg10 stall figure of each /proc/pressure resource:
// "some" pressure, the share of time at least one task stalled, in
// percent. A resource the kernel does not report is NaN.
func psiAvg10() (cpu, mem, io float64, err error) {
	cpu, cerr := readPSI(psiRoot + "/cpu")
	mem, merr := readPSI(psiRoot + "/memory")
	io, ierr := readPSI(psiRoot + "/io")
	if cerr != nil && merr != nil && ierr != nil {
		return nan(), nan(), nan(), errors.Join(cerr, merr, ierr)
	}
	return cpu, mem, io, nil
}

func readPSI(path string) (float64, error) {
	b, err := os.ReadFile(path) // #nosec G304 -- one of three fixed /proc paths, or a test's fixture
	if err != nil {
		return nan(), fmt.Errorf("hostinfo: %s: %w", path, err)
	}
	v, err := parsePSI(b)
	if err != nil {
		return nan(), fmt.Errorf("hostinfo: %s: %w", path, err)
	}
	return v, nil
}

// parsePSI reads the first line of a pressure file, the "some" line, and
// returns its avg10 figure. It is NaN when the file names none.
func parsePSI(b []byte) (float64, error) {
	sc := bufio.NewScanner(bytes.NewReader(b))
	for sc.Scan() {
		fields := strings.Fields(sc.Text())
		if len(fields) < 2 || fields[0] != "some" {
			continue
		}
		for _, f := range fields[1:] {
			name, value, ok := strings.Cut(f, "=")
			if !ok || name != "avg10" {
				continue
			}
			v, err := strconv.ParseFloat(value, 64)
			if err != nil {
				return nan(), fmt.Errorf("parse avg10 %q: %w", value, err)
			}
			return v, nil
		}
	}
	return nan(), errors.New("the pressure file names no avg10")
}

func nan() float64 { return math.NaN() }
