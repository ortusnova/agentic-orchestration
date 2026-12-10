package hostinfo

import (
	"math"
	"testing"
)

func almost(a, b float64) bool { return math.Abs(a-b) < 1e-9 }

// --- /proc/stat -------------------------------------------------------

func TestParseProcStat(t *testing.T) {
	// user nice system idle iowait irq softirq steal guest guest_nice:
	// only idle and iowait are not work, and guest/guest_nice are
	// already included in user/nice so they must not be counted twice.
	stat := "cpu  1000 20 300 5000 40 5 15 10 400 10\n" +
		"cpu0 500 10 150 2500 20 2 8 5 200 5\n"
	got, ok, err := parseProcStat([]byte(stat), 7)
	if err != nil || !ok {
		t.Fatalf("parse: %v, %v", ok, err)
	}
	if got.Total.Value != 6390 || got.Busy.Value != 6390-5040 || got.Total.At != 7 {
		t.Errorf("got total %d busy %d at %d, want 6390 and 1350 at 7", got.Total.Value, got.Busy.Value, got.Total.At)
	}
	// Overflow in /proc/stat jiffy sum clamps rather than wrapping negative.
	big, ok, err := parseProcStat([]byte("cpu  9223372036854775807 100 0 10 0 0 0 0 0 0\n"), 9)
	if err != nil || !ok {
		t.Fatalf("big parse: %v, %v", ok, err)
	}
	if big.Total.Value != math.MaxInt64 || big.Busy.Value != math.MaxInt64 {
		t.Errorf("clamped big stat = total %d busy %d, want MaxInt64", big.Total.Value, big.Busy.Value)
	}
	if _, ok, err := parseProcStat([]byte("intr 1 2 3\n"), 0); ok || err != nil {
		t.Errorf("a fixture without a cpu line: ok %v, err %v", ok, err)
	}
	for _, bad := range []string{"cpu 1 x 3\n", "cpu 1 -5 3\n"} {
		if _, _, err := parseProcStat([]byte(bad), 0); err == nil {
			t.Errorf("%q: bad field should be an error", bad)
		}
	}
}

func TestSampledJiffies(t *testing.T) {
	for _, tc := range []struct {
		name        string
		now, before SampledJiffies
		want        Jiffies
	}{
		{"later", SampledJiffies{Value: 150, At: 2e9}, SampledJiffies{Value: 100, At: 1e9}, 50},
		{"a reset", SampledJiffies{Value: 10, At: 2e9}, SampledJiffies{Value: 100, At: 1e9}, 0},
	} {
		if got := tc.now.Since(tc.before); got != tc.want {
			t.Errorf("%s: %d, want %d", tc.name, got, tc.want)
		}
	}
}

func TestSampledMicros(t *testing.T) {
	for _, tc := range []struct {
		name        string
		now, before SampledMicros
		want        Micros
	}{
		{"later", SampledMicros{Value: 2_000_000, At: 3e9}, SampledMicros{Value: 500_000, At: 1e9}, 1_500_000},
		{"a cgroup re-created", SampledMicros{Value: 1, At: 3e9}, SampledMicros{Value: 500, At: 1e9}, 0},
		{"one value", SampledMicros{Value: 500, At: 3e9}, SampledMicros{Value: 500, At: 1e9}, 0},
	} {
		if got := tc.now.Since(tc.before); got != tc.want {
			t.Errorf("%s: %d, want %d", tc.name, got, tc.want)
		}
	}
}

// --- /proc/pressure ---------------------------------------------------

func TestParsePSI(t *testing.T) {
	cpu := `some avg10=1.25 avg60=0.50 avg300=0.10 total=123456
full avg10=0.75 avg60=0.25 avg300=0.05 total=654321
`
	got, err := parsePSI([]byte(cpu))
	if err != nil {
		t.Fatal(err)
	}
	want := Pressure{Some10: 1.25, Some60: 0.5, Some300: 0.1, Full10: 0.75, Full60: 0.25, Full300: 0.05}
	if got != want {
		t.Errorf("got %+v, want %+v", got, want)
	}
	onlySome := "some avg10=0.00 avg60=0.00 avg300=0.00 total=0\n"
	if got, err := parsePSI([]byte(onlySome)); err != nil || got != (Pressure{}) {
		t.Errorf("some only: %+v, %v", got, err)
	}
	for name, doc := range map[string]string{
		"empty":        "",
		"neither line": "cpu avg10=1\n",
		"bad value":    "some avg10=x avg60=0 avg300=0 total=0\n",
		"nan":          "some avg10=NaN avg60=0 avg300=0 total=0\n",
		"inf":          "some avg10=Inf avg60=0 avg300=0 total=0\n",
		"negative":     "some avg10=-0.1 avg60=0 avg300=0 total=0\n",
		"over 100":     "some avg10=100.1 avg60=0 avg300=0 total=0\n",
	} {
		if _, err := parsePSI([]byte(doc)); err == nil {
			t.Errorf("%s: want an error", name)
		}
	}
}

// --- /proc/vmstat -----------------------------------------------------

func TestParseSwapInPages(t *testing.T) {
	got, ok, err := parseSwapInPages([]byte("nr_free_pages 1234\npswpin 42\npswpout 7\n"))
	if err != nil || !ok || got != 42 {
		t.Errorf("got %d, %v, %v; want 42", got, ok, err)
	}
	if _, ok, err := parseSwapInPages([]byte("nr_free_pages 1\n")); ok || err != nil {
		t.Errorf("no pswpin: %v, %v", ok, err)
	}
	if _, _, err := parseSwapInPages([]byte("pswpin many\n")); err == nil {
		t.Error("a non-numeric pswpin should be an error")
	}
}

// --- cgroup v2 --------------------------------------------------------

func TestParseCgroupUsage(t *testing.T) {
	got, ok, err := parseCgroupUsage([]byte("usage_usec 987654\nuser_usec 500000\nsystem_usec 487654\n"))
	if err != nil || !ok || got != 987654 {
		t.Errorf("got %d, %v, %v", got, ok, err)
	}
	if _, ok, _ := parseCgroupUsage([]byte("user_usec 1\n")); ok {
		t.Error("no usage_usec should be absent")
	}
}

func TestValidSlice(t *testing.T) {
	for path, want := range map[string]bool{
		"ortus-sandboxes.slice":         true,
		"ortus-nova.slice/agents.slice": true,
		"workdir":                       false,
		"":                              false,
		".slice":                        false,
		"..slice":                       false,
		".hidden.slice":                 false,
		"a..b.slice":                    false,
		"/ortus-sandboxes.slice":        false,
		"../etc.slice":                  false,
		"ortus-sandboxes.slice/../x":    false,
		"or tus.slice":                  false,
		"ortus-sandboxes.slice/x.scope": false,
	} {
		if got := validSlice(path); got != want {
			t.Errorf("validSlice(%q) = %v, want %v", path, got, want)
		}
	}
}
