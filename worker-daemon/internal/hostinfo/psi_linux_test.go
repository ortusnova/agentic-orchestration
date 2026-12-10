//go:build linux

package hostinfo

import "testing"

func TestParsePSI(t *testing.T) {
	got, err := parsePSI([]byte("some avg10=12.34 avg60=6.00 avg300=1.00 total=123456\nfull avg10=1.00 avg60=0.50 avg300=0.10 total=99\n"))
	if err != nil {
		t.Fatal(err)
	}
	if got != 12.34 {
		t.Errorf("got %v, want the some line's avg10, 12.34", got)
	}
	if _, err := parsePSI([]byte("full avg10=1.00 avg60=0.50\n")); err == nil {
		t.Error("a pressure file with no some line names no pressure")
	}
	if _, err := parsePSI([]byte("some avg10=oops\n")); err == nil {
		t.Error("an avg10 that is no number is an error")
	}
}
