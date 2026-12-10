package config

import (
	"os"
	"regexp"
	"testing"
)

// The operator guide's example parses, so the documented keys and the
// code never drift apart.
func TestOperatorGuideExampleParses(t *testing.T) {
	b, err := os.ReadFile("../../docs/operator-guide.md")
	if err != nil {
		t.Fatal(err)
	}
	// The first ```json block is the example configuration.
	m := regexp.MustCompile("(?s)```json\n(.*?)```").FindSubmatch(b)
	if m == nil {
		t.Fatal("the operator guide has no json example")
	}
	if _, err := Parse(m[1]); err != nil {
		t.Fatalf("the guide's example: %v", err)
	}
}
