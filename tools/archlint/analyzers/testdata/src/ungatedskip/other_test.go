package ungatedskip

import "testing"

func TestUnrelatedSkip(t *testing.T) {
	t.Skip("optional git test")
}
