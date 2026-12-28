// Command archlint runs agentic-orchestration's custom go/analysis architectural
// analyzers across Go packages. It supports -fix (SuggestedFixes) and -json
// (for reviewing-agent metrics) via golang.org/x/tools/go/analysis/multichecker.
package main

import (
	"golang.org/x/tools/go/analysis/multichecker"

	"github.com/ortusnova/agentic-orchestration/tools/archlint/analyzers"
)

func main() {
	multichecker.Main(analyzers.All()...)
}
