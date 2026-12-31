package analyzers_test

import (
	"testing"

	"golang.org/x/tools/go/analysis/analysistest"

	"github.com/ortusnova/agentic-orchestration/tools/archlint/analyzers"
)

func TestOutboundHTTPAnalyzer(t *testing.T) {
	testdata := analysistest.TestData()
	analysistest.RunWithSuggestedFixes(t, testdata, analyzers.OutboundHTTPAnalyzer, "outboundhttp")
}

func TestHTTPErrLeakAnalyzer(t *testing.T) {
	testdata := analysistest.TestData()
	analysistest.Run(t, testdata, analyzers.HTTPErrLeakAnalyzer, "httperrleak")
}

func TestHandlerGoroutineAnalyzer(t *testing.T) {
	testdata := analysistest.TestData()
	analysistest.Run(t, testdata, analyzers.HandlerGoroutineAnalyzer, "handlergoroutine")
}

func TestUngatedSkipAnalyzer(t *testing.T) {
	testdata := analysistest.TestData()
	analysistest.Run(t, testdata, analyzers.UngatedSkipAnalyzer, "ungatedskip")
}

func TestDomainValidateAnalyzer(t *testing.T) {
	testdata := analysistest.TestData()
	analysistest.RunWithSuggestedFixes(t, testdata, analyzers.DomainValidateAnalyzer, "domain")
}

func TestNoAELInRuntimeAnalyzer(t *testing.T) {
	testdata := analysistest.TestData()
	analysistest.Run(t, testdata, analyzers.NoAELInRuntimeAnalyzer, "noaelinruntime")
}

func TestConfigCutoffAnalyzer(t *testing.T) {
	testdata := analysistest.TestData()
	analysistest.Run(t, testdata, analyzers.ConfigCutoffAnalyzer, "configcutoff")
}
