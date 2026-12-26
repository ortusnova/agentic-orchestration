package features_test

import (
	"testing"

	"github.com/cucumber/godog"
)

func TestControlPlaneBehavioralFeatures(t *testing.T) {
	suite := godog.TestSuite{
		ScenarioInitializer: InitializeScenario,
		Options: &godog.Options{
			Format:   "pretty",
			Paths:    []string{"."},
			Strict:   true, // Fail closed on any pending or undefined step.
			TestingT: t,
		},
	}
	if suite.Run() != 0 {
		t.Fatal("behavioral Godog feature suite failed")
	}
}
