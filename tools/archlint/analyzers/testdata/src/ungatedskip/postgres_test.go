package ungatedskip

import (
	"os"
	"testing"
)

func TestPostgresUngated(t *testing.T) {
	if os.Getenv("AO_TEST_POSTGRES_URL") == "" {
		t.Skip("no postgres") // want "Postgres/RLS test calls t.Skip without checking AO_REQUIRE_POSTGRES_TESTS"
	}
}

func TestPostgresGated(t *testing.T) {
	if os.Getenv("AO_TEST_POSTGRES_URL") == "" {
		if os.Getenv("AO_REQUIRE_POSTGRES_TESTS") == "1" {
			t.Fatal("postgres required")
		}
		t.Skip("no postgres")
	}
}
