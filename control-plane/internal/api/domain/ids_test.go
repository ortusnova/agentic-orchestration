package domain_test

import (
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
)

// Compile-time interface satisfaction checks for sql.Scanner across all 8 typed IDs.
var (
	_ sql.Scanner = (*domain.WorkstreamID)(nil)
	_ sql.Scanner = (*domain.SessionID)(nil)
	_ sql.Scanner = (*domain.StoryID)(nil)
	_ sql.Scanner = (*domain.EpicID)(nil)
	_ sql.Scanner = (*domain.ProjectID)(nil)
	_ sql.Scanner = (*domain.RepositoryID)(nil)
	_ sql.Scanner = (*domain.RouteID)(nil)
	_ sql.Scanner = (*domain.FlowID)(nil)
)

func TestTypedEntityIDsDistinctTypes(t *testing.T) {
	types := []reflect.Type{
		reflect.TypeFor[domain.TenantID](),
		reflect.TypeFor[domain.WorkstreamID](),
		reflect.TypeFor[domain.SessionID](),
		reflect.TypeFor[domain.StoryID](),
		reflect.TypeFor[domain.EpicID](),
		reflect.TypeFor[domain.ProjectID](),
		reflect.TypeFor[domain.RepositoryID](),
		reflect.TypeFor[domain.RouteID](),
		reflect.TypeFor[domain.FlowID](),
	}
	for i := range types {
		if types[i] == reflect.TypeFor[string]() {
			t.Fatalf("typed ID %v must be distinct from bare string", types[i])
		}
		for j := i + 1; j < len(types); j++ {
			if types[i] == types[j] || types[i].AssignableTo(types[j]) {
				t.Fatalf("typed IDs %v and %v must be distinct non-assignable Go types", types[i], types[j])
			}
		}
	}
}

func TestTypedEntityIDsValidate(t *testing.T) {
	type validator interface {
		Validate() error
		String() string
	}
	validCases := []validator{
		domain.WorkstreamID("ws-123"),
		domain.SessionID("sess_abc-1"),
		domain.StoryID("demo:change-1/story-2"),
		domain.EpicID("demo:change-1"),
		domain.ProjectID("proj.core"),
		domain.RepositoryID("repo-42"),
		domain.RouteID("route-primary"),
		domain.FlowID("flow-feature-dev"),
	}
	for _, tc := range validCases {
		if err := tc.Validate(); err != nil {
			t.Errorf("%T(%q).Validate() unexpected error: %v", tc, tc.String(), err)
		}
	}

	tooLong := strings.Repeat("a", 257)
	invalidInputs := []string{
		"",
		"   ",
		"has space",
		"bad\nnewline",
		"bad;sql",
		"bad'quote",
		"../escape",
		"a..b",
		tooLong,
	}
	for _, raw := range invalidInputs {
		checks := []validator{
			domain.WorkstreamID(raw),
			domain.SessionID(raw),
			domain.StoryID(raw),
			domain.EpicID(raw),
			domain.ProjectID(raw),
			domain.RepositoryID(raw),
			domain.RouteID(raw),
			domain.FlowID(raw),
		}
		for _, c := range checks {
			if err := c.Validate(); !domain.IsCode(err, domain.ErrCodeValidation) {
				t.Errorf("%T(%q).Validate() = %v, want ErrCodeValidation", c, raw, err)
			}
		}
	}
}

func TestTypedEntityIDsJSONRoundTrip(t *testing.T) {
	type payload struct {
		WorkstreamID domain.WorkstreamID `json:"workstream_id,omitempty"`
		SessionID    domain.SessionID    `json:"session_id,omitempty"`
		StoryID      domain.StoryID      `json:"story_id,omitempty"`
		EpicID       domain.EpicID       `json:"epic_id,omitempty"`
		ProjectID    domain.ProjectID    `json:"project_id,omitempty"`
		RepositoryID domain.RepositoryID `json:"repository_id,omitempty"`
		RouteID      domain.RouteID      `json:"route_id,omitempty"`
		FlowID       domain.FlowID       `json:"flow_id,omitempty"`
	}

	in := payload{
		WorkstreamID: "ws-1",
		SessionID:    "sess-2",
		StoryID:      "demo:c1/s1",
		EpicID:       "demo:c1",
		ProjectID:    "proj-1",
		RepositoryID: "repo-1",
		RouteID:      "route-1",
		FlowID:       "flow-1",
	}
	raw, err := json.Marshal(in)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	var out payload
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("json.Unmarshal: %v", err)
	}
	if out != in {
		t.Fatalf("JSON round-trip mismatch: got %+v, want %+v", out, in)
	}

	// Empty typed IDs must omit cleanly with omitempty.
	emptyRaw, err := json.Marshal(payload{})
	if err != nil {
		t.Fatalf("json.Marshal empty: %v", err)
	}
	if string(emptyRaw) != "{}" {
		t.Fatalf("empty payload marshaled as %s, want {}", emptyRaw)
	}
}

func TestTypedEntityIDsSQLScanAndDriverParameterConversion(t *testing.T) {
	checkScanner := func(name string, s sql.Scanner, read func() string) {
		t.Helper()
		if err := s.Scan("id-from-string"); err != nil || read() != "id-from-string" {
			t.Fatalf("%s Scan(string) = %q, err=%v", name, read(), err)
		}
		if err := s.Scan([]byte("id-from-bytes")); err != nil || read() != "id-from-bytes" {
			t.Fatalf("%s Scan([]byte) = %q, err=%v", name, read(), err)
		}
		if err := s.Scan(nil); err != nil || read() != "" {
			t.Fatalf("%s Scan(nil) = %q, err=%v", name, read(), err)
		}
		if err := s.Scan(12345); !domain.IsCode(err, domain.ErrCodeValidation) {
			t.Fatalf("%s Scan(int) err = %v, want ErrCodeValidation", name, err)
		}
	}

	var (
		ws   domain.WorkstreamID
		sess domain.SessionID
		st   domain.StoryID
		ep   domain.EpicID
		pr   domain.ProjectID
		rp   domain.RepositoryID
		rt   domain.RouteID
		fl   domain.FlowID
	)
	checkScanner("WorkstreamID", &ws, func() string { return ws.String() })
	checkScanner("SessionID", &sess, func() string { return sess.String() })
	checkScanner("StoryID", &st, func() string { return st.String() })
	checkScanner("EpicID", &ep, func() string { return ep.String() })
	checkScanner("ProjectID", &pr, func() string { return pr.String() })
	checkScanner("RepositoryID", &rp, func() string { return rp.String() })
	checkScanner("RouteID", &rt, func() string { return rt.String() })
	checkScanner("FlowID", &fl, func() string { return fl.String() })

	// Verify database/sql DefaultParameterConverter converts every typed ID
	// seamlessly to a driver.Value string without requiring api/domain to import
	// database/sql/driver.
	driverArgs := []any{
		domain.WorkstreamID("ws-1"),
		domain.SessionID("sess-1"),
		domain.StoryID("story-1"),
		domain.EpicID("epic-1"),
		domain.ProjectID("proj-1"),
		domain.RepositoryID("repo-1"),
		domain.RouteID("route-1"),
		domain.FlowID("flow-1"),
	}
	for _, arg := range driverArgs {
		val, err := driver.DefaultParameterConverter.ConvertValue(arg)
		if err != nil {
			t.Fatalf("ConvertValue(%T): %v", arg, err)
		}
		if _, ok := val.(string); !ok {
			t.Fatalf("ConvertValue(%T) returned %T, want string", arg, val)
		}
	}
}
