package workflow

import (
	"bytes"
	"fmt"
	"os"
	"path"
	"regexp"
	"slices"
	"strings"
	"testing"
	"unicode"

	"go.yaml.in/yaml/v4"
)

type ciRehearsalPolicy struct {
	SchemaVersion int      `yaml:"schema_version"`
	NonImagePaths []string `yaml:"non_image_paths"`
}

var privateDomainPattern = regexp.MustCompile(`(?i)\.(?:lab|lan|local|home|ts\.net)\b`)

func validateNonImageGlob(pattern string) error {
	if pattern == "" {
		return fmt.Errorf("empty entry")
	}
	if strings.TrimSpace(pattern) != pattern || strings.IndexFunc(pattern, unicode.IsSpace) >= 0 {
		return fmt.Errorf("pattern %q contains whitespace", pattern)
	}
	if strings.HasPrefix(pattern, "/") {
		return fmt.Errorf("pattern %q must be relative (no leading '/')", pattern)
	}
	if strings.Contains(pattern, "\\") {
		return fmt.Errorf("pattern %q must use forward slashes", pattern)
	}
	if strings.HasSuffix(pattern, "/") {
		return fmt.Errorf("pattern %q must not end with '/'", pattern)
	}
	if strings.Contains(pattern, "***") {
		return fmt.Errorf("pattern %q contains invalid '***' glob", pattern)
	}
	if strings.Contains(pattern, "://") {
		return fmt.Errorf("pattern %q must not contain a URL scheme", pattern)
	}
	for seg := range strings.SplitSeq(pattern, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return fmt.Errorf("pattern %q contains invalid path segment %q", pattern, seg)
		}
		sanitized := strings.ReplaceAll(seg, "**", "*")
		if _, err := path.Match(sanitized, "a"); err != nil {
			return fmt.Errorf("pattern %q has invalid glob segment %q: %w", pattern, seg, err)
		}
	}
	return nil
}

func validateCIRehearsalPolicy(name string, doc []byte) (ciRehearsalPolicy, error) {
	if privateDomainPattern.Match(doc) {
		return ciRehearsalPolicy{}, fmt.Errorf("%s contains a private/estate domain suffix", name)
	}
	var p ciRehearsalPolicy
	dec := yaml.NewDecoder(bytes.NewReader(doc))
	dec.KnownFields(true)
	if err := dec.Decode(&p); err != nil {
		return ciRehearsalPolicy{}, fmt.Errorf("%s is not valid CI rehearsal policy YAML: %w", name, err)
	}
	if p.SchemaVersion != 1 {
		return ciRehearsalPolicy{}, fmt.Errorf("%s schema_version = %d, want 1", name, p.SchemaVersion)
	}
	if len(p.NonImagePaths) == 0 {
		return ciRehearsalPolicy{}, fmt.Errorf("%s non_image_paths must not be empty", name)
	}
	seen := make(map[string]bool, len(p.NonImagePaths))
	for _, glob := range p.NonImagePaths {
		if err := validateNonImageGlob(glob); err != nil {
			return ciRehearsalPolicy{}, fmt.Errorf("%s: %w", name, err)
		}
		if seen[glob] {
			return ciRehearsalPolicy{}, fmt.Errorf("%s declares duplicate non_image_paths entry %q", name, glob)
		}
		seen[glob] = true
	}
	return p, nil
}

// TestThisRepositoryDeclaresCIRehearsalPolicy checks .sandbox/ci-rehearsal.yaml
// parses strictly with schema_version: 1, valid non-duplicate glob patterns,
// expected non-image paths, and zero private/estate domain suffixes.
func TestThisRepositoryDeclaresCIRehearsalPolicy(t *testing.T) {
	b, err := os.ReadFile("../../.sandbox/ci-rehearsal.yaml")
	if err != nil {
		t.Fatal(err)
	}
	p, err := validateCIRehearsalPolicy(".sandbox/ci-rehearsal.yaml", b)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		"deploy/kind/**",
		"e2e/**",
		"**/*_test.go",
		"**/tests/**",
		".github/**",
		".ael/**",
		"docs/**",
		"specs/**",
		"sortie/**",
		"*.md",
		"LICENSE*",
	}
	for _, entry := range want {
		if !slices.Contains(p.NonImagePaths, entry) {
			t.Errorf(".sandbox/ci-rehearsal.yaml missing expected non_image_paths entry %q", entry)
		}
	}
}

func TestValidateCIRehearsalPolicyRejectsInvalid(t *testing.T) {
	cases := []struct {
		name string
		doc  string
	}{
		{
			name: "wrong schema_version",
			doc:  "schema_version: 2\nnon_image_paths:\n  - \"docs/**\"\n",
		},
		{
			name: "unknown field",
			doc:  "schema_version: 1\nnon_image_paths:\n  - \"docs/**\"\nextra: true\n",
		},
		{
			name: "empty non_image_paths",
			doc:  "schema_version: 1\nnon_image_paths: []\n",
		},
		{
			name: "blank entry",
			doc:  "schema_version: 1\nnon_image_paths:\n  - \"\"\n",
		},
		{
			name: "whitespace entry",
			doc:  "schema_version: 1\nnon_image_paths:\n  - \"docs/ **\"\n",
		},
		{
			name: "duplicate entry",
			doc:  "schema_version: 1\nnon_image_paths:\n  - \"docs/**\"\n  - \"docs/**\"\n",
		},
		{
			name: "absolute path",
			doc:  "schema_version: 1\nnon_image_paths:\n  - \"/docs/**\"\n",
		},
		{
			name: "parent traversal",
			doc:  "schema_version: 1\nnon_image_paths:\n  - \"../docs/**\"\n",
		},
		{
			name: "backslash separator",
			doc:  "schema_version: 1\nnon_image_paths:\n  - \"docs\\\\**\"\n",
		},
		{
			name: "trailing slash",
			doc:  "schema_version: 1\nnon_image_paths:\n  - \"docs/\"\n",
		},
		{
			name: "triple star",
			doc:  "schema_version: 1\nnon_image_paths:\n  - \"docs/***\"\n",
		},
		{
			name: "malformed glob bracket",
			doc:  "schema_version: 1\nnon_image_paths:\n  - \"docs/[abc\"\n",
		},
		{
			name: "private domain suffix",
			doc:  "schema_version: 1\nnon_image_paths:\n  - \"host." + "la" + "b/**\"\n",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := validateCIRehearsalPolicy(tc.name, []byte(tc.doc)); err == nil {
				t.Errorf("expected error for %s, got nil", tc.name)
			}
		})
	}
}
