package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
)

type seededRepo struct {
	owner   string
	name    string
	message string
	files   map[string]string
}

func defaultSeededRepos() []seededRepo {
	return []seededRepo{
		{
			owner:   "demo",
			name:    "sample-app",
			message: "seed demo/sample-app",
			files: map[string]string{
				"README.md": `# Sample App

Deterministic demo Go repository hosted by local ` + "`fake-git`" + ` for interactive and E2E testing.

## Running Tests

` + "```bash\ngo test ./...\n```\n",
				".gitignore": `.sortie/
*.test
*.out
.DS_Store
`,
				"go.mod": `module example.com/sample-app

go 1.26
`,
				"app.go": `package sampleapp

import "strings"

// Greet returns a deterministic greeting for name (defaulting to "world").
func Greet(name string) string {
	clean := strings.TrimSpace(name)
	if clean == "" {
		clean = "world"
	}
	return "Hello, " + clean + "!"
}
`,
				"app_test.go": `package sampleapp

import "testing"

func TestGreet(t *testing.T) {
	if got := Greet(""); got != "Hello, world!" {
		t.Fatalf("Greet(\"\") = %q, want %q", got, "Hello, world!")
	}
	if got := Greet("developer"); got != "Hello, developer!" {
		t.Fatalf("Greet(\"developer\") = %q, want %q", got, "Hello, developer!")
	}
}
`,
			},
		},
		{
			owner:   "demo",
			name:    "sample-specs",
			message: "seed demo/sample-specs OpenSpec planning store",
			files: map[string]string{
				"goals.yaml": `schema_version: 1
node: ao-dev
autonomy_defaults:
  default_work_class: autonomous-feature
  allowed_work_classes: [autonomous-feature, bugfix, maintenance, spec-hygiene, docs, research-spike]
  max_spawns_per_tick: 1
  max_open_prs: 4
  max_spawn_depth: 2
  failure_cooldown: 45m
  rejection_cooldown: 7d
  dry_run: true
  review_mode: criteria
goals:
  - id: goal-demo-greeting
    priority: 50
    status: active
    default_work_class: autonomous-feature
    outcome: Deliver deterministic demo greeting capability in demo/sample-app.
    linked_changes:
      - demo-greeting
    repository: demo/sample-app
`,
				"openspec/config.yaml": "schema: spec-driven-planned\n",
				"openspec/plan.yaml": `schema_version: 1
changes:
  - name: demo-greeting
    depends_on: []
`,
				"openspec/schemas/planning/plan.schema.json":      planSchemaJSON,
				"openspec/schemas/planning/breakdown.schema.json": breakdownSchemaJSON,
				"openspec/changes/demo-greeting/proposal.md": `# Change: Demo Greeting

## Why

Provide an immediately visible, ready-to-approve OpenSpec change and story in the local development stack so contributors and automated E2E suites can exercise approval, dispatch, sandbox execution, and PR shipping offline.

## What Changes

- Add a documented greeting output capability to ` + "`demo/sample-app`" + `.

## Impact

- Affected repositories: ` + "`demo/sample-app`" + `
`,
				"openspec/changes/demo-greeting/design.md": `# Design: Demo Greeting

Keep the greeting implementation deterministic, dependency-free, and covered by fast Go unit tests in ` + "`demo/sample-app`" + `.
`,
				"openspec/changes/demo-greeting/specs/greeting/spec.md": `# greeting Specification

## ADDED Requirements

### Requirement: Personalized Greeting
The ` + "`demo/sample-app`" + ` package MUST expose a deterministic greeting helper covered by passing unit tests.

#### Scenario: Named and default greetings
- **GIVEN** the ` + "`demo/sample-app`" + ` Go package
- **WHEN** ` + "`Greet`" + ` is called with an empty string or a caller name
- **THEN** it returns ` + "`Hello, world!`" + ` or ` + "`Hello, <name>!`" + ` deterministically
- **AND** ` + "`go test ./...`" + ` passes.
`,
				"openspec/changes/demo-greeting/tasks.md": `## 1. Greeting

- [ ] 1.1 Update demo/sample-app greeting documentation and verify unit tests pass
`,
				"openspec/changes/demo-greeting/breakdown.yaml": `schema_version: 1
repository: demo/sample-app
deliverables:
  - id: add-greeting
    title: Add personalized greeting output to sample-app
    kind: story
    repository: demo/sample-app
    review: human
    depends_on: []
    covers:
      - "greeting#Personalized Greeting"
    acceptance_criteria:
      - "demo/sample-app provides deterministic greeting output and passing Go unit tests."
`,
			},
		},
	}
}

func (s *Server) seedDefaults(ctx context.Context) error {
	for _, repo := range defaultSeededRepos() {
		barePath := s.bareRepoPath(repo.owner, repo.name)
		if _, err := os.Stat(filepath.Join(barePath, "HEAD")); err == nil {
			continue
		}
		if err := s.initAndSeedRepo(ctx, repo); err != nil {
			return fmt.Errorf("seed %s/%s: %w", repo.owner, repo.name, err)
		}
	}
	return nil
}

func (s *Server) initAndSeedRepo(ctx context.Context, repo seededRepo) error {
	barePath, err := s.ensureBareRepo(ctx, repo.owner, repo.name)
	if err != nil {
		return err
	}
	tmpWork, err := os.MkdirTemp("", "fake-git-seed-*")
	if err != nil {
		return fmt.Errorf("create seed temp dir: %w", err)
	}
	defer func() { _ = os.RemoveAll(tmpWork) }()

	if _, err := s.runGit(ctx, tmpWork, "init", "--quiet", "--initial-branch=main"); err != nil {
		return fmt.Errorf("git init seed worktree: %w", err)
	}
	for rel, content := range repo.files {
		full := filepath.Join(tmpWork, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(full), 0o750); err != nil {
			return fmt.Errorf("mkdir %s: %w", rel, err)
		}
		if err := os.WriteFile(full, []byte(content), 0o600); err != nil {
			return fmt.Errorf("write %s: %w", rel, err)
		}
	}
	if _, err := s.runGit(ctx, tmpWork, "add", "."); err != nil {
		return fmt.Errorf("git add: %w", err)
	}
	if _, err := s.runGit(ctx, tmpWork, "commit", "--quiet", "-m", repo.message); err != nil {
		return fmt.Errorf("git commit: %w", err)
	}
	if _, err := s.runGit(ctx, tmpWork, "remote", "add", "origin", barePath); err != nil {
		return fmt.Errorf("git remote add: %w", err)
	}
	if _, err := s.runGit(ctx, tmpWork, "push", "--quiet", "origin", "main:refs/heads/main"); err != nil {
		return fmt.Errorf("git push seed main: %w", err)
	}
	return nil
}

const planSchemaJSON = `{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "title": "Spec store plan of plans",
  "description": "The order between a spec store's changes. Lives at openspec/plan.yaml. It is the epic-level graph.",
  "type": "object",
  "additionalProperties": false,
  "required": ["schema_version", "changes"],
  "properties": {
    "schema_version": {
      "description": "Version of this format. Readers refuse versions they do not support.",
      "const": 1
    },
    "changes": {
      "type": "array",
      "items": { "$ref": "#/$defs/change" }
    }
  },
  "$defs": {
    "change_name": {
      "type": "string",
      "pattern": "^[a-z0-9]+(-[a-z0-9]+)*$"
    },
    "change": {
      "type": "object",
      "additionalProperties": false,
      "required": ["name", "depends_on"],
      "properties": {
        "name": {
          "description": "An active change in the store.",
          "$ref": "#/$defs/change_name"
        },
        "depends_on": {
          "description": "Changes that must finish before this one.",
          "type": "array",
          "uniqueItems": true,
          "items": { "$ref": "#/$defs/change_name" }
        }
      }
    }
  }
}
`

const breakdownSchemaJSON = `{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "title": "OpenSpec change breakdown",
  "description": "The deliverables of one OpenSpec change and the dependencies among them. Lives at openspec/changes/<change>/breakdown.yaml.",
  "type": "object",
  "additionalProperties": false,
  "required": ["schema_version", "deliverables"],
  "properties": {
    "schema_version": {
      "description": "Version of this format. Readers refuse versions they do not support.",
      "const": 1
    },
    "status": {
      "enum": ["draft", "approved"]
    },
    "repository": {
      "$ref": "#/$defs/repo_ref"
    },
    "approved_digest": {
      "type": "string",
      "pattern": "^sha256:[0-9a-f]{64}$"
    },
    "deliverables": {
      "type": "array",
      "items": { "$ref": "#/$defs/deliverable" }
    }
  },
  "$defs": {
    "kebab": {
      "type": "string",
      "pattern": "^[a-z0-9]+(-[a-z0-9]+)*$"
    },
    "repo_ref": {
      "type": "string",
      "pattern": "^([a-z0-9]+(-[a-z0-9]+)*/)?[a-z0-9]+(-[a-z0-9]+)*$"
    },
    "deliverable_ref": {
      "type": "string",
      "pattern": "^([a-z0-9]+(-[a-z0-9]+)*/)?[a-z0-9]+(-[a-z0-9]+)*$"
    },
    "pull_request": {
      "type": "string",
      "pattern": "^[A-Za-z0-9](?:[A-Za-z0-9-]*[A-Za-z0-9])?/[A-Za-z0-9._-]+#[1-9][0-9]*$"
    },
    "requirement_ref": {
      "type": "string",
      "pattern": "^[a-z0-9][a-z0-9/_-]*#\\S.*$"
    },
    "deliverable": {
      "type": "object",
      "additionalProperties": false,
      "required": ["id", "title", "kind", "depends_on", "covers", "acceptance_criteria"],
      "properties": {
        "id": { "$ref": "#/$defs/kebab" },
        "title": { "type": "string", "minLength": 1 },
        "kind": { "enum": ["story", "enabler"] },
        "depends_on": {
          "type": "array",
          "uniqueItems": true,
          "items": { "$ref": "#/$defs/deliverable_ref" }
        },
        "covers": {
          "type": "array",
          "uniqueItems": true,
          "items": { "$ref": "#/$defs/requirement_ref" }
        },
        "acceptance_criteria": {
          "type": "array",
          "minItems": 1,
          "items": { "type": "string", "minLength": 1 }
        },
        "notes": { "type": "string" },
        "review": {
          "enum": ["human", "criteria", "ui"]
        },
        "supersedes": {
          "$ref": "#/$defs/deliverable_ref"
        },
        "repository": {
          "$ref": "#/$defs/repo_ref"
        },
        "delivered_by": {
          "type": "array",
          "minItems": 1,
          "uniqueItems": true,
          "items": { "$ref": "#/$defs/pull_request" }
        }
      }
    }
  }
}
`
