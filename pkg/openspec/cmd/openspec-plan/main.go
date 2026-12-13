// Command openspec-plan validates an OpenSpec planning store and emits its
// canonical change/story DAG in pure Go with zero Node.js, SSH, or forge
// dependencies.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"

	"github.com/ortusnova/agentic-orchestration/pkg/openspec"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		printUsage(stderr)
		return 2
	}
	switch args[0] {
	case "validate":
		return runValidate(args[1:], stdout, stderr)
	case "graph":
		return runGraph(args[1:], stdout, stderr)
	case "-h", "--help", "help":
		printUsage(stdout)
		return 0
	default:
		_, _ = fmt.Fprintf(stderr, "openspec-plan: unknown command %q\n", args[0])
		printUsage(stderr)
		return 2
	}
}

func printUsage(w io.Writer) {
	_, _ = fmt.Fprintln(w, "Usage:")
	_, _ = fmt.Fprintln(w, "  openspec-plan validate [--store .] [--json]")
	_, _ = fmt.Fprintln(w, "  openspec-plan graph [--store .] [-o FILE]")
}

type validateJSONOutput struct {
	OK           bool                 `json:"ok"`
	SourceDigest string               `json:"source_digest,omitempty"`
	Errors       []openspec.PlanError `json:"errors"`
	GoalsDrift   *openspec.GoalsDrift `json:"goals_drift,omitempty"`
}

func runValidate(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("validate", flag.ContinueOnError)
	fs.SetOutput(stderr)
	storeDir := fs.String("store", ".", "path to OpenSpec store root")
	asJSON := fs.Bool("json", false, "emit machine-readable JSON output")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() != 0 {
		_, _ = fmt.Fprintf(stderr, "openspec-plan validate: unexpected arguments: %v\n", fs.Args())
		return 2
	}

	res, err := openspec.Validate(*storeDir)
	if err != nil {
		if *asJSON {
			out := validateJSONOutput{
				OK: false,
				Errors: []openspec.PlanError{{
					Code:    "load_error",
					Message: err.Error(),
					Members: []string{},
				}},
			}
			_ = writeJSON(stdout, out)
		} else {
			_, _ = fmt.Fprintf(stderr, "error: %v\n", err)
		}
		return 1
	}

	if *asJSON {
		out := validateJSONOutput{
			OK:         res.OK(),
			Errors:     res.Errors,
			GoalsDrift: res.GoalsDrift,
		}
		if res.Graph != nil {
			out.SourceDigest = res.Graph.SourceDigest
		}
		if err := writeJSON(stdout, out); err != nil {
			_, _ = fmt.Fprintf(stderr, "error encoding JSON: %v\n", err)
			return 1
		}
		if !res.OK() {
			return 1
		}
		return 0
	}

	if !res.OK() {
		for _, e := range res.Errors {
			_, _ = fmt.Fprintln(stderr, e.String())
		}
		return 1
	}
	_, _ = fmt.Fprintf(stdout, "valid (%d nodes, source_digest=%s)\n", len(res.Graph.Nodes), res.Graph.SourceDigest)
	return 0
}

func runGraph(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("graph", flag.ContinueOnError)
	fs.SetOutput(stderr)
	storeDir := fs.String("store", ".", "path to OpenSpec store root")
	outFile := fs.String("o", "", "write graph JSON to FILE instead of stdout")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() != 0 {
		_, _ = fmt.Fprintf(stderr, "openspec-plan graph: unexpected arguments: %v\n", fs.Args())
		return 2
	}

	res, err := openspec.Validate(*storeDir)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "error: %v\n", err)
		return 1
	}
	if !res.OK() {
		for _, e := range res.Errors {
			_, _ = fmt.Fprintln(stderr, e.String())
		}
		return 1
	}

	raw, err := json.MarshalIndent(res.Graph, "", "  ")
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "error encoding graph: %v\n", err)
		return 1
	}
	raw = append(raw, '\n')

	if *outFile != "" {
		if err := os.WriteFile(*outFile, raw, 0o600); err != nil { // #nosec G304 G703 -- operator-specified output file
			_, _ = fmt.Fprintf(stderr, "error writing %s: %v\n", *outFile, err)
			return 1
		}
		return 0
	}
	_, err = stdout.Write(raw)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "error writing stdout: %v\n", err)
		return 1
	}
	return 0
}

func writeJSON(w io.Writer, v any) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	enc.SetEscapeHTML(false)
	return enc.Encode(v)
}
