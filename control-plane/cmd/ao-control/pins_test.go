package main

import (
	"bufio"
	"bytes"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

var (
	dockerfileFromLine = regexp.MustCompile(`(?i)^FROM\s+(?:--\S+\s+)*(\S+)`)
	dockerfileCopyLine = regexp.MustCompile(`(?i)^COPY\s+(.*)$`)
	digestPinnedRef    = regexp.MustCompile(`^[^@\s]+:[^@\s/]+@sha256:[0-9a-f]{64}$`)
)

// dockerfileBaseImages returns the base image of every FROM line in file that
// is neither `scratch` nor an alias of an earlier stage in the same file.
func dockerfileBaseImages(file string) ([]string, error) {
	raw, err := os.ReadFile(file)
	if err != nil {
		return nil, err
	}
	stages := map[string]bool{}
	var out []string
	sc := bufio.NewScanner(bytes.NewReader(raw))
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		m := dockerfileFromLine.FindStringSubmatch(line)
		if m == nil {
			continue
		}
		ref := m[1]
		lower := strings.ToLower(ref)
		if lower != "scratch" && !stages[lower] {
			out = append(out, ref)
		}
		if fields := strings.Fields(line); len(fields) >= 4 && strings.EqualFold(fields[len(fields)-2], "AS") {
			stages[strings.ToLower(fields[len(fields)-1])] = true
		}
	}
	return out, sc.Err()
}

// isDigestPinned reports whether ref pins an image tag to a SHA-256 digest.
func isDigestPinned(ref string) bool {
	return digestPinnedRef.MatchString(ref)
}

// TestBaseImagesPinned enforces that every Dockerfile under
// control-plane/images/ pins every external FROM base image by full
// tag@sha256:<64-hex> digest (excluding `scratch` and intra-file stage
// aliases). Relocated from control-plane/internal/compose so base-image digest
// enforcement survives compose retirement.
func TestBaseImagesPinned(t *testing.T) {
	files, err := filepath.Glob("../../images/*.Dockerfile")
	if err != nil || len(files) == 0 {
		t.Fatalf("no Dockerfiles found under control-plane/images/: %v", err)
	}
	slices.Sort(files)

	seen := map[string]bool{}
	for _, f := range files {
		baseName := filepath.Base(f)
		seen[baseName] = true
		bases, err := dockerfileBaseImages(f)
		if err != nil {
			t.Fatalf("parse %s: %v", baseName, err)
		}
		if len(bases) == 0 {
			t.Errorf("%s has no external base image", baseName)
		}
		for _, b := range bases {
			if !isDigestPinned(b) {
				t.Errorf("%s: base %s is not pinned by digest", baseName, b)
			}
		}
	}

	for _, required := range []string{
		"ao-control.Dockerfile",
		"ao-acp.Dockerfile",
		"worker-daemon.Dockerfile",
		"org-context.Dockerfile",
		"ao-sandbox.Dockerfile",
	} {
		if !seen[required] {
			t.Errorf("expected required Dockerfile %s under control-plane/images/", required)
		}
	}
}

func TestDockerfilePinParserAndRejectsUnpinned(t *testing.T) {
	dir := t.TempDir()
	df := filepath.Join(dir, "sample.Dockerfile")
	content := strings.Join([]string{
		"FROM --platform=$BUILDPLATFORM docker.io/library/golang:1.27.4-bookworm@sha256:" + strings.Repeat("a", 64) + " AS builder",
		"FROM builder AS intermediate",
		"FROM scratch",
		"FROM docker.io/library/debian:bookworm-slim",
		"FROM docker.io/library/debian@sha256:" + strings.Repeat("b", 64),
	}, "\n") + "\n"
	if err := os.WriteFile(df, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}

	bases, err := dockerfileBaseImages(df)
	if err != nil {
		t.Fatalf("dockerfileBaseImages: %v", err)
	}
	if len(bases) != 3 {
		t.Fatalf("bases = %v (len %d), want 3 (skipping stage alias and scratch)", bases, len(bases))
	}
	if !isDigestPinned(bases[0]) {
		t.Errorf("expected %s to be pinned", bases[0])
	}
	if isDigestPinned(bases[1]) {
		t.Errorf("expected untagged-digest %s to fail pin check", bases[1])
	}
	if isDigestPinned(bases[2]) {
		t.Errorf("expected tagless digest %s to fail pin check", bases[2])
	}
}

// TestLeanDockerfilesContracts verifies the structural and security invariants
// of the lean production Dockerfiles and confirms every build-context COPY
// source resolves in the repository root.
func TestLeanDockerfilesContracts(t *testing.T) {
	repoRoot, err := filepath.Abs("../../..")
	if err != nil {
		t.Fatal(err)
	}
	imagesDir := filepath.Join(repoRoot, "control-plane", "images")

	readDF := func(name string) string {
		t.Helper()
		b, err := os.ReadFile(filepath.Join(imagesDir, name))
		if err != nil {
			t.Fatalf("read %s: %v", name, err)
		}
		return string(b)
	}

	// 1. ao-control.Dockerfile: embedded Vite dist, static ao-control (with /staged fast-path), unmodified nono, zero Python/Node/SSH in final stage.
	aoControl := readDF("ao-control.Dockerfile")
	for _, want := range []string{
		"COPY --from=frontend /src/workbench/frontend/dist/ control-plane/internal/web_ui/dist/",
		"[ -x /staged/ao-control ]",
		"COPY --from=nono /usr/bin/nono /usr/local/bin/nono",
		"ghcr.io/nolabs-ai/nono:",
		"USER 10001:10001",
		"EXPOSE 8793 7691",
		`ENTRYPOINT ["/usr/local/bin/ao-control"]`,
		`CMD ["--role=control"]`,
	} {
		if !strings.Contains(aoControl, want) {
			t.Errorf("ao-control.Dockerfile missing %q", want)
		}
	}
	finalAOControl := stripComments(lastFromStage(aoControl))
	for _, forbidden := range []string{"openssh-client", "python3", "nodejs", "npm"} {
		if strings.Contains(finalAOControl, forbidden) {
			t.Errorf("ao-control.Dockerfile final stage must not contain %q", forbidden)
		}
	}

	// 2. ao-acp.Dockerfile: pinned Node + pi-coding-agent + multi-arch SHA512-verified agy + ao-control --role=acp.
	aoACP := readDF("ao-acp.Dockerfile")
	for _, want := range []string{
		"@earendil-works/pi-coding-agent@",
		"ARG TARGETARCH",
		"AGY_AMD64_SHA512=",
		"AGY_ARM64_SHA512=",
		"sha512sum -c -",
		"/usr/local/bin/agy",
		"USER 10001:10001",
		"/var/lib/acp-gateway",
		"/run/acp-gateway/creds",
		"EXPOSE 7692",
		`ENTRYPOINT ["/usr/local/bin/ao-control"]`,
		`CMD ["--role=acp"]`,
	} {
		if !strings.Contains(aoACP, want) {
			t.Errorf("ao-acp.Dockerfile missing %q", want)
		}
	}

	// 3. worker-daemon.Dockerfile: static worker-daemon, ca-certificates + git, zero openssh-client or cp-probe.
	workerDF := readDF("worker-daemon.Dockerfile")
	for _, want := range []string{
		"./cmd/worker-daemon",
		"ca-certificates git",
		"USER 10001:10001",
		`ENTRYPOINT ["/usr/local/bin/worker-daemon"]`,
	} {
		if !strings.Contains(workerDF, want) {
			t.Errorf("worker-daemon.Dockerfile missing %q", want)
		}
	}
	workerBody := stripComments(workerDF)
	for _, forbidden := range []string{"openssh-client", "cp-probe"} {
		if strings.Contains(workerBody, forbidden) {
			t.Errorf("worker-daemon.Dockerfile must not contain %q", forbidden)
		}
	}

	// 4. org-context.Dockerfile: standalone static pure-Go binary, zero Python/uv,
	// zero coupling to control-plane/ or pkg/{workclass,openspec} (only shared stdlib pkg/{httpx,secret}).
	orgCtxDF := readDF("org-context.Dockerfile")
	orgCtxBody := stripComments(orgCtxDF)
	for _, want := range []string{
		"COPY pkg/httpx/ pkg/httpx/",
		"COPY pkg/secret/ pkg/secret/",
		"./cmd/org-context",
		"ca-certificates git",
		"USER 10001:10001",
		`ENTRYPOINT ["/usr/local/bin/org-context"]`,
	} {
		if !strings.Contains(orgCtxBody, want) {
			t.Errorf("org-context.Dockerfile missing %q", want)
		}
	}
	for _, forbidden := range []string{"python3", "uv ", "cp-probe", "COPY pkg/ ", "COPY pkg/workclass", "COPY pkg/openspec", "COPY control-plane/"} {
		if strings.Contains(orgCtxBody, forbidden) {
			t.Errorf("org-context.Dockerfile must not contain %q", forbidden)
		}
	}

	// 5. ao-sandbox.Dockerfile: non-root UID 1000, dev toolchain, pinned SHA256 uv, zero SSH or cp-probe.
	sandboxBody := stripComments(readDF("ao-sandbox.Dockerfile"))
	for _, want := range []string{
		"USER 1000:1000",
		"WORKDIR /workspace",
		"COPY --from=go /usr/local/go /usr/local/go",
		"COPY --from=node /usr/local/bin/node /usr/local/bin/node",
		"git",
		"ripgrep",
		"shellcheck",
		"ARG UV_VERSION=",
		"ARG UV_SHA256_AMD64=",
		"ARG UV_SHA256_ARM64=",
		"sha256sum -c -",
	} {
		if !strings.Contains(sandboxBody, want) {
			t.Errorf("ao-sandbox.Dockerfile missing %q", want)
		}
	}
	for _, forbidden := range []string{"openssh-client", "cp-probe", "uv>=0.9"} {
		if strings.Contains(sandboxBody, forbidden) {
			t.Errorf("ao-sandbox.Dockerfile must not contain %q", forbidden)
		}
	}

	// 6. Verify every context-level COPY source path in all 5 Dockerfiles exists in repo root.
	for _, name := range []string{
		"ao-control.Dockerfile",
		"ao-acp.Dockerfile",
		"worker-daemon.Dockerfile",
		"org-context.Dockerfile",
		"ao-sandbox.Dockerfile",
	} {
		content := readDF(name)
		for line := range strings.SplitSeq(content, "\n") {
			trimmed := strings.TrimSpace(line)
			m := dockerfileCopyLine.FindStringSubmatch(trimmed)
			if m == nil {
				continue
			}
			fields := strings.Fields(m[1])
			fromStage := false
			var positional []string
			for _, f := range fields {
				if strings.HasPrefix(f, "--from=") {
					fromStage = true
					continue
				}
				if strings.HasPrefix(f, "--") {
					continue
				}
				positional = append(positional, f)
			}
			if fromStage || len(positional) < 2 {
				continue
			}
			for _, src := range positional[:len(positional)-1] {
				pattern := filepath.Join(repoRoot, filepath.FromSlash(src))
				matches, err := filepath.Glob(pattern)
				if err != nil || len(matches) == 0 {
					t.Errorf("%s: COPY source %q does not match any path in repo root (%s)", name, src, repoRoot)
				}
			}
		}
	}
}

func lastFromStage(content string) string {
	idx := -1
	offset := 0
	for line := range strings.SplitSeq(content, "\n") {
		if dockerfileFromLine.MatchString(strings.TrimSpace(line)) {
			idx = offset
		}
		offset += len(line) + 1
	}
	if idx < 0 {
		return content
	}
	return content[idx:]
}

func stripComments(content string) string {
	var b strings.Builder
	for line := range strings.SplitSeq(content, "\n") {
		if strings.HasPrefix(strings.TrimSpace(line), "#") {
			continue
		}
		b.WriteString(line)
		b.WriteByte('\n')
	}
	return b.String()
}
