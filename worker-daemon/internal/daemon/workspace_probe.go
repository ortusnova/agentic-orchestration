package daemon

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/protocol"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/stdio"
)

const (
	workspaceProbeTimeout = 10 * time.Second
	wipCaptureTimeout     = 20 * time.Second
	maxProbeStdoutBytes   = 512 << 10
	maxWIPCandidates      = 4096
	maxWIPSummaryPaths    = 32
	wipExecBatchSize      = 150
	wipExcludeEnvVar      = "SORTIE_WIP_EXCLUDE"
)

// workspaceProbeScript runs read-only checks inside machine.GuestWorkspace
// via machine.Machine.Exec with zero host git assumptions and without taking
// optional git locks.
//
// Positional arguments:
//
//	$1 = seed tip commit SHA (may be empty)
//	$2 = issue branch name (may be empty)
//	$3 = max recent commit subjects
const workspaceProbeScript = `
set -u
export GIT_OPTIONAL_LOCKS=0

seed_tip="${1:-}"
branch="${2:-}"
max_commits="${3:-16}"

has_pr=0; [ -f .sortie/pr.json ] && has_pr=1
has_criteria=0; [ -f .sortie/criteria.json ] && has_criteria=1
has_status=0; [ -f .sortie/status ] && has_status=1
printf 'SORTIE=%s,%s,%s\n' "$has_pr" "$has_criteria" "$has_status"

head_sha="$(git rev-parse -q --verify HEAD 2>/dev/null || true)"
printf 'HEAD=%s\n' "$head_sha"

target="$head_sha"
if [ -z "$target" ] && [ -n "$branch" ]; then
	target="$(git rev-parse -q --verify "refs/heads/$branch^{commit}" 2>/dev/null || true)"
fi

ahead=0
if [ -n "$seed_tip" ] && [ -n "$target" ] && git rev-parse -q --verify "$seed_tip^{commit}" >/dev/null 2>&1; then
	ahead="$(git rev-list --count "$seed_tip..$target" 2>/dev/null || printf '0')"
fi
printf 'AHEAD=%s\n' "$ahead"

if [ "$ahead" -gt 0 ] 2>/dev/null && [ -n "$seed_tip" ] && [ -n "$target" ]; then
	git log -n "$max_commits" --format='C:%s' "$seed_tip..$target" 2>/dev/null || true
fi

printf 'STATUS_BEGIN\n'
git status --porcelain=v1 -z --untracked-files=all --no-renames 2>/dev/null || \
	git status --porcelain=v1 -z --untracked-files=all 2>/dev/null || true
`

// wipCaptureScript generates a git-apply-compatible stream of per-file unified
// diffs inside machine.GuestWorkspace using a temporary GIT_INDEX_FILE, never
// mutating /workspace/.git/index.
//
// Positional arguments:
//
//	$1     = maximum patch byte budget for this batch
//	$2..$N = candidate relative paths to inspect
//
// Output framing on stdout:
//
//	E <path_len>\n<path>                 excluded (binary or directory)
//	T <path_len>\n<path>                 truncated (exceeds remaining byte budget)
//	D <path_len> <diff_len>\n<path><diff> included clean unified diff for <path>
const wipCaptureScript = `
set -eu
export GIT_OPTIONAL_LOCKS=0
export GIT_LITERAL_PATHSPECS=1

max_bytes="${1:-0}"
shift

tmpidx="$(mktemp /tmp/sortie-wip-index.XXXXXX)"
tmpdiff="$(mktemp /tmp/sortie-wip-diff.XXXXXX)"
trap 'rm -f "$tmpidx" "$tmpdiff"' EXIT
rm -f "$tmpidx"
export GIT_INDEX_FILE="$tmpidx"

empty_tree="4b825dc642cb6eb9a060e54bf8d69288fbee4904"
base="$empty_tree"
if git rev-parse -q --verify HEAD >/dev/null 2>&1; then
	base="HEAD"
	git read-tree HEAD
fi

tab="$(printf '\t')"

is_binary_file() {
	[ -f "$1" ] && [ ! -L "$1" ] || return 1
	total="$(head -c 8192 "$1" | wc -c | tr -d '[:space:]')"
	[ "$total" -gt 0 ] 2>/dev/null || return 1
	nonul="$(head -c 8192 "$1" | LC_ALL=C tr -d '\000' | wc -c | tr -d '[:space:]')"
	[ "$total" -ne "$nonul" ]
}

used=0
for p in "$@"; do
	plen="$(printf '%s' "$p" | wc -c | tr -d '[:space:]')"
	if [ -d "./$p" ] && [ ! -L "./$p" ]; then
		printf 'E %s\n%s' "$plen" "$p"
		continue
	fi
	if [ -f "./$p" ] && [ ! -L "./$p" ]; then
		if is_binary_file "./$p"; then
			printf 'E %s\n%s' "$plen" "$p"
			continue
		fi
		fsize="$(wc -c < "./$p" | tr -d '[:space:]')"
		if [ "$fsize" -gt "$max_bytes" ] 2>/dev/null; then
			if [ "$fsize" -gt 16777216 ] 2>/dev/null || ! git ls-files --error-unmatch -- "$p" >/dev/null 2>&1; then
				printf 'T %s\n%s' "$plen" "$p"
				continue
			fi
		fi
	fi
	if [ -e "./$p" ] || [ -L "./$p" ]; then
		if ! git add -f -- "$p" >/dev/null 2>&1; then
			printf 'E %s\n%s' "$plen" "$p"
			continue
		fi
	else
		git rm --cached --ignore-unmatch -q -- "$p" >/dev/null 2>&1 || true
	fi
	numstat="$(git diff --cached --numstat --no-renames "$base" -- "$p" 2>/dev/null || true)"
	case "$numstat" in
		"-${tab}-${tab}"*)
			printf 'E %s\n%s' "$plen" "$p"
			continue
			;;
	esac
	git -c diff.noprefix=false -c diff.mnemonicPrefix=false -c diff.relative=false diff --cached --no-color --no-ext-diff --no-textconv --no-renames "$base" -- "$p" > "$tmpdiff" 2>/dev/null || true
	dlen="$(wc -c < "$tmpdiff" | tr -d '[:space:]')"
	if [ -z "$dlen" ] || [ "$dlen" -eq 0 ] 2>/dev/null; then
		continue
	fi
	if [ $((used + dlen)) -gt "$max_bytes" ] 2>/dev/null; then
		printf 'T %s\n%s' "$plen" "$p"
		continue
	fi
	used=$((used + dlen))
	printf 'D %s %s\n%s' "$plen" "$dlen" "$p"
	cat "$tmpdiff"
	: > "$tmpdiff"
done
`

// probeWorkspace runs a lightweight, read-only /workspace state probe strictly
// inside machine.GuestWorkspace via machine.Machine.Exec.
func probeWorkspace(ctx context.Context, m machine.Machine, s seed) protocol.WorkspaceState {
	st, _ := probeWorkspaceDetail(ctx, m, s)
	return st
}

// probeWorkspaceDetail runs the /workspace probe and returns both the bounded
// WorkspaceState and the full list of dirty/untracked candidate paths (up to
// maxWIPCandidates) for optional WIP patch capture.
func probeWorkspaceDetail(ctx context.Context, m machine.Machine, s seed) (protocol.WorkspaceState, []string) {
	st := protocol.WorkspaceState{Branch: s.Branch}
	if m == nil {
		st.ProbeError = "machine is not running"
		return st, nil
	}
	pctx, cancel := context.WithTimeout(ctx, workspaceProbeTimeout)
	defer cancel()

	var out, errOut bytes.Buffer
	code, err := m.Exec(pctx, machine.Exec{
		Argv: []string{
			"sh", "-c", workspaceProbeScript, "sh",
			s.Tip, s.Branch, strconv.Itoa(protocol.MaxWorkspaceProbeCommits),
		},
		Workdir: machine.GuestWorkspace,
		Stdout:  &limited{w: &out, n: maxProbeStdoutBytes},
		Stderr:  &limited{w: &errOut, n: 4096},
	})
	if err != nil {
		st.ProbeError = fmt.Sprintf("workspace probe exec: %v", err)
		return st, nil
	}
	if code != 0 {
		msg := strings.TrimSpace(errOut.String())
		if msg == "" {
			msg = fmt.Sprintf("exit status %d", code)
		}
		st.ProbeError = "workspace probe: " + msg
		return st, nil
	}
	return parseWorkspaceProbeOutput(out.Bytes(), s.Branch)
}

func parseWorkspaceProbeOutput(raw []byte, branch string) (protocol.WorkspaceState, []string) {
	st := protocol.WorkspaceState{Branch: branch}
	var headerBytes, statusBytes []byte
	if bytes.HasPrefix(raw, []byte("STATUS_BEGIN\n")) {
		statusBytes = raw[len("STATUS_BEGIN\n"):]
	} else {
		headerBytes, statusBytes, _ = bytes.Cut(raw, []byte("\nSTATUS_BEGIN\n"))
	}

	for line := range strings.SplitSeq(string(headerBytes), "\n") {
		line = strings.TrimSuffix(line, "\r")
		switch {
		case strings.HasPrefix(line, "SORTIE="):
			parts := strings.Split(strings.TrimPrefix(line, "SORTIE="), ",")
			if len(parts) >= 3 {
				st.HasPR = parts[0] == "1"
				st.HasCriteria = parts[1] == "1"
				st.HasStatus = parts[2] == "1"
			}
		case strings.HasPrefix(line, "HEAD="):
			st.HeadSHA = strings.TrimSpace(strings.TrimPrefix(line, "HEAD="))
		case strings.HasPrefix(line, "AHEAD="):
			if n, err := strconv.Atoi(strings.TrimSpace(strings.TrimPrefix(line, "AHEAD="))); err == nil && n >= 0 {
				st.CommitsAhead = n
			}
		case strings.HasPrefix(line, "C:"):
			if len(st.RecentCommits) < protocol.MaxWorkspaceProbeCommits {
				subj := truncateUTF8(strings.TrimPrefix(line, "C:"), protocol.MaxWorkspaceProbeSubjectLen)
				st.RecentCommits = append(st.RecentCommits, subj)
			}
		}
	}

	var candidates []string
	seen := map[string]struct{}{}
	entries := bytes.Split(statusBytes, []byte{0})
	for i := 0; i < len(entries); i++ {
		rec := entries[i]
		if len(rec) < 4 || rec[2] != ' ' {
			continue
		}
		x, y := rec[0], rec[1]
		p := strings.TrimPrefix(string(rec[3:]), "./")
		if x == 'R' || x == 'C' || y == 'R' || y == 'C' {
			// Porcelain v1 -z emits a second NUL-terminated original path for renames/copies.
			i++
		}
		if x == '!' && y == '!' {
			continue
		}
		if p == "" || isControlPath(p) {
			continue
		}
		if x == '?' && y == '?' {
			st.UntrackedCount++
			if len(st.UntrackedFiles) < protocol.MaxWorkspaceProbeFiles {
				st.UntrackedFiles = append(st.UntrackedFiles, p)
			}
		} else {
			st.DirtyCount++
			if len(st.DirtyFiles) < protocol.MaxWorkspaceProbeFiles {
				st.DirtyFiles = append(st.DirtyFiles, p)
			}
		}
		if _, dup := seen[p]; !dup && len(candidates) < maxWIPCandidates {
			seen[p] = struct{}{}
			candidates = append(candidates, p)
		}
	}
	return st, candidates
}

// workspaceProbeJSON answers sortie-stdio/3's W frame with a JSON-encoded
// protocol.WorkspaceState guaranteed to fit within stdio.MaxPayload.
func (j *job) workspaceProbeJSON(ctx context.Context, m machine.Machine, s seed) []byte {
	st := probeWorkspace(ctx, m, s)
	b, err := json.Marshal(st)
	if err == nil && len(b) <= stdio.MaxPayload {
		return b
	}
	// Defensive fallback if path names ever push the JSON past MaxPayload:
	// keep exact counts and booleans while trimming lists.
	st.DirtyFiles = nil
	st.UntrackedFiles = nil
	st.RecentCommits = nil
	b, _ = json.Marshal(st)
	return b
}

func truncateUTF8(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	n := 0
	for i := range s {
		if i > maxBytes {
			break
		}
		n = i
	}
	if n == 0 && maxBytes > 0 {
		// Fallback when a single rune exceeds maxBytes.
		_, size := utf8.DecodeRuneInString(s)
		if size <= maxBytes {
			return s[:size]
		}
		return ""
	}
	return s[:n]
}

// isControlPath reports whether p is inside .git/ or .sortie/.
func isControlPath(p string) bool {
	p = strings.TrimPrefix(strings.ReplaceAll(p, "\\", "/"), "./")
	p = strings.TrimSuffix(p, "/")
	return p == ".git" || strings.HasPrefix(p, ".git/") ||
		p == ".sortie" || strings.HasPrefix(p, ".sortie/")
}

var standardArtifactDirs = map[string]struct{}{
	"node_modules":  {},
	"dist":          {},
	"build":         {},
	"target":        {},
	"out":           {},
	"bin":           {},
	"obj":           {},
	".next":         {},
	".nuxt":         {},
	".turbo":        {},
	".cache":        {},
	".parcel-cache": {},
	".pytest_cache": {},
	".mypy_cache":   {},
	".ruff_cache":   {},
	"__pycache__":   {},
	".venv":         {},
	"venv":          {},
	".tox":          {},
	".gradle":       {},
	".terraform":    {},
	"coverage":      {},
	".nyc_output":   {},
}

var standardArtifactExts = map[string]struct{}{
	".o":            {},
	".a":            {},
	".so":           {},
	".dylib":        {},
	".dll":          {},
	".exe":          {},
	".pyc":          {},
	".pyo":          {},
	".pyd":          {},
	".class":        {},
	".jar":          {},
	".war":          {},
	".ear":          {},
	".wasm":         {},
	".tsbuildinfo":  {},
	".map":          {},
	".zip":          {},
	".tar":          {},
	".gz":           {},
	".tgz":          {},
	".bz2":          {},
	".xz":           {},
	".zst":          {},
	".7z":           {},
	".rar":          {},
	".bundle":       {},
	".pack":         {},
	".idx":          {},
	".test":         {},
	".prof":         {},
	".pprof":        {},
	".cov":          {},
	".coverprofile": {},
	".sqlite":       {},
	".db":           {},
}

var standardArtifactNames = map[string]struct{}{
	".DS_Store": {},
	"Thumbs.db": {},
}

func configuredWIPExcludes(run protocol.Run) []string {
	var out []string
	for _, p := range run.WIPExclude {
		if s := strings.TrimSpace(p); s != "" {
			out = append(out, s)
		}
	}
	if raw := run.Env[wipExcludeEnvVar]; raw != "" {
		for p := range strings.SplitSeq(raw, ",") {
			if s := strings.TrimSpace(p); s != "" {
				out = append(out, s)
			}
		}
	}
	if resolved, err := protocol.ResolveRepositories(run.Repositories); err == nil {
		for _, r := range resolved {
			if !r.IsPrimary && r.RelMount != "" && r.Access == protocol.RepoAccessRead {
				out = append(out, r.RelMount+"/", r.RelMount+"/**")
			}
		}
	}
	return out
}

func shouldExcludeWIPPath(p string, extraPatterns []string) bool {
	if isControlPath(p) {
		return true
	}
	if strings.HasSuffix(p, "/") {
		// Directory entry (e.g., nested git repository).
		return true
	}
	clean := strings.TrimPrefix(strings.ReplaceAll(p, "\\", "/"), "./")
	if clean == "" {
		return true
	}
	segs := strings.Split(clean, "/")
	for i := 0; i < len(segs)-1; i++ {
		if _, ok := standardArtifactDirs[segs[i]]; ok {
			return true
		}
	}
	base := segs[len(segs)-1]
	if _, ok := standardArtifactDirs[base]; ok {
		return true
	}
	if _, ok := standardArtifactNames[base]; ok {
		return true
	}
	if ext := strings.ToLower(path.Ext(base)); ext != "" {
		if _, ok := standardArtifactExts[ext]; ok {
			return true
		}
	}
	for _, pat := range extraPatterns {
		if matchExcludePattern(clean, segs, base, pat) {
			return true
		}
	}
	return false
}

func matchExcludePattern(clean string, segs []string, base, rawPattern string) bool {
	pat := strings.TrimSpace(strings.ReplaceAll(rawPattern, "\\", "/"))
	pat = strings.TrimPrefix(pat, "./")
	pat = strings.TrimPrefix(pat, "/")
	if pat == "" {
		return false
	}
	// Directory pattern ending with "/": match as prefix or segment.
	if dir, isDir := strings.CutSuffix(pat, "/"); isDir {
		if dir == "" {
			return false
		}
		if strings.Contains(dir, "/") {
			return clean == dir || strings.HasPrefix(clean, dir+"/")
		}
		for _, seg := range segs {
			if matched, _ := path.Match(dir, seg); matched {
				return true
			}
		}
		return false
	}
	// Support "**" globs (e.g. "generated/**", "**/gen/**", "**/*.gen.go").
	if strings.Contains(pat, "**") {
		if suffix, ok := strings.CutPrefix(pat, "**/"); ok {
			for i := range segs {
				sub := strings.Join(segs[i:], "/")
				if matchExcludePattern(sub, segs[i:], base, suffix) {
					return true
				}
			}
			return false
		}
		if prefix, ok := strings.CutSuffix(pat, "/**"); ok && !strings.Contains(prefix, "**") {
			return clean == prefix || strings.HasPrefix(clean, prefix+"/")
		}
		if prefix, suffix, ok := strings.Cut(pat, "/**/"); ok && !strings.Contains(prefix, "*") {
			if rest, ok := strings.CutPrefix(clean, prefix+"/"); ok {
				restSegs := strings.Split(rest, "/")
				return matchExcludePattern(rest, restSegs, base, "**/"+suffix)
			}
			return false
		}
	}
	if !strings.Contains(pat, "/") {
		if matched, _ := path.Match(pat, base); matched {
			return true
		}
		for _, seg := range segs {
			if matched, _ := path.Match(pat, seg); matched {
				return true
			}
		}
		return false
	}
	matched, _ := path.Match(pat, clean)
	return matched
}

// captureWIPPatch captures a clean, git-apply-compatible unified diff of
// uncommitted modified, deleted, and untracked files inside
// machine.GuestWorkspace using a temporary GIT_INDEX_FILE (never mutating
// /workspace/.git/index).
func captureWIPPatch(ctx context.Context, m machine.Machine, candidates []string, maxBytes int, extraExcludes []string) ([]byte, protocol.WIPSummary, error) {
	var summary protocol.WIPSummary
	if maxBytes <= 0 {
		maxBytes = protocol.MaxWIPPatchFile
	}
	if m == nil {
		return nil, summary, errors.New("machine is not running")
	}

	var eligible []string
	addExcluded := func(p string) {
		summary.ExcludedCount++
		if len(summary.ExcludedFiles) < maxWIPSummaryPaths {
			summary.ExcludedFiles = append(summary.ExcludedFiles, p)
		}
	}
	addTruncated := func(p string) {
		summary.Truncated = true
		if len(summary.TruncatedFiles) < maxWIPSummaryPaths {
			summary.TruncatedFiles = append(summary.TruncatedFiles, p)
		}
	}

	for _, p := range candidates {
		if shouldExcludeWIPPath(p, extraExcludes) {
			addExcluded(p)
			continue
		}
		eligible = append(eligible, p)
	}
	if len(eligible) == 0 {
		return nil, summary, nil
	}

	cctx, cancel := context.WithTimeout(ctx, wipCaptureTimeout)
	defer cancel()

	var patch bytes.Buffer
	for start := 0; start < len(eligible); start += wipExecBatchSize {
		end := min(start+wipExecBatchSize, len(eligible))
		batch := eligible[start:end]
		remaining := maxBytes - patch.Len()
		if remaining <= 0 {
			for _, p := range batch {
				addTruncated(p)
			}
			continue
		}
		argv := make([]string, 0, 5+len(batch))
		argv = append(argv, "sh", "-c", wipCaptureScript, "sh", strconv.Itoa(remaining))
		argv = append(argv, batch...)

		var out, errOut bytes.Buffer
		// Allow framing overhead (headers + paths) above the remaining patch budget.
		stdoutLimit := remaining + (256 << 10)
		code, err := m.Exec(cctx, machine.Exec{
			Argv:    argv,
			Workdir: machine.GuestWorkspace,
			Stdout:  &limited{w: &out, n: stdoutLimit},
			Stderr:  &limited{w: &errOut, n: 4096},
		})
		if err != nil {
			return patch.Bytes(), summary, fmt.Errorf("wip capture exec: %w", err)
		}
		if code != 0 {
			msg := strings.TrimSpace(errOut.String())
			if msg == "" {
				msg = fmt.Sprintf("exit status %d", code)
			}
			return patch.Bytes(), summary, fmt.Errorf("wip capture: %s", msg)
		}
		if err := parseWIPCaptureStream(&out, &patch, maxBytes, &summary, addExcluded, addTruncated); err != nil {
			return patch.Bytes(), summary, err
		}
	}

	if patch.Len() > 0 {
		summary.Captured = true
		summary.Bytes = patch.Len()
		return patch.Bytes(), summary, nil
	}
	return nil, summary, nil
}

func parseWIPCaptureStream(
	r io.Reader,
	patch *bytes.Buffer,
	maxBytes int,
	summary *protocol.WIPSummary,
	addExcluded func(string),
	addTruncated func(string),
) error {
	br := bufio.NewReader(r)
	for {
		line, err := br.ReadString('\n')
		if errors.Is(err, io.EOF) && line == "" {
			return nil
		}
		if err != nil {
			return fmt.Errorf("wip capture stream header: %w", err)
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			return fmt.Errorf("wip capture malformed header %q", strings.TrimSpace(line))
		}
		kind := fields[0]
		plen, err := strconv.Atoi(fields[1])
		if err != nil || plen < 0 || plen > 64<<10 {
			return fmt.Errorf("wip capture invalid path length %q", fields[1])
		}
		pbuf := make([]byte, plen)
		if _, err := io.ReadFull(br, pbuf); err != nil {
			return fmt.Errorf("wip capture reading path: %w", err)
		}
		p := string(pbuf)

		switch kind {
		case "E":
			addExcluded(p)
		case "T":
			addTruncated(p)
		case "D":
			if len(fields) < 3 {
				return fmt.Errorf("wip capture missing diff length in %q", strings.TrimSpace(line))
			}
			dlen, err := strconv.Atoi(fields[2])
			if err != nil || dlen < 0 || dlen > maxBytes {
				return fmt.Errorf("wip capture invalid diff length %q", fields[2])
			}
			dbuf := make([]byte, dlen)
			if _, err := io.ReadFull(br, dbuf); err != nil {
				return fmt.Errorf("wip capture reading diff for %s: %w", p, err)
			}
			if dlen == 0 {
				continue
			}
			needNL := dbuf[len(dbuf)-1] != '\n'
			total := dlen
			if needNL {
				total++
			}
			if patch.Len()+total > maxBytes {
				addTruncated(p)
				continue
			}
			_, _ = patch.Write(dbuf)
			if needNL {
				_ = patch.WriteByte('\n')
			}
			summary.FilesIncluded++
		default:
			return fmt.Errorf("wip capture unknown record %q", kind)
		}
	}
}
