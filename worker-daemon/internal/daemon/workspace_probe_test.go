package daemon_test

import (
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/fakecp"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/protocol"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/stdio"
)

// offerShellJob offers a job whose agent runs a POSIX sh script inside
// machine.GuestWorkspace. It avoids touching helpers_test.go while giving
// each test exact control over commits, dirty/untracked files, and exit codes.
func offerShellJob(t *testing.T, h *harness, id string, script string, mutate func(*fakecp.Job)) {
	t.Helper()
	job := fakecp.Job{
		ID:       id,
		Attempt:  1,
		Requires: protocol.Requires{CPU: protocol.Min(1), MemGiB: protocol.Min(1), DiskGiB: protocol.Min(1)},
		Run: protocol.Run{
			Backend: "smolvm",
			Image:   testImage,
			Command: "sh",
			Args:    []string{"-c", script},
			Env: map[string]string{
				"SORTIE_ISSUE_IDENTIFIER": id,
				"SORTIE_ISSUE_BRANCH":     "sortie/" + id,
				"GIT_CONFIG_GLOBAL":       "/dev/null",
				"GIT_CONFIG_NOSYSTEM":     "1",
				"GIT_CONFIG_COUNT":        "2",
				"GIT_CONFIG_KEY_0":        "maintenance.auto",
				"GIT_CONFIG_VALUE_0":      "0",
				"GIT_CONFIG_KEY_1":        "gc.auto",
				"GIT_CONFIG_VALUE_1":      "0",
			},
		},
		Seed:       seedBundle(t, "sortie/"+id),
		StdioInput: []string{"turn-1\n"},
	}
	if mutate != nil {
		mutate(&job)
	}
	h.fake.Offer(job)
}

// applyWIPPatchToBundle unpacks a result bundle (or falls back to a fresh
// clone of seedBundle when bundleBytes is nil) into a temporary directory,
// checks and applies wipPatch with `git apply`, and returns the resulting
// checkout directory for content assertions.
func applyWIPPatchToBundle(t *testing.T, seedBytes, bundleBytes, wipPatch []byte, branch string) string {
	t.Helper()
	tmp := t.TempDir()
	seedPath := filepath.Join(tmp, "seed.bundle")
	if err := os.WriteFile(seedPath, seedBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	repo := filepath.Join(tmp, "repo")
	runGit := func(dir string, args ...string) {
		t.Helper()
		fullArgs := append([]string{"-c", "maintenance.auto=0", "-c", "gc.auto=0"}, args...)
		cmd := exec.Command("git", fullArgs...)
		if dir != "" {
			cmd.Dir = dir
		}
		cmd.Env = append(os.Environ(), "GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_NOSYSTEM=1")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
	}
	runGit("", "init", "-q", repo)
	runGit(repo, "fetch", "-q", "--update-head-ok", seedPath, "+refs/*:refs/*")
	if len(bundleBytes) > 0 {
		resPath := filepath.Join(tmp, "result.bundle")
		if err := os.WriteFile(resPath, bundleBytes, 0o600); err != nil {
			t.Fatal(err)
		}
		runGit(repo, "fetch", "-q", "--update-head-ok", resPath, "+refs/heads/"+branch+":refs/heads/"+branch)
	}
	runGit(repo, "symbolic-ref", "HEAD", "refs/heads/"+branch)
	runGit(repo, "reset", "-q", "--hard")

	patchPath := filepath.Join(tmp, "wip.patch")
	if err := os.WriteFile(patchPath, wipPatch, 0o600); err != nil {
		t.Fatal(err)
	}
	runGit(repo, "apply", "--check", patchPath)
	runGit(repo, "apply", patchPath)
	return repo
}

func fileSHA256(t *testing.T, p string) string {
	t.Helper()
	b, err := os.ReadFile(p)
	if err != nil {
		t.Fatalf("read %s: %v", p, err)
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func TestStdio3NegotiationAndFallbackInDaemon(t *testing.T) {
	t.Parallel()
	t.Run("negotiates sortie-stdio/3 by default", func(t *testing.T) {
		h := newHarness(t, defaults())
		offerShellJob(t, h, "ONS-S3", `read line; echo "ok:$line"`, nil)
		h.waitFor("report", 20*time.Second, func() bool { return h.fake.Count("report", "ONS-S3", 1) > 0 })
		if got := h.fake.StdioProtocol("ONS-S3", 1); got != stdio.ProtocolWorkspace {
			t.Errorf("negotiated protocol = %q, want %q", got, stdio.ProtocolWorkspace)
		}
	})

	t.Run("falls back on HTTP 426 to sortie-stdio/2 and serves S/F", func(t *testing.T) {
		h := newHarness(t, defaults())
		h.fake.StdioMaxProtocol = stdio.ProtocolFiles
		script := `
read line
mkdir -p .sortie
printf '{"title":"s2","body":"ok"}' > .sortie/pr.json
echo "ready-for-s"
cat >/dev/null
`
		offerShellJob(t, h, "ONS-S2", script, func(j *fakecp.Job) {
			j.KeepInputOpen = true
			j.AskFilesAfter = "ready-for-s"
		})
		h.waitFor("report", 20*time.Second, func() bool { return h.fake.Count("report", "ONS-S2", 1) > 0 })
		if got := h.fake.StdioProtocol("ONS-S2", 1); got != stdio.ProtocolFiles {
			t.Errorf("negotiated protocol = %q, want %q", got, stdio.ProtocolFiles)
		}
		files, ok := h.fake.SortieFiles("ONS-S2", 1)
		if !ok || string(files["pr.json"]) != `{"title":"s2","body":"ok"}` {
			t.Errorf("sortie files = %q (%v), want pr.json over sortie-stdio/2", files, ok)
		}
	})

	t.Run("falls back on HTTP 426 to sortie-stdio/1", func(t *testing.T) {
		h := newHarness(t, defaults())
		h.fake.StdioMaxProtocol = stdio.Protocol
		offerShellJob(t, h, "ONS-S1", `read line; echo "ok:$line"`, nil)
		h.waitFor("report", 20*time.Second, func() bool { return h.fake.Count("report", "ONS-S1", 1) > 0 })
		if got := h.fake.StdioProtocol("ONS-S1", 1); got != stdio.Protocol {
			t.Errorf("negotiated protocol = %q, want %q", got, stdio.Protocol)
		}
		if r := h.reports("ONS-S1", 1); len(r) != 1 || r[0].Outcome != protocol.OutcomeSucceeded {
			t.Errorf("reports = %+v, want succeeded", r)
		}
	})
}

func TestBetweenTurnWorkspaceProbeOverStdio3(t *testing.T) {
	t.Parallel()
	h := newHarness(t, defaults())
	// Create > MaxWorkspaceProbeCommits commits, > MaxWorkspaceProbeFiles
	// untracked files, a dirty tracked file, and .sortie/{pr.json,criteria.json}
	// (no status), then wait for a second stdin turn to prove W/P does not
	// block agent stdin.
	script := `
set -eu
read first_turn
for i in $(seq 1 18); do
	printf "commit %d\n" "$i" > "c_${i}.txt"
	git add "c_${i}.txt"
	git -c user.name=agent -c user.email=agent@example.invalid commit -q -m "feat: commit number ${i}"
done
echo "dirty edit" >> README.md
mkdir -p untracked_many .sortie
for i in $(seq 1 70); do
	printf "u %d\n" "$i" > "untracked_many/u_$(printf '%03d' "$i").txt"
done
printf '{"title":"probe","body":"ok"}' > .sortie/pr.json
printf '{"criteria":[]}' > .sortie/criteria.json
echo "turn-1-done"
read second_turn
echo "got-second:$second_turn"
`
	offerShellJob(t, h, "ONS-PROBE", script, func(j *fakecp.Job) {
		j.AlwaysKeepInputOpen = true
	})

	h.waitFor("turn-1-done", 20*time.Second, func() bool {
		return strings.Contains(h.fake.StdioOutput("ONS-PROBE", 1), "turn-1-done")
	})

	if err := h.fake.RequestWorkspaceProbe("ONS-PROBE", 1); err != nil {
		t.Fatalf("RequestWorkspaceProbe: %v", err)
	}
	var ws protocol.WorkspaceState
	h.waitFor("workspace probe P frame", 15*time.Second, func() bool {
		var ok bool
		ws, ok = h.fake.WorkspaceState("ONS-PROBE", 1)
		return ok
	})

	if ws.ProbeError != "" {
		t.Fatalf("unexpected ProbeError: %q", ws.ProbeError)
	}
	if ws.Branch != "sortie/ONS-PROBE" {
		t.Errorf("Branch = %q, want sortie/ONS-PROBE", ws.Branch)
	}
	if ws.CommitsAhead != 18 {
		t.Errorf("CommitsAhead = %d, want 18", ws.CommitsAhead)
	}
	if len(ws.RecentCommits) != protocol.MaxWorkspaceProbeCommits {
		t.Errorf("len(RecentCommits) = %d, want %d", len(ws.RecentCommits), protocol.MaxWorkspaceProbeCommits)
	} else if ws.RecentCommits[0] != "feat: commit number 18" {
		t.Errorf("RecentCommits[0] = %q, want newest commit subject", ws.RecentCommits[0])
	}
	if ws.DirtyCount != 1 || !slices.Equal(ws.DirtyFiles, []string{"README.md"}) {
		t.Errorf("dirty = (%d, %v), want (1, [README.md])", ws.DirtyCount, ws.DirtyFiles)
	}
	if ws.UntrackedCount != 70 {
		t.Errorf("UntrackedCount = %d, want 70", ws.UntrackedCount)
	}
	if len(ws.UntrackedFiles) != protocol.MaxWorkspaceProbeFiles {
		t.Errorf("len(UntrackedFiles) = %d, want bounded %d", len(ws.UntrackedFiles), protocol.MaxWorkspaceProbeFiles)
	}
	for _, p := range append(slices.Clone(ws.DirtyFiles), ws.UntrackedFiles...) {
		if strings.HasPrefix(p, ".git") || strings.HasPrefix(p, ".sortie") {
			t.Errorf("control path %q leaked into workspace probe file list", p)
		}
	}
	if !ws.HasPR || !ws.HasCriteria || ws.HasStatus {
		t.Errorf("sortie presence = (pr=%v, criteria=%v, status=%v), want (true, true, false)", ws.HasPR, ws.HasCriteria, ws.HasStatus)
	}

	// Prove stdin remained unblocked during/after W/P by sending a second turn.
	if err := h.fake.SendStdioInput("ONS-PROBE", 1, []byte("turn-2\n")); err != nil {
		t.Fatalf("SendStdioInput: %v", err)
	}
	if err := h.fake.CloseStdioInput("ONS-PROBE", 1); err != nil {
		t.Fatalf("CloseStdioInput: %v", err)
	}
	h.waitFor("second turn output and report", 20*time.Second, func() bool {
		return h.fake.Count("report", "ONS-PROBE", 1) > 0
	})
	if !strings.Contains(h.fake.StdioOutput("ONS-PROBE", 1), "got-second:turn-2") {
		t.Errorf("stdout = %q, want got-second:turn-2", h.fake.StdioOutput("ONS-PROBE", 1))
	}
}

func TestWIPPreservationOnTimeoutExclusionsIndexSafetyAndGitApply(t *testing.T) {
	t.Parallel()
	h := newHarness(t, defaults())
	seed := seedBundle(t, "sortie/ONS-TIMEOUT")
	// Agent modifies README.md, creates untracked files (including nested dir
	// with spaces), stages one file (so we prove .git/index is NOT mutated),
	// writes binaries + standard build artifacts + configured WIPExclude file +
	// .sortie files, prints the .git/index SHA-256, and sleeps past
	// StallTimeoutMS.
	script := `
set -eu
read line
echo "wip change to readme" >> README.md
mkdir -p "pkg/sub dir" node_modules/leftpad dist build generated .sortie
printf "package sub\n\nconst Answer = 42\n" > "pkg/sub dir/answer.go"
printf "staged content\n" > staged.txt
git add staged.txt
printf "elf\000binary\000payload" > app.bin
printf "module.exports = 1;\n" > node_modules/leftpad/index.js
printf "console.log('dist');\n" > dist/bundle.js
printf "build output\n" > build/artifact.txt
printf "object bytes\n" > main.o
printf "// Code generated.\npackage gen\n" > generated/schema.gen.go
printf "should never enter patch\n" > .sortie/notes.txt
sha256sum .git/index | awk '{print "INDEX_SHA=" $1}'
sleep 60
`
	offerShellJob(t, h, "ONS-TIMEOUT", script, func(j *fakecp.Job) {
		j.Seed = seed
		j.Run.StallTimeoutMS = 600
		j.Run.WIPExclude = []string{"generated/"}
	})

	h.waitFor("timeout report", 20*time.Second, func() bool {
		return h.fake.Count("report", "ONS-TIMEOUT", 1) > 0
	})

	reps := h.reports("ONS-TIMEOUT", 1)
	if len(reps) != 1 {
		t.Fatalf("reports = %+v, want 1", reps)
	}
	rep := reps[0]
	if rep.Outcome != protocol.OutcomeFailed || !strings.Contains(strings.ToLower(rep.Reason), "timed out") {
		t.Errorf("report = %+v, want failed timeout", rep)
	}
	if rep.Workspace == nil || !rep.Workspace.HasUncommittedWork() {
		t.Fatalf("report.Workspace = %+v, want uncommitted work summary", rep.Workspace)
	}
	if rep.WIP == nil || !rep.WIP.Captured || !rep.WIP.Uploaded || rep.WIP.Truncated {
		t.Fatalf("report.WIP = %+v, want captured=true uploaded=true truncated=false", rep.WIP)
	}
	if rep.WIP.FilesIncluded != 3 {
		t.Errorf("report.WIP.FilesIncluded = %d, want 3 (README.md, pkg/sub dir/answer.go, staged.txt)", rep.WIP.FilesIncluded)
	}
	if rep.WIP.ExcludedCount < 5 {
		t.Errorf("report.WIP.ExcludedCount = %d, want >= 5 (binary + node_modules + dist + build + .o + generated/)", rep.WIP.ExcludedCount)
	}

	res, ok := h.fake.Result("ONS-TIMEOUT", 1)
	if !ok || len(res.WIPPatch) == 0 {
		t.Fatalf("result = (%+v, %v), want non-empty wip_patch", res, ok)
	}
	if rep.WIP.Bytes != len(res.WIPPatch) {
		t.Errorf("report.WIP.Bytes = %d, len(WIPPatch) = %d", rep.WIP.Bytes, len(res.WIPPatch))
	}

	// Prove /workspace/.git/index was NOT mutated by WIP capture.
	stdout := h.fake.StdioOutput("ONS-TIMEOUT", 1)
	var beforeSHA string
	for line := range strings.SplitSeq(stdout, "\n") {
		if sha, ok := strings.CutPrefix(strings.TrimSpace(line), "INDEX_SHA="); ok {
			beforeSHA = sha
			break
		}
	}
	if beforeSHA == "" {
		t.Fatalf("missing INDEX_SHA in stdout %q", stdout)
	}
	afterSHA := fileSHA256(t, filepath.Join(h.machine("ONS-TIMEOUT", 1).HostPath("/workspace"), ".git", "index"))
	if beforeSHA != afterSHA {
		t.Errorf(".git/index mutated: before=%s after=%s", beforeSHA, afterSHA)
	}

	// Prove the captured WIP patch applies cleanly onto a fresh checkout and
	// excludes .git/, .sortie/, binaries, standard build artifacts, and
	// configured WIPExclude artifacts.
	appliedDir := applyWIPPatchToBundle(t, seed, res.Bundle, res.WIPPatch, "sortie/ONS-TIMEOUT")
	readme, err := os.ReadFile(filepath.Join(appliedDir, "README.md"))
	if err != nil || !strings.Contains(string(readme), "wip change to readme") {
		t.Errorf("applied README.md = %q (%v), want wip change", readme, err)
	}
	ans, err := os.ReadFile(filepath.Join(appliedDir, "pkg", "sub dir", "answer.go"))
	if err != nil || !strings.Contains(string(ans), "const Answer = 42") {
		t.Errorf("applied answer.go = %q (%v), want Answer = 42", ans, err)
	}
	staged, err := os.ReadFile(filepath.Join(appliedDir, "staged.txt"))
	if err != nil || string(staged) != "staged content\n" {
		t.Errorf("applied staged.txt = %q (%v), want staged content", staged, err)
	}
	for _, excluded := range []string{
		"app.bin",
		"node_modules/leftpad/index.js",
		"dist/bundle.js",
		"build/artifact.txt",
		"main.o",
		"generated/schema.gen.go",
		".sortie/notes.txt",
	} {
		if _, err := os.Stat(filepath.Join(appliedDir, excluded)); !os.IsNotExist(err) {
			t.Errorf("excluded path %q appeared in applied WIP tree", excluded)
		}
		if strings.Contains(string(res.WIPPatch), excluded) {
			t.Errorf("excluded path %q leaked into wip_patch text", excluded)
		}
	}
}

func TestWIPPreservationOnMaxTurnsAndNonZeroExit(t *testing.T) {
	t.Parallel()
	t.Run("max_turns status=0 with 0 new commits and dirty edits", func(t *testing.T) {
		h := newHarness(t, defaults())
		seed := seedBundle(t, "sortie/ONS-MT0")
		script := `
set -eu
read line
rm README.md
printf "in-progress work\n" > draft.go
`
		offerShellJob(t, h, "ONS-MT0", script, func(j *fakecp.Job) { j.Seed = seed })
		h.waitFor("report", 20*time.Second, func() bool { return h.fake.Count("report", "ONS-MT0", 1) > 0 })

		res, ok := h.fake.Result("ONS-MT0", 1)
		if !ok || len(res.WIPPatch) == 0 {
			t.Fatalf("want non-empty wip_patch, got %+v (%v)", res, ok)
		}
		appliedDir := applyWIPPatchToBundle(t, seed, res.Bundle, res.WIPPatch, "sortie/ONS-MT0")
		if _, err := os.Stat(filepath.Join(appliedDir, "README.md")); !os.IsNotExist(err) {
			t.Errorf("README.md should be deleted by applied patch")
		}
		got, err := os.ReadFile(filepath.Join(appliedDir, "draft.go"))
		if err != nil || string(got) != "in-progress work\n" {
			t.Errorf("draft.go = %q (%v)", got, err)
		}
		reps := h.reports("ONS-MT0", 1)
		if len(reps) != 1 || reps[0].WIP == nil || !reps[0].WIP.Captured || !reps[0].WIP.Uploaded {
			t.Errorf("reports = %+v, want WIP captured & uploaded", reps)
		}
	})

	t.Run("max_turns status=0 with 1 commit and no pr.json plus uncommitted edits", func(t *testing.T) {
		h := newHarness(t, defaults())
		seed := seedBundle(t, "sortie/ONS-MT1")
		script := `
set -eu
read line
printf "committed step 1\n" > step1.go
git add step1.go
git -c user.name=agent -c user.email=agent@example.invalid commit -q -m "feat: step 1"
printf "uncommitted step 2\n" > step2.go
`
		offerShellJob(t, h, "ONS-MT1", script, func(j *fakecp.Job) { j.Seed = seed })
		h.waitFor("report", 20*time.Second, func() bool { return h.fake.Count("report", "ONS-MT1", 1) > 0 })

		res, ok := h.fake.Result("ONS-MT1", 1)
		if !ok || len(res.WIPPatch) == 0 {
			t.Fatalf("want non-empty wip_patch on commit + no pr.json + dirty edits")
		}
		// Apply WIP patch on top of the exported bundle (which contains step1.go!).
		appliedDir := applyWIPPatchToBundle(t, seed, res.Bundle, res.WIPPatch, "sortie/ONS-MT1")
		if _, err := os.Stat(filepath.Join(appliedDir, "step1.go")); err != nil {
			t.Errorf("step1.go missing after bundle fetch: %v", err)
		}
		got, err := os.ReadFile(filepath.Join(appliedDir, "step2.go"))
		if err != nil || string(got) != "uncommitted step 2\n" {
			t.Errorf("step2.go = %q (%v)", got, err)
		}
	})

	t.Run("non-zero exit with uncommitted edits", func(t *testing.T) {
		h := newHarness(t, defaults())
		seed := seedBundle(t, "sortie/ONS-NZ")
		script := `
read line
printf "before crash\n" > crash_wip.txt
exit 2
`
		offerShellJob(t, h, "ONS-NZ", script, func(j *fakecp.Job) { j.Seed = seed })
		h.waitFor("report", 20*time.Second, func() bool { return h.fake.Count("report", "ONS-NZ", 1) > 0 })

		res, ok := h.fake.Result("ONS-NZ", 1)
		if !ok || len(res.WIPPatch) == 0 {
			t.Fatalf("want non-empty wip_patch on non-zero exit")
		}
		appliedDir := applyWIPPatchToBundle(t, seed, res.Bundle, res.WIPPatch, "sortie/ONS-NZ")
		got, err := os.ReadFile(filepath.Join(appliedDir, "crash_wip.txt"))
		if err != nil || string(got) != "before crash\n" {
			t.Errorf("crash_wip.txt = %q (%v)", got, err)
		}
		reps := h.reports("ONS-NZ", 1)
		if len(reps) != 1 || reps[0].Outcome != protocol.OutcomeFailed || reps[0].WIP == nil || !reps[0].WIP.Uploaded {
			t.Errorf("reports = %+v, want failed with uploaded WIP", reps)
		}
	})

	// Prove SORTIE_WIP_EXCLUDE env var and tracked binary changes are also excluded cleanly.
	t.Run("SORTIE_WIP_EXCLUDE env and tracked binary modification excluded", func(t *testing.T) {
		h := newHarness(t, defaults())
		seed := seedBundle(t, "sortie/ONS-BIN")
		script := `
set -eu
read line
printf "head\000bin\n" > tracked.dat
git add tracked.dat
git -c user.name=agent -c user.email=agent@example.invalid commit -q -m "add binary"
printf "modified\000bin\n" > tracked.dat
mkdir -p custom_out/nested
printf "ignore me\n" > custom_out/nested/foo.gen.go
printf "keep me\n" > real_work.go
`
		offerShellJob(t, h, "ONS-BIN", script, func(j *fakecp.Job) {
			j.Seed = seed
			j.Run.Env["SORTIE_WIP_EXCLUDE"] = "**/*.gen.go"
		})
		h.waitFor("report", 20*time.Second, func() bool { return h.fake.Count("report", "ONS-BIN", 1) > 0 })

		res, ok := h.fake.Result("ONS-BIN", 1)
		if !ok || len(res.WIPPatch) == 0 {
			t.Fatalf("expected wip_patch containing real_work.go")
		}
		if strings.Contains(string(res.WIPPatch), "Binary files") ||
			strings.Contains(string(res.WIPPatch), "tracked.dat") ||
			strings.Contains(string(res.WIPPatch), "foo.gen.go") {
			t.Errorf("excluded binary/pattern leaked into patch:\n%s", res.WIPPatch)
		}
		appliedDir := applyWIPPatchToBundle(t, seed, res.Bundle, res.WIPPatch, "sortie/ONS-BIN")
		got, err := os.ReadFile(filepath.Join(appliedDir, "real_work.go"))
		if err != nil || string(got) != "keep me\n" {
			t.Errorf("real_work.go = %q (%v)", got, err)
		}
	})
}

func TestWIPPatchSizeCapAndCleanTruncation(t *testing.T) {
	t.Parallel()
	h := newHarness(t, defaults())
	seed := seedBundle(t, "sortie/ONS-BIG")
	// Create three ~900 KiB text files (~2.7 MiB total, exceeding MaxWIPPatchFile
	// = 2 MiB) plus a small text file. The first two ~900 KiB files + small file
	// fit under 2 MiB; the third ~900 KiB file must be cleanly omitted at a file
	// diff boundary with Truncated=true and clean `git apply`.
	script := `
set -eu
read line
gen_text() {
	awk -v n="$1" 'BEGIN { line = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcde"; for (i = 0; i < n; i++) print line }'
}
gen_text 14000 > big_a.txt
gen_text 14000 > big_b.txt
gen_text 14000 > big_c.txt
printf "small surviving edit\n" > small_z.txt
`
	offerShellJob(t, h, "ONS-BIG", script, func(j *fakecp.Job) { j.Seed = seed })
	h.waitFor("report", 25*time.Second, func() bool { return h.fake.Count("report", "ONS-BIG", 1) > 0 })

	res, ok := h.fake.Result("ONS-BIG", 1)
	if !ok || len(res.WIPPatch) == 0 {
		t.Fatalf("want non-empty truncated wip_patch, got %+v (%v)", res, ok)
	}
	if len(res.WIPPatch) > protocol.MaxWIPPatchFile {
		t.Fatalf("len(WIPPatch) = %d, exceeds MaxWIPPatchFile (%d)", len(res.WIPPatch), protocol.MaxWIPPatchFile)
	}
	reps := h.reports("ONS-BIG", 1)
	if len(reps) != 1 || reps[0].WIP == nil {
		t.Fatalf("reports = %+v, want WIP summary", reps)
	}
	wip := reps[0].WIP
	if !wip.Captured || !wip.Uploaded || !wip.Truncated {
		t.Errorf("wip = %+v, want captured=true uploaded=true truncated=true", wip)
	}
	if wip.FilesIncluded < 2 || len(wip.TruncatedFiles) == 0 {
		t.Errorf("wip = %+v, want >=2 files included and >=1 truncated file", wip)
	}
	if !slices.Contains(wip.TruncatedFiles, "big_c.txt") {
		t.Errorf("TruncatedFiles = %v, want big_c.txt", wip.TruncatedFiles)
	}

	// Prove the truncated patch STILL applies cleanly with `git apply`.
	appliedDir := applyWIPPatchToBundle(t, seed, res.Bundle, res.WIPPatch, "sortie/ONS-BIG")
	if _, err := os.Stat(filepath.Join(appliedDir, "big_a.txt")); err != nil {
		t.Errorf("big_a.txt missing after applying truncated patch: %v", err)
	}
	if _, err := os.Stat(filepath.Join(appliedDir, "big_b.txt")); err != nil {
		t.Errorf("big_b.txt missing after applying truncated patch: %v", err)
	}
	small, err := os.ReadFile(filepath.Join(appliedDir, "small_z.txt"))
	if err != nil || string(small) != "small surviving edit\n" {
		t.Errorf("small_z.txt = %q (%v), want small surviving edit", small, err)
	}
	if _, err := os.Stat(filepath.Join(appliedDir, "big_c.txt")); !os.IsNotExist(err) {
		t.Errorf("big_c.txt should have been omitted by size cap")
	}
}

func TestWIPCleanTreeNoOpAndNormalCommitSuccessUnchanged(t *testing.T) {
	t.Parallel()
	t.Run("clean working tree with 0 commits and status file skips WIP capture", func(t *testing.T) {
		h := newHarness(t, defaults())
		script := `
set -eu
read line
mkdir -p .sortie
printf "no-change-needed\nalready satisfied\n" > .sortie/status
`
		offerShellJob(t, h, "ONS-CLEAN0", script, nil)
		h.waitFor("report", 20*time.Second, func() bool { return h.fake.Count("report", "ONS-CLEAN0", 1) > 0 })

		res, ok := h.fake.Result("ONS-CLEAN0", 1)
		if !ok {
			t.Fatalf("missing result")
		}
		if res.WIPPatch != nil {
			t.Errorf("expected nil WIPPatch on clean tree, got %d bytes", len(res.WIPPatch))
		}
		if !strings.HasPrefix(string(res.Status), "no-change-needed") {
			t.Errorf("status part = %q", res.Status)
		}
		reps := h.reports("ONS-CLEAN0", 1)
		if len(reps) != 1 || reps[0].WIP != nil {
			t.Errorf("reports = %+v, want nil WIP on clean tree", reps)
		}
	})

	t.Run("timeout with clean working tree skips WIP capture", func(t *testing.T) {
		h := newHarness(t, defaults())
		script := `
read line
sleep 60
`
		offerShellJob(t, h, "ONS-CLEANTIMEOUT", script, func(j *fakecp.Job) {
			j.Run.StallTimeoutMS = 500
		})
		h.waitFor("report", 20*time.Second, func() bool { return h.fake.Count("report", "ONS-CLEANTIMEOUT", 1) > 0 })

		if res, ok := h.fake.Result("ONS-CLEANTIMEOUT", 1); ok && len(res.WIPPatch) > 0 {
			t.Errorf("expected no wip_patch on clean timeout, got %d bytes", len(res.WIPPatch))
		}
		reps := h.reports("ONS-CLEANTIMEOUT", 1)
		if len(reps) != 1 || reps[0].Outcome != protocol.OutcomeFailed || reps[0].WIP != nil {
			t.Errorf("reports = %+v, want failed with nil WIP on clean timeout", reps)
		}
	})

	t.Run("normal commit + pr.json success skips WIP capture unchanged", func(t *testing.T) {
		h := newHarness(t, defaults())
		script := `
set -eu
read line
printf "done\n" > feature.go
git add feature.go
git -c user.name=agent -c user.email=agent@example.invalid commit -q -m "feat: implement feature"
mkdir -p .sortie
printf '{"title":"feat","body":"done"}' > .sortie/pr.json
`
		offerShellJob(t, h, "ONS-OK", script, nil)
		h.waitFor("report", 20*time.Second, func() bool { return h.fake.Count("report", "ONS-OK", 1) > 0 })

		res, ok := h.fake.Result("ONS-OK", 1)
		if !ok {
			t.Fatalf("missing result")
		}
		if res.Bundle == nil || string(res.PR) != `{"title":"feat","body":"done"}` {
			t.Errorf("standard result parts missing: bundle=%d pr=%q", len(res.Bundle), res.PR)
		}
		if res.WIPPatch != nil {
			t.Errorf("expected nil WIPPatch on normal commit + pr.json success, got %d bytes", len(res.WIPPatch))
		}
		reps := h.reports("ONS-OK", 1)
		if len(reps) != 1 || reps[0].Outcome != protocol.OutcomeSucceeded || reps[0].WIP != nil || reps[0].Workspace != nil {
			t.Errorf("reports = %+v, want unchanged normal success report without WIP/Workspace", reps)
		}
	})
}

func TestWIPPatchHTTP400FallbackForOlderControlPlane(t *testing.T) {
	t.Parallel()
	h := newHarness(t, defaults())
	h.fake.RejectWIPPatch = true
	script := `
set -eu
read line
printf "uncommitted edits\n" > wip.go
mkdir -p .sortie
printf '{"title":"wip","body":"not committed"}' > .sortie/pr.json
`
	offerShellJob(t, h, "ONS-OLDCP", script, nil)
	h.waitFor("report", 20*time.Second, func() bool { return h.fake.Count("report", "ONS-OLDCP", 1) > 0 })

	res, ok := h.fake.Result("ONS-OLDCP", 1)
	if !ok {
		t.Fatalf("expected fallback result upload to succeed without wip_patch")
	}
	if res.WIPPatch != nil {
		t.Errorf("expected nil WIPPatch after 400 fallback, got %d bytes", len(res.WIPPatch))
	}
	if len(res.Bundle) == 0 || string(res.PR) != `{"title":"wip","body":"not committed"}` {
		t.Errorf("standard parts lost during 400 fallback: bundle=%d pr=%q", len(res.Bundle), res.PR)
	}
	// Verify two POST /result events occurred: first HTTP 400, second HTTP 204.
	var statuses []int
	for _, e := range h.fake.Events() {
		if e.Kind == "result" && e.Job == "ONS-OLDCP" {
			statuses = append(statuses, e.Status)
		}
	}
	if !slices.Equal(statuses, []int{http.StatusBadRequest, http.StatusNoContent}) {
		t.Errorf("result HTTP statuses = %v, want [400, 204]", statuses)
	}
	reps := h.reports("ONS-OLDCP", 1)
	if len(reps) != 1 || reps[0].Outcome != protocol.OutcomeSucceeded {
		t.Fatalf("reports = %+v, want succeeded", reps)
	}
	if reps[0].WIP == nil || !reps[0].WIP.Captured || reps[0].WIP.Uploaded || reps[0].WIP.FallbackReason == "" {
		t.Errorf("report.WIP = %+v, want captured=true uploaded=false with fallback_reason", reps[0].WIP)
	}
}

func TestWIPSkippedOnReleasedOrLeaseLostJob(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		trigger func(h *harness, id string)
	}{
		{
			name: "released-410",
			trigger: func(h *harness, id string) {
				h.fake.Cancel(id, 1)
			},
		},
		{
			name: "lease-lost-409",
			trigger: func(h *harness, id string) {
				h.fake.AnswerHeartbeat(id, 1, http.StatusConflict)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, defaults())
			id := "ONS-" + strings.ToUpper(strings.ReplaceAll(tc.name, "-", ""))
			script := `
read line
printf "dirty before cancel\n" > dirty.txt
echo "dirty-ready"
sleep 60
`
			offerShellJob(t, h, id, script, func(j *fakecp.Job) { j.KeepInputOpen = true })
			h.waitFor("dirty-ready", 15*time.Second, func() bool {
				return strings.Contains(h.fake.StdioOutput(id, 1), "dirty-ready")
			})
			tc.trigger(h, id)
			h.waitFor("machine deleted", 15*time.Second, func() bool {
				m := h.machine(id, 1)
				return m != nil && m.Deleted()
			})
			if res, ok := h.fake.Result(id, 1); ok || len(res.WIPPatch) > 0 {
				t.Errorf("unexpected result/wip_patch uploaded on %s: %+v", tc.name, res)
			}
		})
	}
}

func TestWorkspaceProbeStatusMarkerAndLargeTrackedFileEdit(t *testing.T) {
	t.Parallel()
	t.Run("commit subject containing STATUS_BEGIN does not corrupt dirty status", func(t *testing.T) {
		h := newHarness(t, defaults())
		script := `
set -eu
read first_turn
printf "hello\n" > marker.txt
git add marker.txt
git -c user.name=agent -c user.email=agent@example.invalid commit -q -m "feat: handle STATUS_BEGIN"
echo "dirty after marker commit" >> README.md
echo "ready-probe"
cat >/dev/null
`
		offerShellJob(t, h, "ONS-MARKER", script, func(j *fakecp.Job) {
			j.KeepInputOpen = true
			j.AskWorkspaceAfter = "ready-probe"
		})
		h.waitFor("report", 20*time.Second, func() bool { return h.fake.Count("report", "ONS-MARKER", 1) > 0 })

		ws, ok := h.fake.WorkspaceState("ONS-MARKER", 1)
		if !ok {
			t.Fatal("missing workspace probe state")
		}
		if ws.CommitsAhead != 1 || !slices.Equal(ws.RecentCommits, []string{"feat: handle STATUS_BEGIN"}) {
			t.Errorf("commits = (%d, %q), want (1, [feat: handle STATUS_BEGIN])", ws.CommitsAhead, ws.RecentCommits)
		}
		if ws.DirtyCount != 1 || !slices.Equal(ws.DirtyFiles, []string{"README.md"}) {
			t.Errorf("dirty = (%d, %v), want (1, [README.md])", ws.DirtyCount, ws.DirtyFiles)
		}
	})

	t.Run("small edit to large tracked file is captured while oversized untracked file is truncated", func(t *testing.T) {
		h := newHarness(t, defaults())
		seed := seedBundle(t, "sortie/ONS-LARGETRACKED")
		// Create and commit a >2 MiB tracked file, then append one line to it
		// (tiny unified diff), plus create a >2 MiB untracked file (must be
		// truncated) and a middle-glob excluded path.
		script := `
set -eu
read line
awk 'BEGIN { line = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcde"; for (i = 0; i < 36000; i++) print line }' > large_tracked.txt
git add large_tracked.txt
git -c user.name=agent -c user.email=agent@example.invalid commit -q -m "chore: add large tracked file"
printf "one small appended line\n" >> large_tracked.txt
cp large_tracked.txt large_untracked.txt
mkdir -p pkg/a/b
printf "skip me\n" > pkg/a/b/ignored.txt
`
		offerShellJob(t, h, "ONS-LARGETRACKED", script, func(j *fakecp.Job) {
			j.Seed = seed
			j.Run.WIPExclude = []string{"pkg/**/ignored.txt"}
		})
		h.waitFor("report", 25*time.Second, func() bool { return h.fake.Count("report", "ONS-LARGETRACKED", 1) > 0 })

		res, ok := h.fake.Result("ONS-LARGETRACKED", 1)
		if !ok || len(res.WIPPatch) == 0 {
			t.Fatalf("want non-empty wip_patch, got %+v (%v)", res, ok)
		}
		if len(res.WIPPatch) > protocol.MaxWIPPatchFile {
			t.Fatalf("len(WIPPatch) = %d exceeds MaxWIPPatchFile", len(res.WIPPatch))
		}
		reps := h.reports("ONS-LARGETRACKED", 1)
		if len(reps) != 1 || reps[0].WIP == nil {
			t.Fatalf("reports = %+v, want WIP summary", reps)
		}
		wip := reps[0].WIP
		if !wip.Captured || !wip.Uploaded || !wip.Truncated || !slices.Contains(wip.TruncatedFiles, "large_untracked.txt") {
			t.Errorf("wip = %+v, want captured+uploaded+truncated with large_untracked.txt", wip)
		}
		if wip.ExcludedCount < 1 || strings.Contains(string(res.WIPPatch), "ignored.txt") {
			t.Errorf("expected pkg/a/b/ignored.txt excluded; wip=%+v", wip)
		}
		appliedDir := applyWIPPatchToBundle(t, seed, res.Bundle, res.WIPPatch, "sortie/ONS-LARGETRACKED")
		got, err := os.ReadFile(filepath.Join(appliedDir, "large_tracked.txt"))
		if err != nil || !strings.HasSuffix(string(got), "one small appended line\n") {
			t.Errorf("large_tracked.txt did not preserve appended edit (err=%v, len=%d)", err, len(got))
		}
		if _, err := os.Stat(filepath.Join(appliedDir, "large_untracked.txt")); !os.IsNotExist(err) {
			t.Errorf("large_untracked.txt should have been truncated")
		}
	})
}
