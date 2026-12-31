package aocli

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

const ptyDialTimeout = 60 * time.Second

// runSandboxShellCmd handles `ao shell` (shorthand for `ao run -- bash`).
func runSandboxShellCmd(ctx context.Context, args []string, g *globalFlags, opts Options) int {
	return runSandboxPTYCmd(ctx, "ao shell", "bash", args, g, opts)
}

// runSandboxRunCmd handles `ao run [flags] [--] <command> [args...]`, running
// any coding harness or command interactively inside an isolated AO sandbox
// with Host-RO -> Sandbox-RW workspace sync and post-exit diff/apply.
func runSandboxRunCmd(ctx context.Context, args []string, g *globalFlags, opts Options) int {
	return runSandboxPTYCmd(ctx, "ao run", "", args, g, opts)
}

func runSandboxPTYCmd(ctx context.Context, cmdLabel, defaultCmd string, args []string, g *globalFlags, opts Options) int {
	fs := flag.NewFlagSet(cmdLabel, flag.ContinueOnError)
	fs.SetOutput(opts.Stderr)
	g.register(fs)

	var (
		profile              string
		model                string
		dir                  string
		sessionID            string
		noSync               bool
		keep                 bool
		forgeAccessFlag      string
		forgeRepoFlags       stringSliceFlag
		workspaceTierFlag    string
		tier1MaxUncompMBFlag int64
		tier1MaxCompMBFlag   int64
		workspaceHostIDFlag  string
	)
	fs.StringVar(&profile, "profile", "standard", "sandbox session profile (standard, nested, etc.)")
	fs.StringVar(&model, "model", "", "default model for the sandbox session")
	fs.StringVar(&dir, "dir", "", "local workspace directory to sync Host-RO -> Sandbox-RW (default: cwd)")
	fs.StringVar(&sessionID, "session", "", "attach PTY to an existing running session ID instead of creating one")
	fs.BoolVar(&noSync, "no-sync", false, "skip local workspace sync (start with empty scratch workspace)")
	fs.BoolVar(&keep, "keep", false, "keep the sandbox session running after the command exits (default: stop and checkpoint)")
	fs.StringVar(&forgeAccessFlag, "forge-access", "", "zero-credential GitHub egress mode for auto-detected origin repo (off, read, write; default: config.yml forge_access or off)")
	fs.Var(&forgeRepoFlags, "forge-repo", "grant zero-credential GitHub egress to owner/repo[:read|write] (repeatable)")
	fs.StringVar(&workspaceTierFlag, "workspace-tier", "", "workspace tier selection: auto, remote, or local (default: config.yml workspace.tier or auto)")
	fs.Int64Var(&tier1MaxUncompMBFlag, "tier1-max-uncompressed-mb", 0, "override Tier 1 uncompressed snapshot cutoff in MiB (0 = server/config default)")
	fs.Int64Var(&tier1MaxCompMBFlag, "tier1-max-compressed-mb", 0, "override Tier 1 compressed snapshot cutoff in MiB (0 = server/config default)")
	fs.StringVar(&workspaceHostIDFlag, "host-id", "", "local workstation host_id for Tier 2 local smolvm CoW affinity (default: config.yml or hostname)")
	fs.Usage = func() {
		if defaultCmd == "" {
			_, _ = fmt.Fprintf(opts.Stderr, "Usage: %s [flags] [--] <command> [args...]\n\nRun any interactive harness or command inside an isolated AO sandbox.\n\nFlags:\n", cmdLabel)
		} else {
			_, _ = fmt.Fprintf(opts.Stderr, "Usage: %s [flags] [args...]\n\nOpen an interactive shell inside an isolated AO sandbox.\n\nFlags:\n", cmdLabel)
		}
		fs.PrintDefaults()
	}

	// Standard fs.Parse stops at the first non-flag argument so command flags
	// like `ao run bash -lc 'git status'` pass straight through to the sandbox.
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return ExitOK
		}
		return ExitUsage
	}

	pos := fs.Args()
	var remoteCmd string
	var remoteArgs []string
	if defaultCmd != "" {
		remoteCmd = defaultCmd
		remoteArgs = pos
	} else {
		if len(pos) == 0 {
			fs.Usage()
			return ExitUsage
		}
		remoteCmd = pos[0]
		remoteArgs = pos[1:]
	}

	cfg, _, _, rc := loadClientConfigOrReport(g, opts)
	if rc != ExitOK {
		return rc
	}
	forgeAccess, err := resolveForgeAccess(forgeAccessFlag, opts.Env, cfg)
	if err != nil {
		_, _ = fmt.Fprintf(opts.Stderr, "ao: %v\n", err)
		return ExitUsage
	}
	forgeRepos, err := ParseForgeRepoFlags(forgeRepoFlags, forgeAccess)
	if err != nil {
		_, _ = fmt.Fprintf(opts.Stderr, "ao: %v\n", err)
		return ExitUsage
	}
	wsCfg, err := ResolveWorkspaceConfig(workspaceTierFlag, tier1MaxUncompMBFlag, tier1MaxCompMBFlag, workspaceHostIDFlag, opts.Env, cfg)
	if err != nil {
		_, _ = fmt.Fprintf(opts.Stderr, "ao: %v\n", err)
		return ExitUsage
	}

	client, _, code := newClientFromFlags(ctx, g, opts)
	if code != ExitOK {
		return code
	}
	auth, code := resolveClientAuth(ctx, g, opts)
	if code != ExitOK {
		return code
	}

	createdSession := false
	localDir := strings.TrimSpace(dir)
	var initialSeedRef string
	if strings.TrimSpace(sessionID) == "" {
		wsURI := "scratch://shell"
		var seedRef string
		var localCoWHost string
		var nestedPtr *bool
		var meta map[string]any
		var originRepo string

		if !noSync {
			if localDir == "" {
				wd, err := os.Getwd()
				if err != nil {
					_, _ = fmt.Fprintf(opts.Stderr, "ao: determine cwd: %v\n", err)
					return ExitError
				}
				localDir = wd
			} else if abs, err := filepath.Abs(localDir); err == nil {
				localDir = abs
			}
			if len(forgeRepos) > 0 {
				if detected := DetectGitHubOriginRepo(ctx, localDir); detected != "" {
					originRepo = detected
				} else {
					originRepo = forgeRepos[0].Repository
				}
			} else if forgeAccess == "read" || forgeAccess == "write" {
				if detected := DetectGitHubOriginRepo(ctx, localDir); detected != "" {
					originRepo = detected
					forgeRepos = append(forgeRepos, ForgeRepoSpec{
						Repository: detected,
						Access:     forgeAccess,
					})
				}
			}
			resolved, err := ResolveLocalWorkspaceForSession(ctx, client, localDir, originRepo, wsCfg)
			if err != nil {
				_, _ = fmt.Fprintf(opts.Stderr, "ao: local workspace sync failed: %v\n", err)
				return ExitError
			}
			wsURI = resolved.WorkspaceURI
			meta = map[string]any{
				"local_workspace_path": resolved.RootDir,
				"workspace_tier":       resolved.Tier,
			}
			if resolved.Tier == "local-cow" {
				localCoWHost = resolved.LocalCoWHost
				n := true
				nestedPtr = &n
				if profile == "" || profile == "standard" {
					profile = "nested"
				}
				if resolved.Tier2WorkerID != "" {
					meta["tier2_worker_id"] = resolved.Tier2WorkerID
				}
				_, _ = fmt.Fprintf(opts.Stderr, "ao: using Tier 2 local CoW smolvm sandbox for %s (host=%s)\n", resolved.RootDir, localCoWHost)
			} else {
				seedRef = resolved.SnapshotRef
				initialSeedRef = seedRef
				statusNote := "uploaded"
				if resolved.Cached {
					statusNote = "cached"
				}
				_, _ = fmt.Fprintf(opts.Stderr, "ao: synced %s (%d files, %s)\n", resolved.RootDir, resolved.FileCount, statusNote)
			}
		}

		req := CreateSessionRequest{
			Profile:           profile,
			WorkspaceURI:      wsURI,
			SeedCheckpointRef: seedRef,
			LocalCoWHost:      localCoWHost,
			Nested:            nestedPtr,
			ForgeRepos:        forgeRepos,
			Model:             strings.TrimSpace(model),
			Metadata:          meta,
		}
		if len(forgeRepos) > 0 {
			parts := make([]string, 0, len(forgeRepos))
			for _, fr := range forgeRepos {
				parts = append(parts, fr.Repository+":"+fr.Access)
			}
			_, _ = fmt.Fprintf(opts.Stderr, "ao: zero-credential forge egress enabled (%s via ao-egress -> nono)\n", strings.Join(parts, ", "))
		}
		created, err := client.CreateSession(ctx, req)
		if err != nil {
			return handleClientError(err, opts.Stderr)
		}
		sessMap, _ := created["session"].(map[string]any)
		if sessMap == nil {
			sessMap = created
		}
		sessionID = stringField(sessMap, "id", "")
		if sessionID == "" {
			_, _ = fmt.Fprintln(opts.Stderr, "ao: control plane returned empty session id")
			return ExitError
		}
		createdSession = true
		_, _ = fmt.Fprintf(opts.Stderr, "ao: sandbox session %s starting (waiting for PTY)...\n", sessionID)
	}

	// Determine terminal size and raw-mode eligibility.
	var (
		stdinFile *os.File
		isTTY     bool
		cols      uint16 = 80
		rows      uint16 = 24
	)
	if f, ok := opts.Stdin.(*os.File); ok && isTerminalFD(f.Fd()) {
		stdinFile = f
		isTTY = true
		if c, r, ok := getTermSize(f.Fd()); ok {
			cols, rows = c, r
		}
	}

	q := url.Values{}
	q.Set("cmd", remoteCmd)
	for _, a := range remoteArgs {
		q.Add("arg", a)
	}
	q.Set("cols", strconv.Itoa(int(cols)))
	q.Set("rows", strconv.Itoa(int(rows)))

	wsURL, err := DeriveSessionPTYWSURL(client.baseURL, sessionID, q)
	if err != nil {
		_, _ = fmt.Fprintf(opts.Stderr, "ao: %v\n", err)
		return ExitError
	}

	wsHeaders := http.Header{}
	if auth.Token != "" {
		wsHeaders.Set("Authorization", "Bearer "+auth.Token)
	}
	if auth.Cookie != "" {
		wsHeaders.Set("Cookie", "workbench_session="+auth.Cookie)
	}
	for k, v := range auth.Headers {
		wsHeaders.Set(k, v)
	}

	ws, err := DialWS(ctx, wsURL, WSConfig{
		Headers:          wsHeaders,
		Timeout:          ptyDialTimeout,
		HandshakeSecrets: []string{auth.Token, auth.Cookie},
	})
	if err != nil {
		_, _ = fmt.Fprintf(opts.Stderr, "ao: failed to attach sandbox PTY for session %s: %v\n", sessionID, err)
		if createdSession && !keep {
			stopCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
			if _, serr := client.StopSession(stopCtx, sessionID, "pty dial failed"); serr != nil {
				_, _ = fmt.Fprintf(opts.Stderr, "ao: warning: failed to stop session %s after dial error: %v\n", sessionID, serr)
			}
			cancel()
		}
		return ExitError
	}

	restoreTerm := func() {}
	if isTTY && stdinFile != nil {
		if rfn, rerr := makeRawTerm(stdinFile.Fd()); rerr == nil {
			restoreTerm = rfn
		}
	}
	defer restoreTerm()

	var bgWG sync.WaitGroup
	// Forward SIGWINCH resize notifications when attached to a TTY.
	resizeDone := make(chan struct{})
	if isTTY && stdinFile != nil {
		winchCh := make(chan os.Signal, 4)
		notifyWindowResize(winchCh)
		bgWG.Go(func() {
			defer signal.Stop(winchCh)
			defer func() { _ = recover() }()
			for {
				select {
				case <-resizeDone:
					return
				case <-winchCh:
					if c, r, ok := getTermSize(stdinFile.Fd()); ok {
						msg, merr := json.Marshal(map[string]any{
							"type": "resize",
							"cols": c,
							"rows": r,
						})
						if merr == nil {
							_ = ws.SendText(string(msg))
						}
					}
				}
			}
		})
	}

	// Pump stdin -> WebSocket binary frames.
	stdinDone := make(chan struct{})
	go func() {
		defer close(stdinDone)
		defer func() { _ = recover() }()
		buf := make([]byte, 16<<10)
		for {
			n, rerr := opts.Stdin.Read(buf)
			if n > 0 {
				if werr := ws.SendBinary(buf[:n]); werr != nil {
					return
				}
			}
			if rerr != nil {
				return
			}
		}
	}()

	// Pump WebSocket frames -> stdout and capture exit code.
	exitCode := 0
	for {
		op, payload, rerr := ws.RecvFrame()
		if rerr != nil {
			if !errors.Is(rerr, io.EOF) && ctx.Err() == nil {
				restoreTerm()
				_, _ = fmt.Fprintf(opts.Stderr, "\nao: PTY connection closed: %v\n", rerr)
				if exitCode == 0 {
					exitCode = ExitError
				}
			}
			break
		}
		switch op {
		case wsOpBinary:
			if len(payload) > 0 {
				_, _ = opts.Stdout.Write(payload)
			}
		case wsOpText:
			var ctrl struct {
				Type  string `json:"type"`
				Code  int    `json:"code"`
				Error string `json:"error"`
			}
			if json.Unmarshal(payload, &ctrl) == nil {
				switch ctrl.Type {
				case "exit":
					exitCode = ctrl.Code
				case "error":
					if ctrl.Error != "" {
						restoreTerm()
						_, _ = fmt.Fprintf(opts.Stderr, "\nao: sandbox PTY error: %s\n", ctrl.Error)
						if exitCode == 0 {
							exitCode = ExitError
						}
					}
				}
			}
		}
	}

	close(resizeDone)
	_ = ws.Close()
	bgWG.Wait()
	restoreTerm()

	if createdSession && !keep {
		// Always use a bounded detached shutdown context so Ctrl-C / SIGINT
		// canceling ctx still tears down the remote sandbox cleanly.
		stopCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 20*time.Second)
		defer cancel()
		if _, serr := client.StopSession(stopCtx, sessionID, "ao run completed"); serr != nil {
			_, _ = fmt.Fprintf(opts.Stderr, "ao: warning: failed to stop session %s: %v\n", sessionID, serr)
		}
		if !noSync && localDir != "" {
			reportPostRunWorkspaceDiff(stopCtx, client, sessionID, initialSeedRef, localDir, opts.Stderr)
		}
	} else if createdSession && keep {
		_, _ = fmt.Fprintf(opts.Stderr, "ao: sandbox session %s left running (re-attach with: ao shell --session %s)\n", sessionID, sessionID)
	}

	return exitCode
}

func reportPostRunWorkspaceDiff(ctx context.Context, client *ControlPlaneClient, sessionID, seedRef, localDir string, stderr io.Writer) {
	// Poll briefly for worker-daemon's post-stop checkpoint to replace the
	// initial seed_checkpoint_ref.
	var ckptRef string
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		sessResp, err := client.GetSession(ctx, sessionID)
		if err == nil {
			sessMap, _ := sessResp["session"].(map[string]any)
			if sessMap == nil {
				sessMap = sessResp
			}
			if ref := stringField(sessMap, "checkpoint_ref", ""); ref != "" && ref != seedRef {
				ckptRef = ref
				break
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(300 * time.Millisecond):
		}
	}
	if ckptRef == "" {
		return
	}
	archive, err := client.DownloadWorkspaceSnapshot(ctx, ckptRef, 0)
	if err != nil {
		return
	}
	diff, err := DiffWorkspaceSnapshot(ctx, localDir, archive)
	if err != nil {
		return
	}
	if len(diff.Entries) == 0 {
		return
	}
	_, _ = fmt.Fprintf(stderr, "ao: sandbox modified %d file(s) in %s (host untouched).\n", len(diff.Entries), localDir)
	_, _ = fmt.Fprintf(stderr, "    Inspect: ao session diff --no-checkpoint %s\n", sessionID)
	_, _ = fmt.Fprintf(stderr, "    Apply:   ao session apply --no-checkpoint %s\n", sessionID)
}
