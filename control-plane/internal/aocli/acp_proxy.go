package aocli

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"
)

// ACPProxyOptions configures RunACPProxy.
type ACPProxyOptions struct {
	WSURL        string
	Headers      http.Header
	Secrets      []string
	Timeout      time.Duration
	DrainTimeout time.Duration
	Stdin        io.Reader
	Stdout       io.Writer
	// TransformClientFrame optionally rewrites an outgoing client JSON-RPC
	// frame before it is sent over WebSocket (for example, auto-packing and
	// uploading a local Host-RO workspace snapshot on session/new). Returning
	// an error fails closed by sending a JSON-RPC error response for that frame
	// ID back to Stdout instead of forwarding it upstream.
	TransformClientFrame func(ctx context.Context, line string) (string, error)
}

// RunACPProxy runs the bidirectional stdio NDJSON <-> WebSocket /api/v1/acp
// proxy shim for editors and acp-ui.
func RunACPProxy(ctx context.Context, opts ACPProxyOptions) error {
	drainTimeout := opts.DrainTimeout
	if drainTimeout <= 0 {
		drainTimeout = 2 * time.Second
	}
	ws, err := DialWS(ctx, opts.WSURL, WSConfig{
		Headers:          opts.Headers,
		Timeout:          opts.Timeout,
		HandshakeSecrets: opts.Secrets,
	})
	if err != nil {
		return err
	}
	defer func() { _ = ws.Close() }()

	var (
		mu         sync.Mutex
		stdoutMu   sync.Mutex
		pendingIDs = map[string]struct{}{}
		stdinEOF   bool
	)
	writeStdoutLine := func(s string) error {
		stdoutMu.Lock()
		defer stdoutMu.Unlock()
		_, werr := io.WriteString(opts.Stdout, s+"\n")
		return werr
	}
	allDrained := make(chan struct{})
	var drainOnce sync.Once
	markDrained := func() {
		drainOnce.Do(func() { close(allDrained) })
	}

	wsDone := make(chan error, 1)
	stdinDone := make(chan error, 1)

	// Pump WebSocket -> stdout.
	go func() {
		for {
			msg, err := ws.RecvText()
			if err != nil {
				if errors.Is(err, io.EOF) {
					wsDone <- nil
				} else {
					wsDone <- err
				}
				return
			}
			cleaned := strings.TrimRight(msg, "\r\n")
			if werr := writeStdoutLine(cleaned); werr != nil {
				wsDone <- werr
				return
			}
			var parsed map[string]any
			if json.Unmarshal([]byte(cleaned), &parsed) == nil {
				idVal, hasID := parsed["id"]
				_, hasResult := parsed["result"]
				_, hasError := parsed["error"]
				if hasID && idVal != nil && (hasResult || hasError) {
					if key := canonicalJSONKey(idVal); key != "" {
						mu.Lock()
						delete(pendingIDs, key)
						done := stdinEOF && len(pendingIDs) == 0
						mu.Unlock()
						if done {
							markDrained()
							wsDone <- nil
							return
						}
					}
				}
			}
		}
	}()

	// Pump stdin -> WebSocket.
	go func() {
		br := bufio.NewReader(opts.Stdin)
		for {
			line, err := br.ReadString('\n')
			if line != "" {
				text := strings.TrimSpace(line)
				if text != "" {
					var parsed map[string]any
					parsedOK := json.Unmarshal([]byte(text), &parsed) == nil
					if opts.TransformClientFrame != nil {
						transformed, terr := opts.TransformClientFrame(ctx, text)
						if terr != nil {
							if parsedOK {
								if idVal, hasID := parsed["id"]; hasID && idVal != nil {
									errFrame, merr := json.Marshal(map[string]any{
										"jsonrpc": "2.0",
										"id":      idVal,
										"error": map[string]any{
											"code":    -32000,
											"message": Redact(terr.Error(), opts.Secrets...),
										},
									})
									if merr == nil {
										if werr := writeStdoutLine(string(errFrame)); werr != nil {
											stdinDone <- werr
											return
										}
									}
								}
							}
							goto checkReadErr
						}
						if transformed != "" {
							text = transformed
							parsed = nil
							parsedOK = json.Unmarshal([]byte(text), &parsed) == nil
						}
					}
					if parsedOK {
						idVal, hasID := parsed["id"]
						_, hasMethod := parsed["method"]
						if hasID && idVal != nil && hasMethod {
							if key := canonicalJSONKey(idVal); key != "" {
								mu.Lock()
								pendingIDs[key] = struct{}{}
								mu.Unlock()
							}
						}
					}
					if serr := ws.SendText(text); serr != nil {
						stdinDone <- serr
						return
					}
				}
			}
		checkReadErr:
			if err != nil {
				mu.Lock()
				stdinEOF = true
				done := len(pendingIDs) == 0
				mu.Unlock()
				if done {
					markDrained()
				}
				if errors.Is(err, io.EOF) {
					stdinDone <- nil
				} else {
					stdinDone <- err
				}
				return
			}
		}
	}()

	select {
	case <-ctx.Done():
		_ = ws.Close()
		return ctx.Err()
	case err := <-wsDone:
		_ = ws.Close()
		return err
	case err := <-stdinDone:
		if err != nil {
			_ = ws.Close()
			return err
		}
		// Wait briefly for in-flight JSON-RPC replies to drain before closing.
		timer := time.NewTimer(drainTimeout)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			_ = ws.Close()
			return ctx.Err()
		case <-allDrained:
		case werr := <-wsDone:
			_ = ws.Close()
			return werr
		case <-timer.C:
		}
		_ = ws.Close()
		return nil
	}
}

func canonicalJSONKey(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		return ""
	}
	return string(b)
}

func deriveHTTPBaseURL(explicitBase, wsURL string) string {
	b := strings.TrimRight(strings.TrimSpace(explicitBase), "/")
	if strings.HasPrefix(b, "http://") || strings.HasPrefix(b, "https://") {
		return b
	}
	u := strings.TrimSpace(wsURL)
	switch {
	case strings.HasPrefix(u, "ws://"):
		u = "http://" + strings.TrimPrefix(u, "ws://")
	case strings.HasPrefix(u, "wss://"):
		u = "https://" + strings.TrimPrefix(u, "wss://")
	default:
		return ""
	}
	if idx := strings.Index(u, "/api/v1/acp"); idx > 0 {
		u = u[:idx]
	}
	return strings.TrimRight(u, "/")
}

func isRemoteWorkspaceURI(raw string) bool {
	s := strings.ToLower(strings.TrimSpace(raw))
	return strings.HasPrefix(s, "git://") || strings.HasPrefix(s, "scratch://") || strings.HasPrefix(s, "files://")
}

func parseJSONObject(line string) (map[string]any, bool) {
	var out map[string]any
	if err := json.Unmarshal([]byte(line), &out); err != nil || out == nil {
		return nil, false
	}
	return out, true
}

// newACPProxyLocalWorkspaceTransformer returns a TransformClientFrame hook that
// transparently packs and CAS-syncs a local Host-RO workspace snapshot whenever
// any ACP harness sends `session/new` targeting a local directory (via `cwd` or
// `local://<path>`), rewriting it to `scratch://<slug>` + `seedCheckpointRef`.
func newACPProxyLocalWorkspaceTransformer(client *ControlPlaneClient) func(ctx context.Context, line string) (string, error) {
	return newACPProxyLocalWorkspaceTransformerWithOptions(client, "off", nil, ResolvedWorkspaceConfig{
		Tier:          "auto",
		Tier1GitDepth: DefaultTier1GitDepth,
	})
}

func newACPProxyLocalWorkspaceTransformerWithOptions(client *ControlPlaneClient, forgeAccess string, explicitRepos []ForgeRepoSpec, wsCfg ResolvedWorkspaceConfig) func(ctx context.Context, line string) (string, error) {
	return func(ctx context.Context, line string) (string, error) {
		frame, ok := parseJSONObject(line)
		if !ok {
			return line, nil
		}
		method, _ := frame["method"].(string)
		if method != "session/new" {
			return line, nil
		}
		params, _ := frame["params"].(map[string]any)
		if params == nil {
			return line, nil
		}
		wsURI := strings.TrimSpace(firstNonEmpty(
			stringField(params, "workspaceUri", ""),
			stringField(params, "workspace_uri", ""),
			stringField(params, "workspace", ""),
		))
		if isRemoteWorkspaceURI(wsURI) {
			return line, nil
		}
		var localDir string
		if after, ok := strings.CutPrefix(wsURI, "local://"); ok {
			localDir = strings.TrimSpace(after)
		} else if cwd := strings.TrimSpace(stringField(params, "cwd", "")); cwd != "" && !isRemoteWorkspaceURI(cwd) {
			localDir = cwd
		}
		if localDir == "" {
			return line, nil
		}

		var forgeRepos []ForgeRepoSpec
		var originRepo string
		if len(explicitRepos) > 0 {
			forgeRepos = append(forgeRepos, explicitRepos...)
			if detected := DetectGitHubOriginRepo(ctx, localDir); detected != "" {
				originRepo = detected
			} else {
				originRepo = explicitRepos[0].Repository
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
			return "", fmt.Errorf("local workspace sync failed: %w", err)
		}
		params["workspaceUri"] = resolved.WorkspaceURI
		if len(forgeRepos) > 0 {
			params["forgeRepos"] = forgeRepos
		}
		meta, _ := params["metadata"].(map[string]any)
		if meta == nil {
			meta = map[string]any{}
		}
		meta["local_workspace_path"] = resolved.RootDir
		meta["workspace_tier"] = resolved.Tier
		if resolved.Tier == "local-cow" {
			params["localCowHost"] = resolved.LocalCoWHost
			params["nested"] = true
			prof := strings.TrimSpace(stringField(params, "profile", ""))
			if prof == "" || prof == "standard" {
				params["profile"] = "nested"
			}
			if resolved.Tier2WorkerID != "" {
				meta["tier2_worker_id"] = resolved.Tier2WorkerID
			}
		} else {
			params["seedCheckpointRef"] = resolved.SnapshotRef
			meta["workspace_file_count"] = resolved.FileCount
			meta["workspace_compressed_bytes"] = resolved.CompressedBytes
			meta["workspace_snapshot_cached"] = resolved.Cached
		}
		params["metadata"] = meta
		frame["params"] = params
		out, err := json.Marshal(frame)
		if err != nil {
			return "", err
		}
		return string(out), nil
	}
}
