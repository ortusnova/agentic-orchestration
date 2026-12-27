package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/acp-broker/internal/broker"
	"github.com/ortusnova/agentic-orchestration/acp-broker/internal/resume"
	"github.com/ortusnova/agentic-orchestration/acp-broker/internal/transcript"
	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

// Defaults for resumption.
const (
	// DefaultResumeSessionID is the session ID a broker uses when
	// transcript resumption is configured without one.
	DefaultResumeSessionID = "session"

	// DefaultResumeHarness is the rehydration mode a broker assumes when a
	// snapshot store is configured without -resume-harness.
	DefaultResumeHarness = resume.ModeHandoffReplay

	// resumeBound bounds the opening reads from and final writes to
	// central storage, so a store that hangs cannot hold a session.
	resumeBound = 30 * time.Second
)

var safeResumeValue = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)

// storeKind names where a store lives.
type storeKind int

// Kinds of store location.
const (
	storeFile storeKind = iota
	storeHTTP
)

// storeSpec is one store location: a directory, or an http(s) URL. Its
// zero value configures nothing.
type storeSpec struct {
	kind storeKind
	dir  string
	url  string
}

func (s storeSpec) configured() bool { return s.kind == storeHTTP || s.dir != "" }

// parseStoreSpec reads a -transcript-store or -snapshot-store value: an
// http(s) URL, or a directory path.
func parseStoreSpec(flagName, value string) (storeSpec, error) {
	if value == "" {
		return storeSpec{}, nil
	}
	if strings.Contains(value, "://") {
		u, err := url.Parse(value)
		switch {
		case err != nil:
			return storeSpec{}, fmt.Errorf("%s %q: %w", flagName, value, err)
		case u.Scheme != "http" && u.Scheme != "https":
			return storeSpec{}, fmt.Errorf("%s %q: want an http or https URL, or a directory", flagName, value)
		case u.Host == "":
			return storeSpec{}, fmt.Errorf("%s %q: the URL names no host", flagName, value)
		case u.User != nil || u.RawQuery != "" || u.Fragment != "":
			return storeSpec{}, fmt.Errorf("%s %q: want no credentials, query, or fragment in the URL; give the token in -resume-token-file", flagName, value)
		}
		return storeSpec{kind: storeHTTP, url: strings.TrimRight(value, "/")}, nil
	}
	dir := strings.TrimPrefix(value, "file://")
	if dir == "" {
		return storeSpec{}, fmt.Errorf("%s: the directory is empty", flagName)
	}
	return storeSpec{kind: storeFile, dir: dir}, nil
}

// resumeConfig is the validated resumption configuration.
type resumeConfig struct {
	workstreamID string
	sessionID    string
	workerID     string
	harness      string

	transcripts storeSpec
	snapshots   storeSpec
	token       secret.Secret

	// restoreRef is the snapshot a cross-host start restores before the
	// broker runs.
	restoreRef string

	// workspace is the directory the agent's session opens in: what a
	// checkpoint captures and a restore fills.
	workspace string

	cert, key, ca string
	client        *http.Client
}

// journaled reports whether a transcript store is configured.
func (c *resumeConfig) journaled() bool { return c.transcripts.configured() }

// resumeFromFlags validates the resumption flags. It reads the token file
// at once, so a bad configuration stops the broker before the agent starts.
// With no store flags it returns nil, and the broker relays as it always
// has.
func resumeFromFlags(f brokerFlags, workspace string) (*resumeConfig, error) {
	transcripts, err := parseStoreSpec("-transcript-store", f.transcriptStore)
	if err != nil {
		return nil, err
	}
	snapshots, err := parseStoreSpec("-snapshot-store", f.snapshotStore)
	if err != nil {
		return nil, err
	}
	cfg := &resumeConfig{
		workstreamID: f.resumeWorkstream,
		sessionID:    f.resumeSession,
		workerID:     f.resumeWorker,
		harness:      f.resumeHarness,
		transcripts:  transcripts,
		snapshots:    snapshots,
		restoreRef:   f.resumeSnapshot,
		workspace:    workspace,
		cert:         f.resumeClientCert,
		key:          f.resumeClientKey,
		ca:           f.resumeCA,
	}
	// A flag that only tunes resumption needs resumption turned on.
	for _, lone := range []struct{ name, value string }{
		{"-resume-token-file", f.resumeTokenFile},
		{"-resume-workstream", f.resumeWorkstream},
		{"-resume-session", f.resumeSession},
		{"-resume-worker", f.resumeWorker},
		{"-resume-harness", f.resumeHarness},
		{"-resume-client-cert", f.resumeClientCert},
		{"-resume-client-key", f.resumeClientKey},
		{"-resume-ca", f.resumeCA},
	} {
		if lone.value != "" && !transcripts.configured() && !snapshots.configured() {
			return nil, fmt.Errorf("%s needs -transcript-store or -snapshot-store", lone.name)
		}
	}
	if f.resumeSnapshot != "" {
		if !snapshots.configured() {
			return nil, errors.New("-resume-snapshot needs -snapshot-store")
		}
		if !transcripts.configured() {
			return nil, errors.New("-resume-snapshot needs -transcript-store")
		}
	}
	if !transcripts.configured() && !snapshots.configured() {
		return nil, nil
	}
	if snapshots.configured() {
		if cfg.workstreamID == "" {
			return nil, errors.New("snapshots are keyed by workstream: set -resume-workstream")
		}
		if cfg.sessionID == "" {
			return nil, errors.New("snapshots are keyed by session: set -resume-session")
		}
	}
	if transcripts.configured() && cfg.workstreamID == "" {
		return nil, errors.New("transcripts are keyed by workstream: set -resume-workstream")
	}
	if cfg.sessionID == "" {
		cfg.sessionID = DefaultResumeSessionID
	}
	if cfg.workerID == "" {
		host, err := os.Hostname()
		if err != nil || !safeResumeValue.MatchString(host) {
			return nil, errors.New("set -resume-worker: the host name is not a safe worker ID")
		}
		cfg.workerID = host
	}
	if !safeResumeValue.MatchString(cfg.workerID) {
		return nil, fmt.Errorf("-resume-worker %q: want letters, digits, '.', '_', or '-'", cfg.workerID)
	}
	if !safeResumeValue.MatchString(cfg.workstreamID) {
		return nil, fmt.Errorf("-resume-workstream %q: want letters, digits, '.', '_', or '-'", cfg.workstreamID)
	}
	if !safeResumeValue.MatchString(cfg.sessionID) {
		return nil, fmt.Errorf("-resume-session %q: want letters, digits, '.', '_', or '-'", cfg.sessionID)
	}
	if cfg.harness == "" {
		cfg.harness = DefaultResumeHarness
	}
	switch cfg.harness {
	case resume.ModeSessionLoad, resume.ModeHandoffReplay:
	default:
		return nil, fmt.Errorf("-resume-harness %q: want %s or %s", cfg.harness, resume.ModeSessionLoad, resume.ModeHandoffReplay)
	}
	if f.resumeTokenFile != "" {
		if cfg.token, err = readToken(f.resumeTokenFile); err != nil {
			return nil, fmt.Errorf("-resume-token-file: %w", err)
		}
	}
	for _, s := range []storeSpec{cfg.transcripts, cfg.snapshots} {
		if s.kind == storeHTTP && cfg.token.IsEmpty() {
			return nil, errors.New("the central store authenticates every request: set -resume-token-file")
		}
	}
	if (cfg.cert == "") != (cfg.key == "") {
		return nil, errors.New("-resume-client-cert and -resume-client-key go together")
	}
	if cfg.transcripts.kind == storeHTTP || cfg.snapshots.kind == storeHTTP || cfg.ca != "" || cfg.cert != "" {
		client, err := buildResumeHTTPClient(cfg.ca, cfg.cert, cfg.key)
		if err != nil {
			return nil, err
		}
		cfg.client = client
	}
	if cfg.restoreRef != "" {
		parts, ok := validSnapshotRef(cfg.restoreRef)
		if !ok {
			return nil, fmt.Errorf("-resume-snapshot %q: want WORKSTREAM/SESSION/SNAPSHOT", cfg.restoreRef)
		}
		if parts[0] != cfg.workstreamID || parts[1] != cfg.sessionID {
			return nil, fmt.Errorf("-resume-snapshot %q: outside %s/%s", cfg.restoreRef, cfg.workstreamID, cfg.sessionID)
		}
	}
	return cfg, nil
}

// validSnapshotRef reports whether ref is three safe path segments and returns them.
func validSnapshotRef(ref string) ([]string, bool) {
	parts := strings.Split(ref, "/")
	if len(parts) != 3 {
		return nil, false
	}
	for _, p := range parts {
		if !safeResumeValue.MatchString(p) {
			return nil, false
		}
	}
	return parts, true
}

// transcriptStore returns the central transcript store, or nil when none
// is configured.
func (c *resumeConfig) transcriptStore(redactor *secret.Redactor) (transcript.Store, error) {
	switch c.transcripts.kind {
	case storeHTTP:
		client, err := c.httpClient()
		if err != nil {
			return nil, err
		}
		return &transcript.HTTPStore{BaseURL: c.transcripts.url, Token: c.token, Client: client, Redactor: redactor}, nil
	case storeFile:
		return transcript.NewFileStore(c.transcripts.dir)
	}
	return nil, nil
}

// snapshotStore returns the workspace snapshot store, or nil when none is
// configured.
func (c *resumeConfig) snapshotStore(redactor *secret.Redactor) (resume.SnapshotStore, error) {
	switch c.snapshots.kind {
	case storeHTTP:
		client, err := c.httpClient()
		if err != nil {
			return nil, err
		}
		return &resume.HTTPSnapshotStore{BaseURL: c.snapshots.url, Token: c.token, Client: client, Redactor: redactor}, nil
	case storeFile:
		return resume.NewFileSnapshotStore(c.snapshots.dir)
	}
	return nil, nil
}

// httpClient is the client the central stores use: mTLS when a client
// certificate is configured, and the system's roots extended by -resume-ca.
// Fails closed if TLS/mTLS configuration cannot be loaded.
func (c *resumeConfig) httpClient() (*http.Client, error) {
	if c.client != nil {
		return c.client, nil
	}
	return buildResumeHTTPClient(c.ca, c.cert, c.key)
}

func buildResumeHTTPClient(caPath, certPath, keyPath string) (*http.Client, error) {
	tlsCfg := &tls.Config{MinVersion: tls.VersionTLS12}
	if caPath != "" {
		pool, err := loadCertPool(caPath)
		if err != nil {
			return nil, fmt.Errorf("-resume-ca: %w", err)
		}
		tlsCfg.RootCAs = pool
	}
	if certPath != "" {
		cert, err := tls.LoadX509KeyPair(certPath, keyPath)
		if err != nil {
			return nil, fmt.Errorf("-resume-client-cert/-resume-client-key: %w", err)
		}
		tlsCfg.Certificates = []tls.Certificate{cert}
	}
	return &http.Client{
		Timeout: resume.DefaultSnapshotTimeout,
		Transport: &http.Transport{
			Proxy:                 http.ProxyFromEnvironment,
			TLSClientConfig:       tlsCfg,
			ResponseHeaderTimeout: 30 * time.Second,
			DialContext:           (&net.Dialer{Timeout: 10 * time.Second}).DialContext,
		},
	}, nil
}

// loadCertPool reads PEM certificates into a pool.
func loadCertPool(path string) (*x509.CertPool, error) {
	pemData, err := os.ReadFile(path) //nolint:gosec // G304: the operator names the CA file
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pemData) {
		return nil, fmt.Errorf("%s holds no PEM certificate", path)
	}
	return pool, nil
}

// sessionResumption is a broker's opt-in resumption: the journal that
// records the session, plus what a cross-host start restores first.
type sessionResumption struct {
	journal *broker.Journal
	harness *brokerHarness
	restore *resume.Result
}

// openResumption opens the session's central stores. On a cross-host start
// with -resume-snapshot it first restores the workspace snapshot into the
// agent's workspace, then opens the journal that records the session as
// held by this worker.
func openResumption(ctx context.Context, cfg *resumeConfig, redactor *secret.Redactor, logger *slog.Logger) (*sessionResumption, error) {
	transcripts, err := cfg.transcriptStore(redactor)
	if err != nil {
		return nil, err
	}
	snapshots, err := cfg.snapshotStore(redactor)
	if err != nil {
		return nil, err
	}
	harness := &brokerHarness{supportsLoad: cfg.harness == resume.ModeSessionLoad, log: logger}
	open := &sessionResumption{harness: harness}
	harness.handoff = open.handoffPrompt

	if cfg.journaled() {
		if snapshots != nil && cfg.restoreRef != "" {
			restore, err := resume.Rehydrate(ctx, transcripts, snapshots, cfg.workstreamID, cfg.sessionID, cfg.workerID, cfg.restoreRef, cfg.workspace, harness)
			if err != nil {
				return nil, fmt.Errorf("restore snapshot %s: %w", cfg.restoreRef, err)
			}
			open.restore = &restore
			logger.Info("workspace restored",
				slog.String("snapshot", restore.SnapshotRef), slog.String("head", restore.HeadSHA),
				slog.String("from_worker", restore.PreviousWorkerID), slog.String("mode", restore.Mode))
		}
		journal, err := broker.NewJournal(ctx, broker.JournalConfig{
			Transcripts:         transcripts,
			Snapshots:           snapshots,
			WorkstreamID:        cfg.workstreamID,
			SessionID:           cfg.sessionID,
			WorkerID:            cfg.workerID,
			Locator:             cfg.workspace,
			Restored:            restoredRef(open.restore),
			RestoredHeadSHA:     restoredHeadSHA(open.restore),
			Harness:             cfg.harness,
			SupportsSessionLoad: cfg.harness == resume.ModeSessionLoad,
			Redactor:            redactor,
			Logger:              logger,
		})
		if err != nil {
			return nil, err
		}
		open.journal = journal
	} else if snapshots != nil {
		// Snapshots without a transcript cannot name a checkpoint; a
		// restore still needs one to read.
		logger.Warn("a snapshot store alone records nothing: set -transcript-store too")
	}
	return open, nil
}

func restoredRef(res *resume.Result) string {
	if res == nil {
		return ""
	}
	return res.SnapshotRef
}

func restoredHeadSHA(res *resume.Result) string {
	if res == nil {
		return ""
	}
	return res.HeadSHA
}

// brokerHarness is the resume.HarnessDriver of a broker: it records how the
// session resumes on this host. The broker itself carries both cases out:
// the driver's own session/load for a harness that supports it, or a fresh
// session whose first prompt is the canonical handoff.
type brokerHarness struct {
	supportsLoad bool
	handoff      func() string
	log          *slog.Logger
}

// SupportsSessionLoad reports whether the harness loads a session that
// began on another host.
func (h *brokerHarness) SupportsSessionLoad() bool { return h.supportsLoad }

// LoadSession records that the driver resumes the session under its own ID.
func (h *brokerHarness) LoadSession(_ context.Context, sessionID, workspaceDir string) error {
	h.log.Info("session resumes on this host", slog.String("session_id", sessionID), slog.String("workspace", workspaceDir))
	return nil
}

// StartFreshWithHandoff returns the ID of the fresh session the driver
// starts with the handoff prompt as its first prompt.
func (h *brokerHarness) StartFreshWithHandoff(_ context.Context, workstreamID, _, _ string) (string, error) {
	return workstreamID + "-restored", nil
}

// handoffPrompt is the canonical handoff prompt the broker sends as the
// first prompt of a fresh session, empty when the session is not replayed.
func (h *brokerHarness) handoffPrompt() string {
	if h.handoff == nil {
		return ""
	}
	return h.handoff()
}
