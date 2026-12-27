package hatchet

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net/netip"
	"net/url"
	"os"
	"slices"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/config"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/cp"
)

// DialConfig holds opaque gRPC transport options constructed inside package
// hatchet or hatchettest so callers outside internal/hatchet never import
// google.golang.org/grpc.
type DialConfig struct {
	opts []grpc.DialOption
}

// NewDialConfig wraps gRPC dial options into an opaque DialConfig.
func NewDialConfig(opts ...grpc.DialOption) *DialConfig {
	return &DialConfig{opts: slices.Clone(opts)}
}

// BearerCredentials puts this worker's Hatchet tenant token on every RPC as
// Authorization: Bearer <token> alongside worker identity and deploy_env
// metadata. The token is read from config.Hatchet.TokenFile, never from the
// configuration document, and is held only in memory: it is never logged and
// never written to a job's directory, so no smolvm guest can read it.
type BearerCredentials struct {
	TokenFile string
	WorkerID  string
	DeployEnv string
	// AllowInsecure permits sending the bearer token over plaintext h2c when
	// dialOptions explicitly selects insecure transport for a cluster-internal
	// (*.svc / *.svc.cluster.local) or loopback endpoint. Its zero value keeps
	// TLS mandatory.
	AllowInsecure bool
}

// GetRequestMetadata implements credentials.PerRPCCredentials.
func (b BearerCredentials) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	raw, err := os.ReadFile(b.TokenFile) // #nosec G304 -- operator configures token_file
	if err != nil {
		return nil, &AuthError{Reason: fmt.Sprintf("hatchet: token_file %s cannot be read", b.TokenFile), Err: err}
	}
	tok := strings.TrimSpace(string(raw))
	if tok == "" {
		return nil, &AuthError{Reason: fmt.Sprintf("hatchet: token_file %s is empty", b.TokenFile)}
	}
	md := map[string]string{"authorization": "Bearer " + tok}
	if b.WorkerID != "" {
		md[IdentityHeaderKey] = b.WorkerID
	}
	if b.DeployEnv != "" {
		md[DeployEnvHeaderKey] = b.DeployEnv
	}
	return md, nil
}

// RequireTransportSecurity implements credentials.PerRPCCredentials. The token
// crosses only a TLS connection unless dialOptions explicitly configured
// plaintext h2c for a cluster-internal (*.svc / *.svc.cluster.local) or
// loopback endpoint.
func (b BearerCredentials) RequireTransportSecurity() bool { return !b.AllowInsecure }

// AuthError is a token file that cannot be read or is empty.
type AuthError struct {
	Reason string
	Err    error
}

func (e *AuthError) Error() string {
	if e.Err != nil {
		return fmt.Sprintf("%s: %v", e.Reason, e.Err)
	}
	return e.Reason
}

func (e *AuthError) Unwrap() error { return e.Err }

// IdentityHeaderKey is the metadata key carrying the worker's identity, as
// worker-daemon declares it to the control plane.
const IdentityHeaderKey = "x-worker-id"

// DeployEnvHeaderKey is the metadata key carrying this worker's deploy_env,
// so a Pomerium policy and the engine's logs see which environment an RPC
// serves.
const DeployEnvHeaderKey = "x-hatchet-deploy-env"

// dialOptions builds the gRPC dial options that reach Hatchet either through
// Pomerium downstream_mtls (TLS / HTTPS) or directly over plaintext h2c for
// explicitly configured cluster-internal http:// endpoints, carrying the
// worker's bearer token on every RPC.
func dialOptions(cfg config.Config, tlsCfg *tls.Config) ([]grpc.DialOption, error) {
	if cfg.Hatchet == nil {
		return nil, errors.New("hatchet: config.hatchet is nil")
	}
	u, err := url.Parse(cfg.Hatchet.URL)
	if err != nil || u.Host == "" || u.Hostname() == "" {
		return nil, fmt.Errorf("hatchet: invalid url %q", cfg.Hatchet.URL)
	}
	var o []grpc.DialOption
	var trans credentials.TransportCredentials
	var allowInsecure bool
	var hasServerName bool
	switch u.Scheme {
	case "http":
		// Plaintext h2c is permitted ONLY for cluster-internal Kubernetes
		// service DNS (*.svc / *.svc.cluster.local) or loopback addresses.
		// External http:// hosts keep RequireTransportSecurity() == true so
		// grpc.NewClient fails closed instead of sending bearer tokens over cleartext.
		trans = insecure.NewCredentials()
		allowInsecure = isAllowedPlaintextHatchetHost(u.Hostname())
	default:
		if tlsCfg == nil {
			tlsCfg, err = cp.TLSConfig(cfg.ControlPlane.TLS)
			if err != nil {
				return nil, fmt.Errorf("hatchet: %w", err)
			}
		}
		switch {
		case u.Scheme == "https":
			tc := &tls.Config{MinVersion: tls.VersionTLS12}
			if tlsCfg != nil {
				tc = tlsCfg.Clone()
			}
			if tc.ServerName == "" {
				tc.ServerName = u.Hostname()
			}
			hasServerName = tc.ServerName != ""
			trans = credentials.NewTLS(tc)
		case tlsCfg != nil && len(tlsCfg.Certificates) > 0:
			hasServerName = tlsCfg.ServerName != ""
			trans = credentials.NewTLS(tlsCfg)
		default:
			// Unrecognized non-HTTPS scheme keeps TLS mandatory on the bearer
			// credential so dialing fails closed rather than leaking tokens.
			trans = insecure.NewCredentials()
		}
	}
	o = append(o,
		grpc.WithTransportCredentials(trans),
		grpc.WithPerRPCCredentials(BearerCredentials{
			TokenFile:     cfg.Hatchet.TokenFile,
			WorkerID:      cfg.WorkerID,
			DeployEnv:     cfg.DeployEnv,
			AllowInsecure: allowInsecure,
		}),
		grpc.WithKeepaliveParams(keepalive.ClientParameters{
			Time:                30 * time.Second,
			Timeout:             10 * time.Second,
			PermitWithoutStream: true,
		}),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(16<<20), grpc.MaxCallSendMsgSize(4<<20)),
	)
	// For plaintext h2c or TLS without an explicit ServerName, set the gRPC
	// authority to the URL's host. When TLS configures ServerName, gRPC
	// enforces authority == ServerName and rejects a conflicting host:port override.
	if !hasServerName {
		o = append(o, grpc.WithAuthority(u.Host))
	}
	return o, nil
}

// isAllowedPlaintextHatchetHost reports whether host is safe for plaintext h2c
// gRPC transport without TLS: loopback addresses (localhost, *.localhost,
// 127.0.0.1, ::1) or Kubernetes cluster-internal service DNS (*.svc,
// *.svc.cluster.local). All other hosts require TLS.
func isAllowedPlaintextHatchetHost(host string) bool {
	h := strings.ToLower(strings.TrimSuffix(strings.TrimSpace(host), "."))
	if h == "" || strings.HasPrefix(h, ".") || strings.Contains(h, "..") {
		return false
	}
	if h == "localhost" || strings.HasSuffix(h, ".localhost") {
		return true
	}
	if addr, err := netip.ParseAddr(h); err == nil {
		return addr.IsLoopback()
	}
	return strings.HasSuffix(h, ".svc") || strings.HasSuffix(h, ".svc.cluster.local")
}

// missingToken builds the error a dial reports when the token file is
// unreadable, without reading it twice on a packet-by-packet basis.
func missingToken(path string) error {
	raw, err := os.ReadFile(path) // #nosec G304 -- operator configures token_file
	if err != nil {
		return &AuthError{Reason: fmt.Sprintf("hatchet: token_file %s cannot be read", path), Err: err}
	}
	if strings.TrimSpace(string(raw)) == "" {
		return &AuthError{Reason: fmt.Sprintf("hatchet: token_file %s is empty", path)}
	}
	return nil
}

// callContext bounds a unary RPC.
func callContext(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	return context.WithTimeout(ctx, timeout)
}
