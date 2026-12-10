package hatchet

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/config"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/cp"
)

// BearerCredentials puts this worker's Hatchet tenant token on every RPC as
// Authorization: Bearer <token> alongside worker identity and deploy_env
// metadata. The token is read from config.Hatchet.TokenFile, never from the
// configuration document, and is held only in memory: it is never logged and
// never written to a job's directory, so no smolvm guest can read it.
type BearerCredentials struct {
	TokenFile string
	WorkerID  string
	DeployEnv string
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

// RequireTransportSecurity implements credentials.PerRPCCredentials: the
// token crosses only a TLS connection, the Pomerium downstream_mtls one.
func (b BearerCredentials) RequireTransportSecurity() bool { return true }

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

// dialOptions builds the gRPC dial options that reach Hatchet through
// Pomerium downstream_mtls with the worker's client certificate and trust
// store (cp.TLSConfig), carrying its bearer token on every RPC.
func dialOptions(cfg config.Config, tlsCfg *tls.Config) ([]grpc.DialOption, error) {
	if cfg.Hatchet == nil {
		return nil, errors.New("hatchet: config.hatchet is nil")
	}
	u, err := url.Parse(cfg.Hatchet.URL)
	if err != nil || u.Host == "" {
		return nil, fmt.Errorf("hatchet: invalid url %q", cfg.Hatchet.URL)
	}
	if tlsCfg == nil {
		tlsCfg, err = cp.TLSConfig(cfg.ControlPlane.TLS)
		if err != nil {
			return nil, fmt.Errorf("hatchet: %w", err)
		}
	}
	var o []grpc.DialOption
	var trans credentials.TransportCredentials
	switch {
	case u.Scheme == "https":
		tc := &tls.Config{MinVersion: tls.VersionTLS12}
		if tlsCfg != nil {
			tc = tlsCfg.Clone()
		}
		if tc.ServerName == "" {
			tc.ServerName = u.Hostname()
		}
		trans = credentials.NewTLS(tc)
	case tlsCfg != nil && len(tlsCfg.Certificates) > 0:
		trans = credentials.NewTLS(tlsCfg)
	default:
		// Plaintext is only ever a test or a loopback operator's choice. The
		// bearer token refuses it, so the dial fails rather than leaking.
		trans = insecure.NewCredentials()
	}
	o = append(o,
		grpc.WithTransportCredentials(trans),
		grpc.WithPerRPCCredentials(BearerCredentials{
			TokenFile: cfg.Hatchet.TokenFile,
			WorkerID:  cfg.WorkerID,
			DeployEnv: cfg.DeployEnv,
		}),
		grpc.WithKeepaliveParams(keepalive.ClientParameters{
			Time:                30 * time.Second,
			Timeout:             10 * time.Second,
			PermitWithoutStream: true,
		}),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(16<<20), grpc.MaxCallSendMsgSize(4<<20)),
	)
	// An http(s) URL reaches a Pomerium or engine behind a name; the gRPC
	// authority is that URL's host, unless the TLS names the server.
	if tlsCfg == nil || tlsCfg.ServerName == "" {
		o = append(o, grpc.WithAuthority(u.Host))
	}
	return o, nil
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
