package config

import (
	"fmt"
	"maps"
	"net/netip"
	"os"
	"strings"
)

// Environment variables and defaults for in-cluster Kubernetes k8s-sandbox
// worker pods running under PodSecurity: restricted and readOnlyRootFilesystem.
const (
	// EnvPodIP is the Kubernetes Downward API variable carrying the worker
	// pod's IP address, resolved into k8s_sandbox.forwarder_host when unset or
	// set to "$POD_IP" / "${POD_IP}".
	EnvPodIP = "POD_IP"

	// EnvCapabilityNested controls whether nested virtualization may be
	// advertised. On k8s-sandbox workers it must be false (or unset); setting
	// it to true fails closed.
	EnvCapabilityNested = "CAPABILITY_NESTED"

	// DefaultInClusterStateDir is the writable state directory prepared in the
	// worker-daemon-k8s image for readOnlyRootFilesystem: true pods.
	DefaultInClusterStateDir = "/var/lib/worker-daemon"
)

// IsInClusterK8sSandbox reports whether c runs the k8s-sandbox backend using
// in-cluster Kubernetes ServiceAccount authentication (no explicit api_server
// or kubeconfig).
func (c Config) IsInClusterK8sSandbox() bool {
	if c.Backend != BackendK8sSandbox {
		return false
	}
	kcfg := c.K8sSandboxSettings()
	return kcfg.APIServer == "" && kcfg.Kubeconfig == ""
}

// ValidateZeroHostCredentials verifies that c names no static host credentials
// or host TLS client certificates/CA files, as required for zero-host-credential
// in-cluster k8s-sandbox pods.
func (c Config) ValidateZeroHostCredentials() error {
	if c.ControlPlane.TLS.CertFile != "" || c.ControlPlane.TLS.KeyFile != "" || c.ControlPlane.TLS.CAFile != "" {
		return fieldError("control_plane.tls", "must be empty for zero-host-credential in-cluster operation")
	}
	kcfg := c.K8sSandboxSettings()
	if kcfg.Kubeconfig != "" {
		return fieldError("k8s_sandbox.kubeconfig", "must be empty for zero-host-credential in-cluster operation")
	}
	if kcfg.TokenFile != "" {
		return fieldError("k8s_sandbox.token_file", "must be empty for zero-host-credential in-cluster operation")
	}
	if kcfg.TLS.CertFile != "" || kcfg.TLS.KeyFile != "" || kcfg.TLS.CAFile != "" {
		return fieldError("k8s_sandbox.tls", "must be empty for zero-host-credential in-cluster operation")
	}
	if c.Smolvm.AllowUnsafeEnvFiles {
		return fieldError("smolvm.allow_unsafe_env_files", "must be false for zero-host-credential in-cluster operation")
	}
	for ref, img := range c.Smolvm.Images {
		if len(img.EnvFiles) > 0 {
			return fieldError("smolvm.images."+ref+".env_files", "must be empty for zero-host-credential in-cluster operation")
		}
	}
	if c.Hatchet != nil {
		if c.Hatchet.TokenFile != "" {
			return fieldError("hatchet.token_file", "must be empty for zero-host-credential in-cluster operation")
		}
		if c.Hatchet.ACPGateway != nil && c.Hatchet.ACPGateway.TokenFile != "" {
			return fieldError("hatchet.acp_gateway.token_file", "must be empty for zero-host-credential in-cluster operation")
		}
	}
	return nil
}

// ResolveInCluster applies Kubernetes pod environment variables from the
// process environment onto cfg.
func ResolveInCluster(cfg Config) (Config, error) {
	return ApplyInClusterEnv(cfg, os.Getenv)
}

// ApplyInClusterEnv resolves POD_IP for k8s_sandbox.forwarder_host, enforces
// CAPABILITY_NESTED=false for k8s-sandbox workers, and rejects static
// k8s_sandbox credentials when using in-cluster ServiceAccount authentication.
func ApplyInClusterEnv(cfg Config, getenv func(string) string) (Config, error) {
	if getenv == nil {
		getenv = os.Getenv
	}
	next := cfg

	if rawNested := strings.TrimSpace(getenv(EnvCapabilityNested)); rawNested != "" {
		nested, ok := parseEnvBool(rawNested)
		if !ok {
			return Config{}, fieldError(EnvCapabilityNested, fmt.Sprintf("must be a boolean (true/false/1/0), got %q", rawNested))
		}
		if next.Backend == BackendK8sSandbox && nested {
			return Config{}, fieldError(EnvCapabilityNested, "must be false for k8s-sandbox workers (nested virtualization is unsupported)")
		}
		if !nested {
			f := false
			next.Smolvm.Nested = &f
		}
	}

	if next.Backend != BackendK8sSandbox {
		return next, nil
	}

	if next.Smolvm.Nested != nil && *next.Smolvm.Nested {
		return Config{}, fieldError("smolvm.nested", "must be false for k8s-sandbox workers (nested virtualization is unsupported)")
	}
	f := false
	next.Smolvm.Nested = &f

	kcfg := next.K8sSandboxSettings()
	if len(kcfg.ForwarderAddrs) > 0 {
		kcfg.ForwarderAddrs = maps.Clone(kcfg.ForwarderAddrs)
	}

	switch strings.TrimSpace(kcfg.ForwarderHost) {
	case "", "$" + EnvPodIP, "${" + EnvPodIP + "}":
		explicitPlaceholder := strings.TrimSpace(kcfg.ForwarderHost) != ""
		podIP := strings.TrimSpace(getenv(EnvPodIP))
		if podIP == "" {
			if explicitPlaceholder {
				return Config{}, fieldError("k8s_sandbox.forwarder_host", EnvPodIP+" environment variable is unset")
			}
		} else {
			addr, err := netip.ParseAddr(podIP)
			if err != nil {
				return Config{}, fieldError("k8s_sandbox.forwarder_host", fmt.Sprintf("%s %q must be a valid IP address", EnvPodIP, podIP))
			}
			kcfg.ForwarderHost = addr.String()
		}
	}

	if kcfg.APIServer == "" && kcfg.Kubeconfig == "" {
		if kcfg.TokenFile != "" {
			return Config{}, fieldError("k8s_sandbox.token_file", "must be empty when using in-cluster ServiceAccount authentication")
		}
		if kcfg.TLS.CertFile != "" || kcfg.TLS.KeyFile != "" || kcfg.TLS.CAFile != "" {
			return Config{}, fieldError("k8s_sandbox.tls", "must be empty when using in-cluster ServiceAccount authentication")
		}
	}

	next.K8sSandbox = &kcfg
	return next, nil
}

func parseEnvBool(s string) (bool, bool) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "1", "true":
		return true, true
	case "0", "false":
		return false, true
	default:
		return false, false
	}
}
