package config

import (
	"strings"
	"testing"
)

func envLookup(m map[string]string) func(string) string {
	return func(k string) string { return m[k] }
}

func TestApplyInClusterEnvResolvesPodIPAndEnforcesNestedFalse(t *testing.T) {
	baseJSON := `{
		"worker_id": "k8s-worker-0",
		"deploy_env": "prod",
		"backend": "k8s-sandbox",
		"control_plane": {"url": "http://sortie.agent-factory.svc.cluster.local:7690"},
		"k8s_sandbox": {
			"namespace": "agent-sandboxes",
			"template": "agent-gvisor",
			"sandbox_register_url": "http://agent-factory-acp-gateway.agent-factory.svc.cluster.local:8080/v1/sandbox/register"
		},
		"reserve": {"mem_gib": 1},
		"floor": {"disk_gib": 2},
		"state_dir": "/var/lib/worker-daemon"
	}`

	cfg, err := Parse([]byte(baseJSON))
	if err != nil {
		t.Fatalf("Parse() = %v", err)
	}
	if !cfg.IsInClusterK8sSandbox() {
		t.Fatal("IsInClusterK8sSandbox() = false, want true")
	}

	// Resolve POD_IP when forwarder_host is unset and enforce CAPABILITY_NESTED=false.
	resolved, err := ApplyInClusterEnv(cfg, envLookup(map[string]string{
		EnvPodIP:            "10.244.1.42",
		EnvCapabilityNested: "false",
	}))
	if err != nil {
		t.Fatalf("ApplyInClusterEnv() = %v", err)
	}
	if got := resolved.K8sSandboxSettings().ForwarderHost; got != "10.244.1.42" {
		t.Errorf("forwarder_host = %q, want 10.244.1.42", got)
	}
	if resolved.Smolvm.Nested == nil || *resolved.Smolvm.Nested {
		t.Errorf("Smolvm.Nested = %v, want false", resolved.Smolvm.Nested)
	}
	if err := resolved.ValidateZeroHostCredentials(); err != nil {
		t.Errorf("ValidateZeroHostCredentials() = %v, want nil", err)
	}

	// Original cfg must not be mutated in place.
	if cfg.K8sSandbox.ForwarderHost != "" {
		t.Errorf("input cfg.K8sSandbox.ForwarderHost mutated to %q", cfg.K8sSandbox.ForwarderHost)
	}

	// IPv6 POD_IP and explicit $POD_IP / ${POD_IP} placeholders resolve cleanly.
	for _, placeholder := range []string{"", "$POD_IP", "${POD_IP}"} {
		c := cfg
		k := cfg.K8sSandboxSettings()
		k.ForwarderHost = placeholder
		c.K8sSandbox = &k
		gotCfg, err := ApplyInClusterEnv(c, envLookup(map[string]string{
			EnvPodIP:            "fd00:10:244::42",
			EnvCapabilityNested: "0",
		}))
		if err != nil {
			t.Fatalf("placeholder %q: ApplyInClusterEnv() = %v", placeholder, err)
		}
		if got := gotCfg.K8sSandboxSettings().ForwarderHost; got != "fd00:10:244::42" {
			t.Errorf("placeholder %q: forwarder_host = %q, want fd00:10:244::42", placeholder, got)
		}
	}

	// Explicit concrete forwarder_host is preserved even when POD_IP is set.
	cExplicit := cfg
	kExplicit := cfg.K8sSandboxSettings()
	kExplicit.ForwarderHost = "worker-0.agent-factory.svc.cluster.local"
	cExplicit.K8sSandbox = &kExplicit
	gotExplicit, err := ApplyInClusterEnv(cExplicit, envLookup(map[string]string{
		EnvPodIP: "10.244.1.99",
	}))
	if err != nil {
		t.Fatalf("explicit forwarder_host: %v", err)
	}
	if got := gotExplicit.K8sSandboxSettings().ForwarderHost; got != "worker-0.agent-factory.svc.cluster.local" {
		t.Errorf("explicit forwarder_host = %q, want worker-0.agent-factory.svc.cluster.local", got)
	}
}

func TestApplyInClusterEnvFailClosedErrors(t *testing.T) {
	baseJSON := `{
		"worker_id": "k8s-worker-0",
		"backend": "k8s-sandbox",
		"control_plane": {"url": "http://sortie.agent-factory.svc.cluster.local:7690"},
		"k8s_sandbox": {
			"namespace": "agent-sandboxes",
			"sandbox_register_url": "http://agent-factory-acp-gateway.agent-factory.svc.cluster.local:8080/v1/sandbox/register"
		},
		"reserve": {"mem_gib": 1},
		"floor": {"disk_gib": 2},
		"state_dir": "/var/lib/worker-daemon"
	}`
	baseCfg, err := Parse([]byte(baseJSON))
	if err != nil {
		t.Fatal(err)
	}

	cases := map[string]struct {
		mutate  func(*Config)
		env     map[string]string
		wantErr string
	}{
		"CAPABILITY_NESTED=true": {
			env:     map[string]string{EnvCapabilityNested: "true"},
			wantErr: "CAPABILITY_NESTED",
		},
		"CAPABILITY_NESTED=1": {
			env:     map[string]string{EnvCapabilityNested: "1"},
			wantErr: "CAPABILITY_NESTED",
		},
		"CAPABILITY_NESTED invalid": {
			env:     map[string]string{EnvCapabilityNested: "maybe"},
			wantErr: "CAPABILITY_NESTED",
		},
		"smolvm.nested true on k8s-sandbox": {
			mutate: func(c *Config) {
				tr := true
				c.Smolvm.Nested = &tr
			},
			wantErr: "smolvm.nested",
		},
		"invalid POD_IP": {
			env:     map[string]string{EnvPodIP: "not-an-ip"},
			wantErr: "POD_IP",
		},
		"explicit $POD_IP unset": {
			mutate: func(c *Config) {
				k := c.K8sSandboxSettings()
				k.ForwarderHost = "$POD_IP"
				c.K8sSandbox = &k
			},
			wantErr: "POD_IP",
		},
		"static token_file with in-cluster auth": {
			mutate: func(c *Config) {
				k := c.K8sSandboxSettings()
				k.TokenFile = "/etc/worker-daemon/k8s-token"
				c.K8sSandbox = &k
			},
			wantErr: "k8s_sandbox.token_file",
		},
		"static k8s tls cert with in-cluster auth": {
			mutate: func(c *Config) {
				k := c.K8sSandboxSettings()
				k.TLS = TLS{CertFile: "/etc/worker/c.pem", KeyFile: "/etc/worker/k.pem"}
				c.K8sSandbox = &k
			},
			wantErr: "k8s_sandbox.tls",
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			c := baseCfg
			if tc.mutate != nil {
				tc.mutate(&c)
			}
			_, err := ApplyInClusterEnv(c, envLookup(tc.env))
			if err == nil {
				t.Fatalf("ApplyInClusterEnv() succeeded, want error containing %q", tc.wantErr)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("error = %q, want substring %q", err.Error(), tc.wantErr)
			}
		})
	}
}

func TestApplyInClusterEnvPreservesSmolvmBehavior(t *testing.T) {
	cfg, err := Parse([]byte(`{
		"worker_id": "worker-gpu-1",
		"control_plane": {"url": "http://127.0.0.1:7690"},
		"reserve": {"mem_gib": 8},
		"floor": {"disk_gib": 20},
		"state_dir": "/var/lib/worker-daemon"
	}`))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.IsInClusterK8sSandbox() {
		t.Fatal("smolvm config reported IsInClusterK8sSandbox() = true")
	}
	unchanged, err := ApplyInClusterEnv(cfg, envLookup(nil))
	if err != nil {
		t.Fatal(err)
	}
	if unchanged.Smolvm.Nested != nil {
		t.Errorf("Smolvm.Nested = %v, want nil when CAPABILITY_NESTED unset", unchanged.Smolvm.Nested)
	}
	disabled, err := ApplyInClusterEnv(cfg, envLookup(map[string]string{EnvCapabilityNested: "false"}))
	if err != nil {
		t.Fatal(err)
	}
	if disabled.Smolvm.Nested == nil || *disabled.Smolvm.Nested {
		t.Errorf("Smolvm.Nested = %v, want false when CAPABILITY_NESTED=false", disabled.Smolvm.Nested)
	}
}

func TestValidateZeroHostCredentials(t *testing.T) {
	clean, err := Parse([]byte(`{
		"worker_id": "k8s-worker-0",
		"deploy_env": "prod",
		"backend": "k8s-sandbox",
		"control_plane": {"url": "http://sortie.agent-factory.svc.cluster.local:7690"},
		"k8s_sandbox": {
			"namespace": "agent-sandboxes",
			"sandbox_register_url": "http://agent-factory-acp-gateway.agent-factory.svc.cluster.local:8080/v1/sandbox/register"
		},
		"reserve": {"mem_gib": 1},
		"floor": {"disk_gib": 2},
		"state_dir": "/var/lib/worker-daemon"
	}`))
	if err != nil {
		t.Fatal(err)
	}
	if err := clean.ValidateZeroHostCredentials(); err != nil {
		t.Fatalf("clean in-cluster config failed ValidateZeroHostCredentials: %v", err)
	}

	cases := map[string]struct {
		mutate  func(*Config)
		wantErr string
	}{
		"control_plane client cert": {
			mutate: func(c *Config) {
				c.ControlPlane.TLS = TLS{CertFile: "/etc/worker/client.pem", KeyFile: "/etc/worker/client.key"}
			},
			wantErr: "control_plane.tls",
		},
		"k8s kubeconfig": {
			mutate: func(c *Config) {
				k := c.K8sSandboxSettings()
				k.Kubeconfig = "/etc/worker/kubeconfig"
				c.K8sSandbox = &k
			},
			wantErr: "k8s_sandbox.kubeconfig",
		},
		"k8s token_file": {
			mutate: func(c *Config) {
				k := c.K8sSandboxSettings()
				k.TokenFile = "/etc/worker/k8s-token"
				c.K8sSandbox = &k
			},
			wantErr: "k8s_sandbox.token_file",
		},
		"k8s tls ca_file": {
			mutate: func(c *Config) {
				k := c.K8sSandboxSettings()
				k.TLS.CAFile = "/etc/worker/k8s-ca.pem"
				c.K8sSandbox = &k
			},
			wantErr: "k8s_sandbox.tls",
		},
		"smolvm env_files": {
			mutate: func(c *Config) {
				c.Smolvm.Images = map[string]Image{
					"img": {EnvFiles: map[string]string{"SECRET": "/etc/worker/secret"}},
				}
			},
			wantErr: "env_files",
		},
		"hatchet token_file": {
			mutate: func(c *Config) {
				c.Hatchet = &Hatchet{TokenFile: "/run/worker/hatchet-token"}
			},
			wantErr: "hatchet.token_file",
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			c := clean
			tc.mutate(&c)
			err := c.ValidateZeroHostCredentials()
			if err == nil {
				t.Fatalf("ValidateZeroHostCredentials() = nil, want error containing %q", tc.wantErr)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("error = %q, want substring %q", err.Error(), tc.wantErr)
			}
		})
	}
}
