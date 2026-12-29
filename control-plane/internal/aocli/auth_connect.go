package aocli

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

func lookupAuthProviderConfig(cfg ClientConfigFile, provider string) AuthProviderClientConfig {
	if len(cfg.AuthProviders) == 0 {
		return AuthProviderClientConfig{}
	}
	if v, ok := cfg.AuthProviders[provider]; ok {
		return v
	}
	for k, v := range cfg.AuthProviders {
		if strings.EqualFold(strings.TrimSpace(k), provider) {
			return v
		}
	}
	return AuthProviderClientConfig{}
}

func resolveAuthConnectCredential(
	ctx context.Context,
	provider string,
	flagCred string,
	flagCredFile string,
	provCfg AuthProviderClientConfig,
	opts Options,
) (cred, source string, err error) {
	if s := strings.TrimSpace(flagCred); s != "" {
		return s, "", nil
	}
	if p := strings.TrimSpace(flagCredFile); p != "" {
		val, rerr := readTrimmedFile(p, opts.Env)
		if rerr != nil {
			return "", "", fmt.Errorf("cannot read credential file %s: %w", p, rerr)
		}
		return val, p, nil
	}
	if envName := strings.TrimSpace(provCfg.CredentialEnv); envName != "" && opts.Env != nil {
		if val := strings.TrimSpace(opts.Env(envName)); val != "" {
			return val, "$" + envName, nil
		}
	}
	if cmdStr := strings.TrimSpace(provCfg.CredentialCommand); cmdStr != "" {
		parts := strings.Fields(cmdStr)
		if len(parts) > 0 {
			cmd := exec.CommandContext(ctx, parts[0], parts[1:]...) // #nosec G204 -- user-configured credential_command in ~/.config/ao/config.yml
			out, cerr := cmd.Output()
			if cerr != nil {
				return "", "", fmt.Errorf("credential_command %q failed: %w", cmdStr, cerr)
			}
			if val := strings.TrimSpace(string(out)); val != "" {
				return val, "credential_command (" + parts[0] + ")", nil
			}
		}
	}

	// Built-in standard local discovery so bare `ao auth connect github` works
	// out of the box without flags. Never hijack explicit piped stdin with
	// ambient host `gh auth token`.
	switch provider {
	case "github":
		if opts.Env != nil {
			for _, envKey := range []string{"GITHUB_TOKEN", "GH_TOKEN"} {
				if val := strings.TrimSpace(opts.Env(envKey)); val != "" {
					return val, "$" + envKey, nil
				}
			}
		}
		defaultTokPath := filepath.Join(defaultConfigDir(opts.Env), "github.token")
		if val, rerr := readTrimmedFile(defaultTokPath, opts.Env); rerr == nil && val != "" {
			return val, defaultTokPath, nil
		}
	case "deepinfra":
		if opts.Env != nil {
			if val := strings.TrimSpace(opts.Env("DEEPINFRA_API_KEY")); val != "" {
				return val, "$DEEPINFRA_API_KEY", nil
			}
		}
	}

	// Explicit stdin pipe takes precedence over ambient host CLI helpers.
	if provCfg.CredentialDir == "" && opts.Stdin != nil && opts.ExplicitStdin {
		val, rerr := readNoEchoLine(opts.Stdin)
		if rerr != nil {
			return "", "", fmt.Errorf("read %s credential: %w", provider, rerr)
		}
		if val != "" {
			return val, "prompt", nil
		}
	}

	// Interactive masked prompt fallback when running on a terminal.
	if provCfg.CredentialDir == "" && opts.Stdin != nil {
		if f, ok := opts.Stdin.(*os.File); ok && isTerminalFD(f.Fd()) {
			_, _ = fmt.Fprintf(opts.Stderr, "Enter %s token/credential: ", provider)
			val, rerr := readNoEchoLine(opts.Stdin)
			_, _ = fmt.Fprintln(opts.Stderr)
			if rerr != nil {
				return "", "", fmt.Errorf("read %s credential: %w", provider, rerr)
			}
			return val, "prompt", nil
		}
	}

	// Last-resort fallback for bare `ao auth connect github` when not piped and
	// PATH is explicitly present in opts.Env (preventing tests with empty Env
	// from invoking live host `gh auth token`).
	if provider == "github" && (opts.Env == nil || strings.TrimSpace(opts.Env("PATH")) != "") {
		if ghBin, lerr := exec.LookPath("gh"); lerr == nil {
			cmd := exec.CommandContext(ctx, ghBin, "auth", "token") // #nosec G204 -- fixed gh binary reading authenticated CLI token
			if opts.Env != nil {
				var envSlice []string
				for _, k := range []string{"PATH", "HOME", "XDG_CONFIG_HOME", "GH_CONFIG_DIR", "GH_HOST"} {
					if v := opts.Env(k); v != "" {
						envSlice = append(envSlice, k+"="+v)
					}
				}
				cmd.Env = envSlice
			}
			out, cerr := cmd.Output()
			if cerr == nil {
				if val := strings.TrimSpace(string(out)); val != "" {
					return val, "gh auth token", nil
				}
			}
		}
	}
	return "", "", nil
}
