package aocli

import (
	"flag"
	"fmt"
	"strconv"
	"strings"
)

type stringSliceFlag []string

func (s *stringSliceFlag) String() string {
	return strings.Join(*s, ",")
}

func (s *stringSliceFlag) Set(val string) error {
	*s = append(*s, val)
	return nil
}

type optionalIntFlag struct {
	set bool
	val int
}

func (o *optionalIntFlag) String() string {
	if !o.set {
		return ""
	}
	return strconv.Itoa(o.val)
}

func (o *optionalIntFlag) Set(s string) error {
	v, err := strconv.Atoi(s)
	if err != nil {
		return err
	}
	o.val = v
	o.set = true
	return nil
}

type boolTargetFlag struct {
	target **bool
	value  bool
}

func (b *boolTargetFlag) String() string { return "false" }

func (b *boolTargetFlag) IsBoolFlag() bool { return true }

func (b *boolTargetFlag) Set(s string) error {
	parsed, err := strconv.ParseBool(s)
	if err != nil {
		return err
	}
	if parsed {
		v := b.value
		*b.target = &v
	}
	return nil
}

type trackedFloat64Flag struct {
	target *float64
	set    *bool
}

func (f *trackedFloat64Flag) String() string {
	if f == nil || f.target == nil {
		return "0"
	}
	return strconv.FormatFloat(*f.target, 'f', -1, 64)
}

func (f *trackedFloat64Flag) Set(s string) error {
	v, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return err
	}
	*f.target = v
	*f.set = true
	return nil
}

type globalFlags struct {
	ConfigFile      string
	URL             string
	Token           string
	TokenFile       string
	CredentialsFile string
	Cookie          string
	Headers         stringSliceFlag
	Timeout         float64
	TimeoutSet      bool
	Project         string
	Tenant          string
	JSON            bool
}

func (g *globalFlags) register(fs *flag.FlagSet) {
	fs.StringVar(&g.ConfigFile, "config", g.ConfigFile, "path to declarative ao config.yml (default: $AO_CONFIG or $XDG_CONFIG_HOME/ao/config.yml)")
	fs.StringVar(&g.URL, "url", g.URL, "control-plane base URL (default: $AO_URL, $AO_CONTROL_PLANE_URL, or config.yml)")
	fs.StringVar(&g.Token, "token", g.Token, "bearer API token (default: $AO_TOKEN or $AO_API_TOKEN)")
	fs.StringVar(&g.TokenFile, "token-file", g.TokenFile, "file containing bearer API token (default: $AO_API_TOKEN_FILE)")
	fs.StringVar(&g.CredentialsFile, "credentials-file", g.CredentialsFile, "path to ao OIDC credentials.json (default: ~/.config/ao/credentials.json)")
	fs.StringVar(&g.Cookie, "cookie", g.Cookie, "workbench_session cookie value (default: $AO_SESSION_COOKIE)")
	fs.Var(&g.Headers, "header", "extra HTTP header NAME:VALUE (repeatable)")
	fs.Var(&trackedFloat64Flag{target: &g.Timeout, set: &g.TimeoutSet}, "timeout", "HTTP request timeout in seconds")
	fs.StringVar(&g.Project, "project", g.Project, "optional project slug filter/scope")
	fs.StringVar(&g.Tenant, "tenant", g.Tenant, "optional tenant ID sent as X-Tenant-ID (default: $AO_TENANT, $AO_TENANT_ID, or config.yml)")
	fs.BoolVar(&g.JSON, "json", g.JSON, "emit machine-readable JSON output")
}

type boolFlagger interface {
	IsBoolFlag() bool
}

// parseFlagsInterspersed allows flags to appear before or after positional
// arguments, matching Python argparse semantics while using Go's stdlib flag.
func parseFlagsInterspersed(fs *flag.FlagSet, args []string) error {
	var flagArgs []string
	var posArgs []string

	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			posArgs = append(posArgs, args[i+1:]...)
			break
		}
		if !strings.HasPrefix(arg, "-") || arg == "-" {
			posArgs = append(posArgs, arg)
			continue
		}
		if arg == "-h" || arg == "--help" {
			return flag.ErrHelp
		}
		trimmed := strings.TrimLeft(arg, "-")
		name, _, hasEq := strings.Cut(trimmed, "=")
		f := fs.Lookup(name)
		if f == nil {
			// Let fs.Parse surface the standard unknown-flag error.
			flagArgs = append(flagArgs, arg)
			continue
		}
		flagArgs = append(flagArgs, arg)
		if hasEq {
			continue
		}
		if bf, ok := f.Value.(boolFlagger); ok && bf.IsBoolFlag() {
			continue
		}
		if i+1 < len(args) {
			i++
			flagArgs = append(flagArgs, args[i])
		}
	}

	reordered := make([]string, 0, len(flagArgs)+len(posArgs)+1)
	reordered = append(reordered, flagArgs...)
	if len(posArgs) > 0 {
		reordered = append(reordered, "--")
		reordered = append(reordered, posArgs...)
	}
	return fs.Parse(reordered)
}

func parseExtraHeaders(values []string) (map[string]string, error) {
	out := make(map[string]string, len(values))
	for _, raw := range values {
		name, val, found := strings.Cut(raw, ":")
		if !found || strings.TrimSpace(name) == "" {
			return nil, fmt.Errorf("invalid --header %q: expected 'Name: Value'", raw)
		}
		out[strings.TrimSpace(name)] = strings.TrimSpace(val)
	}
	return out, nil
}
