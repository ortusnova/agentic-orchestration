package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
)

// runProbe implements the built-in `ao-control probe` healthcheck subcommand
// replacing the legacy cp-probe binary. It supports both explicit flags
// (-url, -tcp, -bearer-file, -print, -timeout) and positional URL|tcp://HOST:PORT.
func runProbe(args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("ao-control probe", flag.ContinueOnError)
	fs.SetOutput(stderr)

	httpURL := fs.String("url", "", "HTTP(S) endpoint to probe (must return 2xx)")
	tcpAddr := fs.String("tcp", "", "TCP host:port (or tcp://host:port) to dial")
	bearerFile := fs.String("bearer-file", "", "send the token in this file as Authorization: Bearer")
	printBody := fs.Bool("print", false, "print the HTTP response body to stdout")
	timeout := fs.Duration("timeout", 5*time.Second, "probe timeout")

	if err := fs.Parse(args); err != nil {
		return err
	}
	if *timeout <= 0 {
		return fmt.Errorf("probe timeout must be positive (got %s)", *timeout)
	}

	targetURL := strings.TrimSpace(*httpURL)
	targetTCP := strings.TrimSpace(*tcpAddr)

	if targetURL != "" && targetTCP != "" {
		return fmt.Errorf("specify only one of -url or -tcp")
	}
	if targetURL == "" && targetTCP == "" {
		if fs.NArg() != 1 {
			return fmt.Errorf("usage: ao-control probe [-url URL | -tcp HOST:PORT] [-bearer-file FILE] [-print] [-timeout 5s] [URL|tcp://HOST:PORT]")
		}
		arg := strings.TrimSpace(fs.Arg(0))
		if strings.HasPrefix(arg, "tcp://") {
			targetTCP = arg
		} else {
			targetURL = arg
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()

	if targetTCP != "" {
		hostPort := targetTCP
		if strings.HasPrefix(targetTCP, "tcp://") {
			u, err := url.Parse(targetTCP)
			if err != nil || strings.TrimSpace(u.Host) == "" {
				return fmt.Errorf("invalid tcp target %q", targetTCP)
			}
			hostPort = u.Host
		}
		conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", hostPort)
		if err != nil {
			return err
		}
		return conn.Close()
	}

	u, err := url.Parse(targetURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return fmt.Errorf("invalid http(s) probe URL %q", targetURL)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil) // #nosec G704 -- explicit operator CLI health probe
	if err != nil {
		return err
	}
	if path := strings.TrimSpace(*bearerFile); path != "" {
		tok, err := readTrimmedSecret(path)
		if err != nil {
			return err
		}
		req.Header.Set("Authorization", "Bearer "+tok)
	}

	// Probes check the target directly regardless of HTTP_PROXY env vars.
	tr := &http.Transport{
		Proxy: nil,
		DialContext: (&net.Dialer{
			Timeout:   30 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          10,
		IdleConnTimeout:       30 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	}
	resp, err := (&http.Client{Transport: tr}).Do(req) // #nosec G704 -- explicit operator CLI health probe
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()

	if *printBody {
		if _, err := io.Copy(stdout, resp.Body); err != nil {
			return err
		}
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return fmt.Errorf("%s answered %s", u.Redacted(), resp.Status)
	}
	return nil
}

func readTrimmedSecret(path string) (string, error) {
	b, err := os.ReadFile(path) // #nosec G304 -- operator-configured secret file path
	if err != nil {
		return "", err
	}
	s := strings.TrimSpace(string(b))
	if s == "" {
		return "", fmt.Errorf("%s is empty", path)
	}
	return s, nil
}
