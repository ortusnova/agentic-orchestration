package main

import (
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"
)

func main() {
	addr := flag.String("addr", envOrDefault("FAKE_GIT_ADDR", ":8091"), "HTTP listen address")
	tlsAddr := flag.String("tls-addr", envOrDefault("FAKE_GIT_TLS_ADDR", ":8444"), "Optional HTTPS listen address (active when --tls-cert and --tls-key are set)")
	tlsCert := flag.String("tls-cert", os.Getenv("FAKE_GIT_TLS_CERT"), "Path to TLS certificate PEM")
	tlsKey := flag.String("tls-key", os.Getenv("FAKE_GIT_TLS_KEY"), "Path to TLS private key PEM")
	dataDir := flag.String("data-dir", envOrDefault("FAKE_GIT_DATA_DIR", "/var/lib/fake-git/repos"), "Directory storing bare git repositories and PR state")
	baseURL := flag.String("base-url", os.Getenv("FAKE_GIT_BASE_URL"), "Optional external base URL for html_url/clone_url fields")
	flag.Parse()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	certPath := strings.TrimSpace(*tlsCert)
	keyPath := strings.TrimSpace(*tlsKey)
	if (certPath == "") != (keyPath == "") {
		logger.Error("both --tls-cert and --tls-key must be set together")
		os.Exit(1)
	}

	srv, err := NewServer(Config{
		DataDir: strings.TrimSpace(*dataDir),
		BaseURL: strings.TrimSpace(*baseURL),
		Logger:  logger,
	})
	if err != nil {
		logger.Error("initialize fake-git failed", slog.String("error", err.Error()))
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	handler := srv.Handler()
	errCh := make(chan error, 2)
	var servers []*http.Server
	var lc net.ListenConfig

	if httpAddr := strings.TrimSpace(*addr); httpAddr != "" {
		httpSrv := &http.Server{
			Addr:              httpAddr,
			Handler:           handler,
			ReadHeaderTimeout: 15 * time.Second,
			IdleTimeout:       120 * time.Second,
		}
		servers = append(servers, httpSrv)
		ln, err := lc.Listen(ctx, "tcp", httpAddr)
		if err != nil {
			logger.Error("listen http failed", slog.String("addr", httpAddr), slog.String("error", err.Error()))
			os.Exit(1)
		}
		logger.Info("fake-git http server listening", slog.String("addr", ln.Addr().String()), slog.String("data_dir", srv.dataDir))
		go func() {
			if err := httpSrv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
				errCh <- err
			}
		}()
	}

	if certPath != "" && keyPath != "" && strings.TrimSpace(*tlsAddr) != "" {
		cert, err := tls.LoadX509KeyPair(certPath, keyPath)
		if err != nil {
			logger.Error("load tls keypair failed", slog.String("error", err.Error()))
			os.Exit(1)
		}
		tlsHTTP := &http.Server{
			Addr:    strings.TrimSpace(*tlsAddr),
			Handler: handler,
			TLSConfig: &tls.Config{
				MinVersion:   tls.VersionTLS12,
				Certificates: []tls.Certificate{cert},
			},
			ReadHeaderTimeout: 15 * time.Second,
			IdleTimeout:       120 * time.Second,
		}
		servers = append(servers, tlsHTTP)
		ln, err := lc.Listen(ctx, "tcp", tlsHTTP.Addr)
		if err != nil {
			logger.Error("listen https failed", slog.String("addr", tlsHTTP.Addr), slog.String("error", err.Error()))
			os.Exit(1)
		}
		tlsLn := tls.NewListener(ln, tlsHTTP.TLSConfig)
		logger.Info("fake-git https server listening", slog.String("addr", ln.Addr().String()))
		go func() {
			if err := tlsHTTP.Serve(tlsLn); err != nil && !errors.Is(err, http.ErrServerClosed) {
				errCh <- err
			}
		}()
	}

	if len(servers) == 0 {
		logger.Error("no listeners configured; set --addr and/or --tls-addr with --tls-cert and --tls-key")
		os.Exit(1)
	}

	select {
	case <-ctx.Done():
		logger.Info("fake-git shutting down")
	case err := <-errCh:
		logger.Error("fake-git server error", slog.String("error", err.Error()))
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for _, s := range servers {
		if err := s.Shutdown(shutdownCtx); err != nil {
			logger.Warn("fake-git shutdown error", slog.String("addr", s.Addr), slog.String("error", err.Error()))
		}
	}
}

func envOrDefault(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}
