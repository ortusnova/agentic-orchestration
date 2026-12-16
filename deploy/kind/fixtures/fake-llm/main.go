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
	tlsAddr := flag.String("tls-addr", envOrDefault("FAKE_LLM_TLS_ADDR", ":8443"), "HTTPS listen address for LLM endpoints")
	tlsCert := flag.String("tls-cert", os.Getenv("FAKE_LLM_TLS_CERT"), "Path to TLS certificate PEM")
	tlsKey := flag.String("tls-key", os.Getenv("FAKE_LLM_TLS_KEY"), "Path to TLS private key PEM")
	adminAddr := flag.String("admin-addr", envOrDefault("FAKE_LLM_ADMIN_ADDR", ":8090"), "HTTP listen address for health, admin, and debug LLM endpoints")
	flag.Parse()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	certPath := strings.TrimSpace(*tlsCert)
	keyPath := strings.TrimSpace(*tlsKey)
	if (certPath == "") != (keyPath == "") {
		logger.Error("both --tls-cert and --tls-key must be set together")
		os.Exit(1)
	}

	srv := NewServer(logger)
	handler := srv.Handler()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	errCh := make(chan error, 2)
	var servers []*http.Server
	var lc net.ListenConfig

	if addr := strings.TrimSpace(*adminAddr); addr != "" {
		adminHTTP := &http.Server{
			Addr:              addr,
			Handler:           handler,
			ReadHeaderTimeout: 15 * time.Second,
			IdleTimeout:       120 * time.Second,
		}
		servers = append(servers, adminHTTP)
		ln, err := lc.Listen(ctx, "tcp", addr)
		if err != nil {
			logger.Error("listen admin http failed", slog.String("addr", addr), slog.String("error", err.Error()))
			os.Exit(1)
		}
		logger.Info("fake-llm http server listening", slog.String("addr", ln.Addr().String()))
		go func() {
			if err := adminHTTP.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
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
		logger.Info("fake-llm https server listening", slog.String("addr", ln.Addr().String()))
		go func() {
			if err := tlsHTTP.Serve(tlsLn); err != nil && !errors.Is(err, http.ErrServerClosed) {
				errCh <- err
			}
		}()
	}

	if len(servers) == 0 {
		logger.Error("no listeners configured; set --admin-addr and/or --tls-addr with --tls-cert and --tls-key")
		os.Exit(1)
	}

	select {
	case <-ctx.Done():
		logger.Info("fake-llm shutting down")
	case err := <-errCh:
		logger.Error("fake-llm server error", slog.String("error", err.Error()))
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for _, s := range servers {
		if err := s.Shutdown(shutdownCtx); err != nil {
			logger.Warn("fake-llm shutdown error", slog.String("addr", s.Addr), slog.String("error", err.Error()))
		}
	}
}

func envOrDefault(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}
