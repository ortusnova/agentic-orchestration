package httpx

import (
	"context"
	"crypto/tls"
	"log"
	"net"
	"net/http"
	"time"
)

const (
	// DefaultReadHeaderTimeout bounds reading HTTP request headers.
	DefaultReadHeaderTimeout = 15 * time.Second
	// DefaultIdleTimeout bounds idle HTTP keep-alive connections.
	DefaultIdleTimeout = 120 * time.Second
	// DefaultMaxHeaderBytes caps inbound HTTP request header size (64 KiB).
	DefaultMaxHeaderBytes = 64 << 10
	// DefaultReadTimeout bounds full request reads on non-streaming servers.
	DefaultReadTimeout = 30 * time.Second
	// DefaultWriteTimeout bounds response writes on non-streaming servers.
	DefaultWriteTimeout = 60 * time.Second
)

// ServerOptions configures an http.Server constructed by NewServer.
type ServerOptions struct {
	// ReadHeaderTimeout defaults to DefaultReadHeaderTimeout (15s).
	ReadHeaderTimeout time.Duration
	// IdleTimeout defaults to DefaultIdleTimeout (120s).
	IdleTimeout time.Duration
	// MaxHeaderBytes defaults to DefaultMaxHeaderBytes (64 KiB).
	MaxHeaderBytes int
	// ReadTimeout defaults to DefaultReadTimeout (30s) when Streaming is false.
	// When Streaming is true, zero leaves ReadTimeout disabled so long-lived
	// SSE/WebSocket/CONNECT streams are not aborted.
	ReadTimeout time.Duration
	// WriteTimeout defaults to DefaultWriteTimeout (60s) when Streaming is false.
	// When Streaming is true, zero leaves WriteTimeout disabled.
	WriteTimeout time.Duration
	// Streaming marks servers serving SSE, WebSocket, or HTTP CONNECT tunnels.
	Streaming bool
	// TLSConfig is cloned and hardened to MinVersion >= tls.VersionTLS12 when non-nil.
	TLSConfig *tls.Config
	// BaseContext optionally sets http.Server.BaseContext.
	BaseContext func(net.Listener) context.Context
	// ErrorLog optionally sets http.Server.ErrorLog.
	ErrorLog *log.Logger
}

// NewServer constructs an *http.Server with hardened timeout and header-size defaults.
func NewServer(addr string, handler http.Handler, opts ServerOptions) *http.Server {
	readHeader := opts.ReadHeaderTimeout
	if readHeader <= 0 {
		readHeader = DefaultReadHeaderTimeout
	}
	idle := opts.IdleTimeout
	if idle <= 0 {
		idle = DefaultIdleTimeout
	}
	maxHdr := opts.MaxHeaderBytes
	if maxHdr <= 0 {
		maxHdr = DefaultMaxHeaderBytes
	}
	readTimeout := opts.ReadTimeout
	writeTimeout := opts.WriteTimeout
	if !opts.Streaming {
		if readTimeout <= 0 {
			readTimeout = DefaultReadTimeout
		}
		if writeTimeout <= 0 {
			writeTimeout = DefaultWriteTimeout
		}
	}

	var tlsCfg *tls.Config
	if opts.TLSConfig != nil {
		tlsCfg = opts.TLSConfig.Clone()
		if tlsCfg.MinVersion < tls.VersionTLS12 {
			tlsCfg.MinVersion = tls.VersionTLS12
		}
	}

	return &http.Server{
		Addr:              addr,
		Handler:           handler,
		ReadHeaderTimeout: readHeader,
		ReadTimeout:       readTimeout,
		WriteTimeout:      writeTimeout,
		IdleTimeout:       idle,
		MaxHeaderBytes:    maxHdr,
		TLSConfig:         tlsCfg,
		BaseContext:       opts.BaseContext,
		ErrorLog:          opts.ErrorLog,
	}
}
