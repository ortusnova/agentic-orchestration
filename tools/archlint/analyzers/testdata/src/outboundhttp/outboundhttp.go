package outboundhttp

import (
	"net/http"
	"time"
)

func badZeroClient() *http.Client {
	return &http.Client{} // want "zero-value http.Client"
}

func goodTimeoutClient() *http.Client {
	return &http.Client{Timeout: 10 * time.Second}
}

func badServer(h http.Handler) *http.Server {
	return &http.Server{Handler: h} // want "http.Server literal omits ReadHeaderTimeout"
}

func goodServer(h http.Handler) *http.Server {
	return &http.Server{Handler: h, ReadHeaderTimeout: 10 * time.Second}
}
