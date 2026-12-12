package workspace

import (
	"bytes"
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/secret"
)

const propfindRequestBody = `<?xml version="1.0" encoding="utf-8"?>` +
	`<D:propfind xmlns:D="DAV:">` +
	`<D:prop>` +
	`<D:resourcetype/>` +
	`<D:getetag/>` +
	`<D:getcontentlength/>` +
	`<D:getlastmodified/>` +
	`</D:prop>` +
	`</D:propfind>`

// WebDAVEntry represents one resource returned by a WebDAV PROPFIND response.
type WebDAVEntry struct {
	Href          string
	ETag          string
	ContentLength int64
	LastModified  time.Time
	IsDir         bool
}

// PutOptions controls conditional headers sent on WebDAV PUT requests.
type PutOptions struct {
	IfMatch     string
	IfNoneMatch string
	ContentType string
}

// PutResult captures metadata returned by a successful WebDAV PUT.
type PutResult struct {
	ETag       string
	StatusCode int
}

// PreconditionError is returned when WebDAV rejects a conditional PUT or DELETE
// with 412 Precondition Failed due to a concurrent upstream modification.
type PreconditionError struct {
	Path         string
	ExpectedETag string
	ServerETag   string
	StatusCode   int
}

func (e *PreconditionError) Error() string {
	return fmt.Sprintf("webdav 412 Precondition Failed on %q (expected ETag %q, server ETag %q)",
		e.Path, e.ExpectedETag, e.ServerETag)
}

func (e *PreconditionError) Unwrap() error {
	return ErrPreconditionFailed
}

// WebDAVClient performs RFC 4918 WebDAV requests using a worker-held secret.Token.
type WebDAVClient struct {
	baseURL    *url.URL
	httpClient *http.Client
}

// NewWebDAVClient constructs a WebDAV client rooted at baseURL.
// Embedded URL credentials are rejected fail-closed.
func NewWebDAVClient(rawBaseURL string, httpClient *http.Client) (*WebDAVClient, error) {
	cleaned := strings.TrimSpace(rawBaseURL)
	u, err := url.Parse(cleaned)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, fmt.Errorf("%w: invalid WebDAV base URL %q", ErrInvalidURI, rawBaseURL)
	}
	if u.User != nil {
		return nil, fmt.Errorf("%w: WebDAV base URL must not embed credentials", ErrInvalidURI)
	}
	u.RawQuery = ""
	u.Fragment = ""
	u.Path = strings.TrimRight(u.Path, "/")

	hc := httpClient
	if hc == nil {
		hc = &http.Client{Timeout: 30 * time.Second}
	}
	return &WebDAVClient{
		baseURL:    u,
		httpClient: hc,
	}, nil
}

// BasePath returns the path prefix of the WebDAV server's base URL (e.g. "" or "/remote.php").
func (c *WebDAVClient) BasePath() string {
	return c.baseURL.Path
}

func (c *WebDAVClient) buildURL(remotePath string) string {
	// Encode each segment individually so slashes are preserved while special
	// filename characters are properly percent-encoded.
	trimmed := strings.TrimPrefix(remotePath, "/")
	var encoded string
	if trimmed != "" {
		segs := strings.Split(trimmed, "/")
		for i, seg := range segs {
			segs[i] = url.PathEscape(seg)
		}
		encoded = "/" + strings.Join(segs, "/")
	}
	if strings.HasSuffix(remotePath, "/") && !strings.HasSuffix(encoded, "/") {
		encoded += "/"
	}
	u := *c.baseURL
	u.RawPath = u.Path + encoded
	u.Path = u.Path + "/" + trimmed
	if trimmed == "" {
		u.Path = u.Path + "/"
	}
	return u.String()
}

func (c *WebDAVClient) doRequest(
	ctx context.Context,
	method string,
	remotePath string,
	body io.Reader,
	headers map[string]string,
	token secret.Token,
) (*http.Response, error) {
	if token.Empty() {
		return nil, ErrMissingCredentials
	}
	req, err := http.NewRequestWithContext(ctx, method, c.buildURL(remotePath), body)
	if err != nil {
		return nil, sanitizeTokenErr(err, token)
	}
	req.Header.Set("Authorization", "Bearer "+token.Reveal())
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, sanitizeTokenErr(err, token)
	}
	return resp, nil
}

// Propfind lists a single WebDAV resource or collection using Depth "0" or "1".
func (c *WebDAVClient) Propfind(
	ctx context.Context,
	remotePath string,
	depth string,
	token secret.Token,
) ([]WebDAVEntry, error) {
	if depth == "" {
		depth = "1"
	}
	resp, err := c.doRequest(
		ctx,
		"PROPFIND",
		remotePath,
		strings.NewReader(propfindRequestBody),
		map[string]string{
			"Depth":        depth,
			"Content-Type": "application/xml; charset=utf-8",
		},
		token,
	)
	if err != nil {
		return nil, fmt.Errorf("webdav PROPFIND %q: %w", remotePath, err)
	}
	defer func() { _ = resp.Body.Close() }()

	raw, readErr := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
	if readErr != nil {
		return nil, fmt.Errorf("read PROPFIND response for %q: %w", remotePath, sanitizeTokenErr(readErr, token))
	}
	if resp.StatusCode != http.StatusMultiStatus && resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("webdav PROPFIND %q failed: HTTP %d", remotePath, resp.StatusCode)
	}
	entries, parseErr := parseMultistatus(raw)
	if parseErr != nil {
		return nil, fmt.Errorf("parse PROPFIND XML for %q: %w", remotePath, parseErr)
	}
	return entries, nil
}

// Get downloads a remote file bounded strictly by maxBytes. If the response
// exceeds maxBytes, Get returns ErrWorkspaceSizeLimitExceeded without reading
// the rest of the stream.
func (c *WebDAVClient) Get(
	ctx context.Context,
	remotePath string,
	maxBytes int64,
	token secret.Token,
) ([]byte, string, error) {
	resp, err := c.doRequest(ctx, http.MethodGet, remotePath, nil, nil, token)
	if err != nil {
		return nil, "", fmt.Errorf("webdav GET %q: %w", remotePath, err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		return nil, "", fmt.Errorf("webdav GET %q failed: HTTP %d", remotePath, resp.StatusCode)
	}
	if resp.ContentLength > 0 && resp.ContentLength > maxBytes {
		return nil, "", fmt.Errorf("%w: file %q content-length %d exceeds remaining budget %d",
			ErrWorkspaceSizeLimitExceeded, remotePath, resp.ContentLength, maxBytes)
	}

	limited := io.LimitReader(resp.Body, maxBytes+1)
	data, readErr := io.ReadAll(limited)
	if readErr != nil {
		return nil, "", fmt.Errorf("read GET body for %q: %w", remotePath, sanitizeTokenErr(readErr, token))
	}
	if int64(len(data)) > maxBytes {
		return nil, "", fmt.Errorf("%w: file %q stream exceeded remaining budget %d bytes",
			ErrWorkspaceSizeLimitExceeded, remotePath, maxBytes)
	}
	return data, strings.TrimSpace(resp.Header.Get("ETag")), nil
}

// Head fetches the current ETag of remotePath.
func (c *WebDAVClient) Head(ctx context.Context, remotePath string, token secret.Token) (string, error) {
	resp, err := c.doRequest(ctx, http.MethodHead, remotePath, nil, nil, token)
	if err != nil {
		return "", fmt.Errorf("webdav HEAD %q: %w", remotePath, err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("webdav HEAD %q failed: HTTP %d", remotePath, resp.StatusCode)
	}
	return strings.TrimSpace(resp.Header.Get("ETag")), nil
}

// Mkcol ensures a WebDAV collection exists. 201 Created and 405 Method Not
// Allowed (already exists) are treated as success.
func (c *WebDAVClient) Mkcol(ctx context.Context, remotePath string, token secret.Token) error {
	resp, err := c.doRequest(ctx, "MKCOL", remotePath, nil, nil, token)
	if err != nil {
		return fmt.Errorf("webdav MKCOL %q: %w", remotePath, err)
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	switch resp.StatusCode {
	case http.StatusCreated, http.StatusOK, http.StatusNoContent, http.StatusMethodNotAllowed:
		return nil
	default:
		return fmt.Errorf("webdav MKCOL %q failed: HTTP %d", remotePath, resp.StatusCode)
	}
}

// Put uploads data to remotePath with optional If-Match / If-None-Match guards.
func (c *WebDAVClient) Put(
	ctx context.Context,
	remotePath string,
	data []byte,
	opts PutOptions,
	token secret.Token,
) (PutResult, error) {
	headers := make(map[string]string, 3)
	if opts.ContentType != "" {
		headers["Content-Type"] = opts.ContentType
	} else {
		headers["Content-Type"] = "application/octet-stream"
	}
	if opts.IfMatch != "" {
		headers["If-Match"] = opts.IfMatch
	}
	if opts.IfNoneMatch != "" {
		headers["If-None-Match"] = opts.IfNoneMatch
	}
	resp, err := c.doRequest(ctx, http.MethodPut, remotePath, bytes.NewReader(data), headers, token)
	if err != nil {
		return PutResult{}, fmt.Errorf("webdav PUT %q: %w", remotePath, err)
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))

	serverETag := strings.TrimSpace(resp.Header.Get("ETag"))
	if resp.StatusCode == http.StatusPreconditionFailed {
		return PutResult{ETag: serverETag, StatusCode: resp.StatusCode}, &PreconditionError{
			Path:         remotePath,
			ExpectedETag: opts.IfMatch,
			ServerETag:   serverETag,
			StatusCode:   resp.StatusCode,
		}
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return PutResult{StatusCode: resp.StatusCode}, fmt.Errorf("webdav PUT %q failed: HTTP %d", remotePath, resp.StatusCode)
	}
	return PutResult{ETag: serverETag, StatusCode: resp.StatusCode}, nil
}

// Delete removes remotePath guarded by If-Match when ifMatchETag is non-empty.
func (c *WebDAVClient) Delete(
	ctx context.Context,
	remotePath string,
	ifMatchETag string,
	token secret.Token,
) error {
	headers := map[string]string{}
	if ifMatchETag != "" {
		headers["If-Match"] = ifMatchETag
	}
	resp, err := c.doRequest(ctx, http.MethodDelete, remotePath, nil, headers, token)
	if err != nil {
		return fmt.Errorf("webdav DELETE %q: %w", remotePath, err)
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))

	if resp.StatusCode == http.StatusPreconditionFailed {
		return &PreconditionError{
			Path:         remotePath,
			ExpectedETag: ifMatchETag,
			ServerETag:   strings.TrimSpace(resp.Header.Get("ETag")),
			StatusCode:   resp.StatusCode,
		}
	}
	if resp.StatusCode == http.StatusNotFound || (resp.StatusCode >= 200 && resp.StatusCode < 300) {
		return nil
	}
	return fmt.Errorf("webdav DELETE %q failed: HTTP %d", remotePath, resp.StatusCode)
}

// sanitizeTokenErr ensures the raw bearer token can never appear in returned error strings.
func sanitizeTokenErr(err error, token secret.Token) error {
	if err == nil || token.Empty() {
		return err
	}
	raw := token.Reveal()
	msg := err.Error()
	if !strings.Contains(msg, raw) {
		return err
	}
	return errors.New(strings.ReplaceAll(msg, raw, "[redacted]"))
}

// XML structs for RFC 4918 multistatus responses. Using local element names
// matches D:, d:, or default DAV: namespace prefixes transparently.
type davMultistatus struct {
	Responses []davResponse `xml:"response"`
}

type davResponse struct {
	Href      string        `xml:"href"`
	Propstats []davPropstat `xml:"propstat"`
}

type davPropstat struct {
	Status string  `xml:"status"`
	Prop   davProp `xml:"prop"`
}

type davProp struct {
	ResourceType  davResourceType `xml:"resourcetype"`
	GetETag       string          `xml:"getetag"`
	ContentLength string          `xml:"getcontentlength"`
	LastModified  string          `xml:"getlastmodified"`
}

type davResourceType struct {
	Collection *struct{} `xml:"collection"`
}

func parseMultistatus(raw []byte) ([]WebDAVEntry, error) {
	var ms davMultistatus
	if err := xml.Unmarshal(raw, &ms); err != nil {
		return nil, err
	}
	out := make([]WebDAVEntry, 0, len(ms.Responses))
	for _, r := range ms.Responses {
		entry := WebDAVEntry{Href: strings.TrimSpace(r.Href)}
		for _, ps := range r.Propstats {
			// Prefer 200 OK propstats; skip 404 Not Found propstats.
			if ps.Status != "" && !strings.Contains(ps.Status, " 200 ") {
				continue
			}
			if ps.Prop.ResourceType.Collection != nil {
				entry.IsDir = true
			}
			if etag := strings.TrimSpace(ps.Prop.GetETag); etag != "" {
				entry.ETag = etag
			}
			if cl := strings.TrimSpace(ps.Prop.ContentLength); cl != "" {
				if n, err := strconv.ParseInt(cl, 10, 64); err == nil && n >= 0 {
					entry.ContentLength = n
				}
			}
			if lm := strings.TrimSpace(ps.Prop.LastModified); lm != "" {
				if t, err := http.ParseTime(lm); err == nil {
					entry.LastModified = t
				}
			}
		}
		out = append(out, entry)
	}
	return out, nil
}
