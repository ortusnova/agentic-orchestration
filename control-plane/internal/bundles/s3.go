package bundles

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"path"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/httpx"
)

const (
	defaultS3Region = "us-east-1"
	s3ServiceName   = "s3"
)

// S3StoreConfig configures an S3/MinIO-compatible [S3Store] using pure Go
// stdlib AWS Signature Version 4 signing (zero external SDK dependencies).
type S3StoreConfig struct {
	// Endpoint is the S3/MinIO base URL (e.g., https://minio.internal:9000).
	Endpoint string
	// Bucket is the target bucket name.
	Bucket string
	// Region is the AWS SigV4 signing region (defaults to "us-east-1").
	Region string
	// Prefix optionally scopes all objects under a key prefix inside Bucket.
	Prefix string
	// AccessKeyID and SecretAccessKey authenticate SigV4 requests.
	AccessKeyID     string
	SecretAccessKey string
	SessionToken    string
	// UsePathStyle defaults to true when Endpoint is custom (MinIO/SeaweedFS).
	// Set to false only when virtual-hosted-style bucket DNS is required.
	UsePathStyle *bool
	// MaxBytes bounds a single uploaded object (defaults to DefaultMaxObjectBytes).
	MaxBytes int64
	// RequireTenant fails closed with ErrInvalidKey when ContextWithTenant is
	// missing or empty on Store operations.
	RequireTenant bool
	// HTTPClient optionally overrides the HTTP client.
	HTTPClient *http.Client
	// Now optionally overrides the clock for deterministic SigV4 tests.
	Now func() time.Time
}

// S3Store stores Git seed bundles and interactive checkpoints in an
// S3/MinIO-compatible object store with SHA-256 integrity metadata.
type S3Store struct {
	endpoint      *url.URL
	bucket        string
	region        string
	prefix        string
	accessKey     string
	secretKey     string
	sessionToken  string
	usePathStyle  bool
	maxBytes      int64
	requireTenant bool
	client        *http.Client
	nowFn         func() time.Time
}

// NewS3Store validates cfg and constructs a ready S3Store.
func NewS3Store(cfg S3StoreConfig) (*S3Store, error) {
	u, err := url.Parse(strings.TrimSpace(cfg.Endpoint))
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil {
		return nil, fmt.Errorf("bundles: invalid s3 endpoint %q", cfg.Endpoint)
	}
	bucket := strings.TrimSpace(cfg.Bucket)
	if bucket == "" || strings.ContainsAny(bucket, "/\\ \t\r\n") {
		return nil, fmt.Errorf("bundles: invalid s3 bucket %q", cfg.Bucket)
	}
	ak := strings.TrimSpace(cfg.AccessKeyID)
	sk := strings.TrimSpace(cfg.SecretAccessKey)
	if ak == "" || sk == "" {
		return nil, errors.New("bundles: s3 access_key_id and secret_access_key are required")
	}
	region := strings.TrimSpace(cfg.Region)
	if region == "" {
		region = defaultS3Region
	}
	prefix := strings.Trim(strings.TrimSpace(cfg.Prefix), "/")
	if prefix != "" {
		if _, err := SanitizeKey(prefix); err != nil {
			return nil, fmt.Errorf("bundles: invalid s3 prefix: %w", err)
		}
	}
	usePathStyle := true
	if cfg.UsePathStyle != nil {
		usePathStyle = *cfg.UsePathStyle
	}
	maxBytes := cfg.MaxBytes
	if maxBytes <= 0 {
		maxBytes = DefaultMaxObjectBytes
	}
	client := cfg.HTTPClient
	if client == nil {
		client = httpx.NewOutboundClient(httpx.OutboundPolicy{
			Timeout:              2 * time.Minute,
			AllowPrivateNetworks: true,
			AllowLoopback:        false,
			RedirectMode:         httpx.RedirectReject,
		})
	} else {
		cloned := *client
		if cloned.CheckRedirect == nil {
			cloned.CheckRedirect = httpx.RejectRedirect
		}
		client = &cloned
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	return &S3Store{
		endpoint:      u,
		bucket:        bucket,
		region:        region,
		prefix:        prefix,
		accessKey:     ak,
		secretKey:     sk,
		sessionToken:  strings.TrimSpace(cfg.SessionToken),
		usePathStyle:  usePathStyle,
		maxBytes:      maxBytes,
		requireTenant: cfg.RequireTenant,
		client:        client,
		nowFn:         nowFn,
	}, nil
}

func (s *S3Store) objectURL(ctx context.Context, ns Namespace, rawKey string) (cleanKey, fullURL string, err error) {
	if err := ValidateNamespace(ns); err != nil {
		return "", "", err
	}
	key, err := SanitizeKey(rawKey)
	if err != nil {
		return "", "", err
	}
	objPath := string(ns) + "/" + key
	if rawTenant, hasTenant := TenantFromContext(ctx); hasTenant || s.requireTenant {
		cleanTenant, terr := SanitizeTenantID(rawTenant)
		if terr != nil {
			return "", "", terr
		}
		objPath = "tenants/" + cleanTenant + "/" + objPath
	}
	if s.prefix != "" {
		objPath = s.prefix + "/" + objPath
	}

	u := *s.endpoint
	basePath := strings.TrimRight(u.Path, "/")
	if s.usePathStyle {
		u.Path = basePath + "/" + s.bucket + "/" + objPath
	} else {
		u.Host = s.bucket + "." + u.Host
		u.Path = basePath + "/" + objPath
	}
	return key, u.String(), nil
}

// Put buffers up to MaxBytes, computes and checks SHA-256 integrity, and
// uploads the object with AWS SigV4 authentication and X-Amz-Meta-Sha256.
func (s *S3Store) Put(ctx context.Context, ns Namespace, key string, r io.Reader, opts PutOptions) (ObjectMeta, error) {
	if r == nil {
		return ObjectMeta{}, errors.New("bundles: reader is nil")
	}
	cleanKey, targetURL, err := s.objectURL(ctx, ns, key)
	if err != nil {
		return ObjectMeta{}, err
	}
	expectedSHA, err := NormalizeSHA256(opts.ExpectedSHA256)
	if err != nil {
		return ObjectMeta{}, err
	}
	limit := effectiveMaxBytes(s.maxBytes, opts.MaxBytes)

	data, err := io.ReadAll(io.LimitReader(r, limit+1))
	if err != nil {
		return ObjectMeta{}, fmt.Errorf("bundles: read upload payload: %w", err)
	}
	if int64(len(data)) > limit {
		return ObjectMeta{}, fmt.Errorf("%w: limit %d bytes", ErrTooLarge, limit)
	}

	sum := sha256.Sum256(data)
	gotSHA := hex.EncodeToString(sum[:])
	if expectedSHA != "" && gotSHA != expectedSHA {
		return ObjectMeta{}, fmt.Errorf("%w: got %s, want %s", ErrIntegrityMismatch, gotSHA, expectedSHA)
	}

	contentType := strings.TrimSpace(opts.ContentType)
	if contentType == "" {
		contentType = DefaultContentType
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, targetURL, bytes.NewReader(data)) // #nosec G704 -- operator-configured S3 endpoint
	if err != nil {
		return ObjectMeta{}, fmt.Errorf("bundles: build s3 put request: %w", err)
	}
	req.ContentLength = int64(len(data))
	req.Header.Set("Content-Type", contentType)
	req.Header.Set("X-Amz-Meta-Sha256", gotSHA)
	s.signRequest(req, gotSHA)

	resp, err := s.client.Do(req) // #nosec G704 -- operator-configured S3 endpoint
	if err != nil {
		return ObjectMeta{}, fmt.Errorf("bundles: s3 put: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4<<10))
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated && resp.StatusCode != http.StatusNoContent {
		return ObjectMeta{}, fmt.Errorf("bundles: s3 put answered HTTP %d", resp.StatusCode)
	}
	return ObjectMeta{
		Namespace:   ns,
		Key:         cleanKey,
		Size:        int64(len(data)),
		SHA256:      gotSHA,
		ContentType: contentType,
		UpdatedAt:   s.nowFn().UTC(),
	}, nil
}

// Get fetches an object from S3 and wraps its body in a SHA-256 verifier when
// X-Amz-Meta-Sha256 metadata is present.
func (s *S3Store) Get(ctx context.Context, ns Namespace, key string) (io.ReadCloser, ObjectMeta, error) {
	cleanKey, targetURL, err := s.objectURL(ctx, ns, key)
	if err != nil {
		return nil, ObjectMeta{}, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, targetURL, nil) // #nosec G704 -- operator-configured S3 endpoint
	if err != nil {
		return nil, ObjectMeta{}, fmt.Errorf("bundles: build s3 get request: %w", err)
	}
	s.signRequest(req, emptySHA256Hex)

	resp, err := s.client.Do(req) // #nosec G704 -- operator-configured S3 endpoint
	if err != nil {
		return nil, ObjectMeta{}, fmt.Errorf("bundles: s3 get: %w", err)
	}
	if resp.StatusCode == http.StatusNotFound {
		_ = resp.Body.Close()
		return nil, ObjectMeta{}, ErrNotFound
	}
	if resp.StatusCode != http.StatusOK {
		_ = resp.Body.Close()
		return nil, ObjectMeta{}, fmt.Errorf("bundles: s3 get answered HTTP %d", resp.StatusCode)
	}
	meta := s3MetaFromResponse(ns, cleanKey, resp)
	return newVerifyingReadCloser(resp.Body, meta.SHA256), meta, nil
}

// Head queries object metadata from S3 without downloading its body.
func (s *S3Store) Head(ctx context.Context, ns Namespace, key string) (ObjectMeta, error) {
	cleanKey, targetURL, err := s.objectURL(ctx, ns, key)
	if err != nil {
		return ObjectMeta{}, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, targetURL, nil) // #nosec G704 -- operator-configured S3 endpoint
	if err != nil {
		return ObjectMeta{}, fmt.Errorf("bundles: build s3 head request: %w", err)
	}
	s.signRequest(req, emptySHA256Hex)

	resp, err := s.client.Do(req) // #nosec G704 -- operator-configured S3 endpoint
	if err != nil {
		return ObjectMeta{}, fmt.Errorf("bundles: s3 head: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode == http.StatusNotFound {
		return ObjectMeta{}, ErrNotFound
	}
	if resp.StatusCode != http.StatusOK {
		return ObjectMeta{}, fmt.Errorf("bundles: s3 head answered HTTP %d", resp.StatusCode)
	}
	return s3MetaFromResponse(ns, cleanKey, resp), nil
}

// Delete removes an object from S3.
func (s *S3Store) Delete(ctx context.Context, ns Namespace, key string) error {
	_, targetURL, err := s.objectURL(ctx, ns, key)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, targetURL, nil) // #nosec G704 -- operator-configured S3 endpoint
	if err != nil {
		return fmt.Errorf("bundles: build s3 delete request: %w", err)
	}
	s.signRequest(req, emptySHA256Hex)

	resp, err := s.client.Do(req) // #nosec G704 -- operator-configured S3 endpoint
	if err != nil {
		return fmt.Errorf("bundles: s3 delete: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4<<10))
	if resp.StatusCode == http.StatusNotFound {
		return ErrNotFound
	}
	if resp.StatusCode != http.StatusNoContent && resp.StatusCode != http.StatusOK {
		return fmt.Errorf("bundles: s3 delete answered HTTP %d", resp.StatusCode)
	}
	return nil
}

func s3MetaFromResponse(ns Namespace, key string, resp *http.Response) ObjectMeta {
	size := resp.ContentLength
	if size < 0 {
		if cl := strings.TrimSpace(resp.Header.Get("Content-Length")); cl != "" {
			if n, err := strconv.ParseInt(cl, 10, 64); err == nil && n >= 0 {
				size = n
			}
		}
	}
	ct := strings.TrimSpace(resp.Header.Get("Content-Type"))
	if ct == "" {
		ct = DefaultContentType
	}
	sha, _ := NormalizeSHA256(resp.Header.Get("X-Amz-Meta-Sha256"))
	var updated time.Time
	if lm := strings.TrimSpace(resp.Header.Get("Last-Modified")); lm != "" {
		if t, err := http.ParseTime(lm); err == nil {
			updated = t.UTC()
		}
	}
	return ObjectMeta{
		Namespace:   ns,
		Key:         key,
		Size:        size,
		SHA256:      sha,
		ContentType: ct,
		UpdatedAt:   updated,
	}
}

const emptySHA256Hex = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"

func (s *S3Store) signRequest(req *http.Request, payloadHash string) {
	now := s.nowFn().UTC()
	amzDate := now.Format("20060102T150405Z")
	dateStamp := now.Format("20060102")

	req.Header.Del("Authorization")
	req.Header.Set("X-Amz-Date", amzDate)
	req.Header.Set("X-Amz-Content-Sha256", payloadHash)
	if s.sessionToken != "" {
		req.Header.Set("X-Amz-Security-Token", s.sessionToken)
	}

	canonicalURI := s3CanonicalURI(req.URL)
	canonicalHeaders, signedHeaders := s3CanonicalHeaders(req)
	canonicalRequest := strings.Join([]string{
		req.Method,
		canonicalURI,
		"",
		canonicalHeaders,
		signedHeaders,
		payloadHash,
	}, "\n")

	scope := dateStamp + "/" + s.region + "/" + s3ServiceName + "/aws4_request"
	crHash := sha256.Sum256([]byte(canonicalRequest))
	stringToSign := strings.Join([]string{
		"AWS4-HMAC-SHA256",
		amzDate,
		scope,
		hex.EncodeToString(crHash[:]),
	}, "\n")

	kDate := s3HMAC([]byte("AWS4"+s.secretKey), dateStamp)
	kRegion := s3HMAC(kDate, s.region)
	kService := s3HMAC(kRegion, s3ServiceName)
	kSigning := s3HMAC(kService, "aws4_request")
	sig := hex.EncodeToString(s3HMAC(kSigning, stringToSign))

	req.Header.Set("Authorization", fmt.Sprintf(
		"AWS4-HMAC-SHA256 Credential=%s/%s, SignedHeaders=%s, Signature=%s",
		s.accessKey, scope, signedHeaders, sig,
	))
}

func s3CanonicalURI(u *url.URL) string {
	uri := u.EscapedPath()
	if uri == "" {
		return "/"
	}
	cleaned := path.Clean(uri)
	if !strings.HasPrefix(cleaned, "/") {
		cleaned = "/" + cleaned
	}
	return cleaned
}

func s3CanonicalHeaders(req *http.Request) (canonical, signed string) {
	host := strings.TrimSpace(req.Host)
	if host == "" {
		host = strings.TrimSpace(req.URL.Host)
	}
	if h, port, err := net.SplitHostPort(host); err == nil {
		if (req.URL.Scheme == "https" && port == "443") || (req.URL.Scheme == "http" && port == "80") {
			host = h
		}
	}
	hdrs := map[string][]string{"host": {host}}
	for k, vals := range req.Header {
		lk := strings.ToLower(strings.TrimSpace(k))
		if lk == "" || lk == "host" || lk == "authorization" || lk == "content-length" || lk == "user-agent" {
			continue
		}
		for _, v := range vals {
			hdrs[lk] = append(hdrs[lk], strings.TrimSpace(v))
		}
	}
	keys := make([]string, 0, len(hdrs))
	for k := range hdrs {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	var b strings.Builder
	for _, k := range keys {
		b.WriteString(k)
		b.WriteByte(':')
		b.WriteString(strings.Join(hdrs[k], ","))
		b.WriteByte('\n')
	}
	return b.String(), strings.Join(keys, ";")
}

func s3HMAC(key []byte, data string) []byte {
	m := hmac.New(sha256.New, key)
	_, _ = io.WriteString(m, data)
	return m.Sum(nil)
}
