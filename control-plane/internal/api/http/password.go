package apihttp

import (
	"crypto/rand"
	"crypto/subtle"
	"encoding/base64"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"golang.org/x/crypto/scrypt"
)

const (
	defaultScryptN       = 1 << 14 // 16384, matching workbench/src/workbench/auth.py
	defaultScryptR       = 8
	defaultScryptP       = 1
	defaultScryptKeyLen  = 32
	defaultScryptSaltLen = 16

	minScryptN = 1 << 10 // 1024
	maxScryptN = 1 << 20 // 1048576 (prevents OOM DoS from corrupted hashes)
	maxScryptR = 64
	maxScryptP = 16
)

type parsedScryptHash struct {
	n      int
	r      int
	p      int
	salt   []byte
	digest []byte
}

// HashScryptPassword hashes password using scrypt and returns the wire format
// compatible with Python workbench: "scrypt$N$r$p$base64url(salt)$base64url(hash)".
func HashScryptPassword(password string) (string, error) {
	salt := make([]byte, defaultScryptSaltLen)
	if _, err := rand.Read(salt); err != nil {
		return "", fmt.Errorf("generate scrypt salt: %w", err)
	}
	return hashScryptPasswordWithSalt(password, salt)
}

func hashScryptPasswordWithSalt(password string, salt []byte) (string, error) {
	digest, err := scrypt.Key([]byte(password), salt, defaultScryptN, defaultScryptR, defaultScryptP, defaultScryptKeyLen)
	if err != nil {
		return "", fmt.Errorf("derive scrypt key: %w", err)
	}
	saltB64 := base64.RawURLEncoding.EncodeToString(salt)
	digestB64 := base64.RawURLEncoding.EncodeToString(digest)
	return fmt.Sprintf("scrypt$%d$%d$%d$%s$%s", defaultScryptN, defaultScryptR, defaultScryptP, saltB64, digestB64), nil
}

// VerifyScryptPassword verifies password against a stored scrypt hash in either
// workbench format ("scrypt$N$r$p$salt$hash") or Werkzeug format
// ("scrypt:N:r:p$salt$hash") using constant-time digest comparison.
func VerifyScryptPassword(password, stored string) bool {
	parsed, err := parseScryptHash(stored)
	if err != nil {
		return false
	}
	got, err := scrypt.Key([]byte(password), parsed.salt, parsed.n, parsed.r, parsed.p, len(parsed.digest))
	if err != nil {
		return false
	}
	return subtle.ConstantTimeCompare(got, parsed.digest) == 1
}

func parseScryptHash(stored string) (parsedScryptHash, error) {
	trimmed := strings.TrimSpace(stored)
	if trimmed == "" {
		return parsedScryptHash{}, errors.New("empty scrypt hash")
	}

	var nStr, rStr, pStr, saltStr, digestStr string
	if strings.HasPrefix(trimmed, "scrypt:") {
		// Werkzeug format: scrypt:N:r:p$salt$hash (hex or base64 digest)
		parts := strings.Split(trimmed, "$")
		if len(parts) != 3 {
			return parsedScryptHash{}, errors.New("invalid scrypt: hash format")
		}
		params := strings.Split(parts[0], ":")
		if len(params) != 4 || params[0] != "scrypt" {
			return parsedScryptHash{}, errors.New("invalid scrypt: parameter header")
		}
		nStr, rStr, pStr = params[1], params[2], params[3]
		saltStr, digestStr = parts[1], parts[2]
	} else {
		// Workbench format: scrypt$N$r$p$salt$hash
		parts := strings.Split(trimmed, "$")
		if len(parts) != 6 || parts[0] != "scrypt" {
			return parsedScryptHash{}, errors.New("invalid scrypt$ hash format")
		}
		nStr, rStr, pStr = parts[1], parts[2], parts[3]
		saltStr, digestStr = parts[4], parts[5]
	}

	n, err := strconv.Atoi(nStr)
	if err != nil || n < minScryptN || n > maxScryptN || (n&(n-1)) != 0 {
		return parsedScryptHash{}, errors.New("invalid scrypt N parameter")
	}
	r, err := strconv.Atoi(rStr)
	if err != nil || r < 1 || r > maxScryptR {
		return parsedScryptHash{}, errors.New("invalid scrypt r parameter")
	}
	p, err := strconv.Atoi(pStr)
	if err != nil || p < 1 || p > maxScryptP {
		return parsedScryptHash{}, errors.New("invalid scrypt p parameter")
	}

	salt, err := decodeFlexibleBase64(saltStr)
	if err != nil || len(salt) < 8 {
		return parsedScryptHash{}, errors.New("invalid scrypt salt")
	}
	digest, err := decodeFlexibleBase64(digestStr)
	if err != nil || len(digest) < 16 {
		return parsedScryptHash{}, errors.New("invalid scrypt digest")
	}

	return parsedScryptHash{
		n:      n,
		r:      r,
		p:      p,
		salt:   salt,
		digest: digest,
	}, nil
}

func decodeFlexibleBase64(s string) ([]byte, error) {
	if s == "" {
		return nil, errors.New("empty base64 string")
	}
	if b, err := base64.RawURLEncoding.DecodeString(s); err == nil {
		return b, nil
	}
	if b, err := base64.URLEncoding.DecodeString(s); err == nil {
		return b, nil
	}
	if b, err := base64.RawStdEncoding.DecodeString(s); err == nil {
		return b, nil
	}
	return base64.StdEncoding.DecodeString(s)
}
