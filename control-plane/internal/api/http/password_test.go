package apihttp

import (
	"encoding/base64"
	"strings"
	"testing"
)

func TestHashAndVerifyScryptPassword(t *testing.T) {
	hash, err := HashScryptPassword("s3cr3t-passphrase!")
	if err != nil {
		t.Fatalf("HashScryptPassword: %v", err)
	}
	if !strings.HasPrefix(hash, "scrypt$16384$8$1$") {
		t.Fatalf("unexpected hash format: %q", hash)
	}
	if !VerifyScryptPassword("s3cr3t-passphrase!", hash) {
		t.Fatal("VerifyScryptPassword failed for matching password")
	}
	if VerifyScryptPassword("wrong-password", hash) {
		t.Fatal("VerifyScryptPassword accepted wrong password")
	}
	if VerifyScryptPassword("", hash) {
		t.Fatal("VerifyScryptPassword accepted empty password")
	}

	// Same password produces different salts/hashes.
	hash2, err := HashScryptPassword("s3cr3t-passphrase!")
	if err != nil {
		t.Fatalf("HashScryptPassword #2: %v", err)
	}
	if hash == hash2 {
		t.Fatal("expected random salt per HashScryptPassword call")
	}
}

func TestVerifyScryptPasswordWerkzeugAndMalformedFailClosed(t *testing.T) {
	salt := []byte("0123456789abcdef")
	workbenchHash, err := hashScryptPasswordWithSalt("my-pass", salt)
	if err != nil {
		t.Fatalf("hashScryptPasswordWithSalt: %v", err)
	}
	parts := strings.Split(workbenchHash, "$")
	werkzeugHash := "scrypt:" + parts[1] + ":" + parts[2] + ":" + parts[3] + "$" + parts[4] + "$" + parts[5]
	if !VerifyScryptPassword("my-pass", werkzeugHash) {
		t.Fatalf("expected Werkzeug format %q to verify", werkzeugHash)
	}
	if VerifyScryptPassword("bad-pass", werkzeugHash) {
		t.Fatal("Werkzeug format accepted wrong password")
	}

	// Standard base64 (with padding) also verifies cleanly.
	stdSalt := base64.StdEncoding.EncodeToString(salt)
	rawDigest, err := base64.RawURLEncoding.DecodeString(parts[5])
	if err != nil {
		t.Fatalf("decode digest: %v", err)
	}
	stdDigest := base64.StdEncoding.EncodeToString(rawDigest)
	stdHash := "scrypt$16384$8$1$" + stdSalt + "$" + stdDigest
	if !VerifyScryptPassword("my-pass", stdHash) {
		t.Fatal("expected padded standard base64 scrypt hash to verify")
	}

	malformed := []string{
		"",
		"   ",
		"bcrypt$12$abcdef",
		"scrypt$100$8$1$" + parts[4] + "$" + parts[5],     // N < minScryptN
		"scrypt$2097152$8$1$" + parts[4] + "$" + parts[5], // N > maxScryptN (OOM DoS guard)
		"scrypt$12345$8$1$" + parts[4] + "$" + parts[5],   // N not power of 2
		"scrypt$16384$0$1$" + parts[4] + "$" + parts[5],   // r < 1
		"scrypt$16384$65$1$" + parts[4] + "$" + parts[5],  // r > maxScryptR
		"scrypt$16384$8$0$" + parts[4] + "$" + parts[5],   // p < 1
		"scrypt$16384$8$17$" + parts[4] + "$" + parts[5],  // p > maxScryptP
		"scrypt$16384$8$1$c2hvcnQ$" + parts[5],            // salt too short (<8 bytes)
		"scrypt$16384$8$1$" + parts[4] + "$c2hvcnQ",       // digest too short (<16 bytes)
		"scrypt:16384:8$abc$def",                          // malformed werkzeug header
		"scrypt$16384$8$1$***invalid***$" + parts[5],      // invalid base64 salt
		"scrypt$16384$8$1$" + parts[4] + "$***invalid***", // invalid base64 digest
	}
	for _, bad := range malformed {
		if VerifyScryptPassword("my-pass", bad) {
			t.Fatalf("expected malformed hash %q to fail closed", bad)
		}
	}
}
