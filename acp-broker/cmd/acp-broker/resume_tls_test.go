package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestResumeConfigHTTPClient_FailsClosedOnInvalidTLS(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	badCA := filepath.Join(dir, "bad-ca.pem")
	if err := os.WriteFile(badCA, []byte("not-a-valid-pem-certificate"), 0o600); err != nil {
		t.Fatal(err)
	}

	cfgBadCA := &resumeConfig{
		ca:          badCA,
		transcripts: storeSpec{kind: storeHTTP, url: "https://control.example.test/transcripts"},
		snapshots:   storeSpec{kind: storeHTTP, url: "https://control.example.test/snapshots"},
	}
	if _, err := cfgBadCA.httpClient(); err == nil {
		t.Fatal("httpClient() succeeded with invalid CA; want fail-closed error")
	}
	if _, err := cfgBadCA.transcriptStore(nil); err == nil {
		t.Fatal("transcriptStore() succeeded with invalid CA; want fail-closed error")
	}
	if _, err := cfgBadCA.snapshotStore(nil); err == nil {
		t.Fatal("snapshotStore() succeeded with invalid CA; want fail-closed error")
	}

	cfgMissingCert := &resumeConfig{
		cert:        filepath.Join(dir, "missing.crt"),
		key:         filepath.Join(dir, "missing.key"),
		transcripts: storeSpec{kind: storeHTTP, url: "https://control.example.test/transcripts"},
		snapshots:   storeSpec{kind: storeHTTP, url: "https://control.example.test/snapshots"},
	}
	if _, err := cfgMissingCert.httpClient(); err == nil {
		t.Fatal("httpClient() succeeded with missing client cert/key; want fail-closed error")
	}
	if _, err := cfgMissingCert.transcriptStore(nil); err == nil {
		t.Fatal("transcriptStore() succeeded with missing client cert/key; want fail-closed error")
	}
	if _, err := cfgMissingCert.snapshotStore(nil); err == nil {
		t.Fatal("snapshotStore() succeeded with missing client cert/key; want fail-closed error")
	}
}
