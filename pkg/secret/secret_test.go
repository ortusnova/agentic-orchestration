package secret_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

func TestSecretNeverLeaksAcrossFormatLogAndMarshal(t *testing.T) {
	const raw = "ghp_SuperSecretTokenValue987654321"
	s := secret.New(raw)

	if s.IsEmpty() {
		t.Fatal("IsEmpty() = true for non-empty secret")
	}
	if got := s.Expose(); got != raw {
		t.Fatalf("Expose() = %q, want %q", got, raw)
	}
	if !(secret.Secret{}).IsEmpty() {
		t.Fatal("zero-value Secret must be empty")
	}

	var slogBuf bytes.Buffer
	slog.New(slog.NewJSONHandler(&slogBuf, nil)).Info("auth", slog.Any("token", s))

	type payload struct {
		Token secret.Secret `json:"token"`
		Name  string        `json:"name"`
	}
	p := payload{Token: s, Name: "worker-1"}
	jsonBytes, err := json.Marshal(p)
	if err != nil {
		t.Fatalf("json.Marshal(payload): %v", err)
	}
	directJSON, err := json.Marshal(s)
	if err != nil {
		t.Fatalf("json.Marshal(secret): %v", err)
	}
	textBytes, err := s.MarshalText()
	if err != nil {
		t.Fatalf("MarshalText: %v", err)
	}

	outputs := map[string]string{
		"fmt.Sprint":     fmt.Sprint(s),
		"fmt.Sprintf %s": fmt.Sprintf("val=%s", s),
		"fmt.Sprintf %v": fmt.Sprintf("%v", s),
		"fmt.Sprintf %q": fmt.Sprintf("%q", s),
		"fmt.Sprintf #v": fmt.Sprintf("%#v", s),
		"struct %+v":     fmt.Sprintf("%+v", p),
		"slog JSON":      slogBuf.String(),
		"json struct":    string(jsonBytes),
		"json direct":    string(directJSON),
		"MarshalText":    string(textBytes),
	}
	for label, out := range outputs {
		if strings.Contains(out, raw) || strings.Contains(out, "SuperSecret") {
			t.Errorf("%s leaked raw secret bytes: %s", label, out)
		}
		if !strings.Contains(out, secret.Redacted) {
			t.Errorf("%s did not contain %q: %s", label, secret.Redacted, out)
		}
	}
}

func TestSecretUnmarshalJSONAndText(t *testing.T) {
	type cfg struct {
		Token secret.Secret `json:"token"`
	}
	var got cfg
	if err := json.Unmarshal([]byte(`{"token":"tok-abc-123"}`), &got); err != nil {
		t.Fatalf("json.Unmarshal: %v", err)
	}
	if got.Token.Expose() != "tok-abc-123" {
		t.Fatalf("Expose() = %q, want %q", got.Token.Expose(), "tok-abc-123")
	}

	// JSON null clears an existing secret.
	if err := json.Unmarshal([]byte(`{"token":null}`), &got); err != nil {
		t.Fatalf("json.Unmarshal null: %v", err)
	}
	if !got.Token.IsEmpty() {
		t.Fatalf("expected empty secret after null unmarshal, got non-empty")
	}

	// JSON empty string clears an existing secret.
	got.Token = secret.New("non-empty")
	if err := json.Unmarshal([]byte(`{"token":""}`), &got); err != nil {
		t.Fatalf("json.Unmarshal empty string: %v", err)
	}
	if !got.Token.IsEmpty() {
		t.Fatalf("expected empty secret after empty-string unmarshal, got non-empty")
	}

	// JSON "[REDACTED]" sentinel fails closed and preserves existing value.
	got.Token = secret.New("live-cred")
	if err := json.Unmarshal([]byte(`{"token":"[REDACTED]"}`), &got); !errors.Is(err, secret.ErrRedactedSentinel) {
		t.Fatalf("json.Unmarshal redacted sentinel err = %v, want ErrRedactedSentinel", err)
	}
	if got.Token.Expose() != "live-cred" {
		t.Fatalf("failed UnmarshalJSON clobbered existing secret")
	}

	// Round-tripping MarshalJSON -> UnmarshalJSON fails closed for non-empty secrets.
	marshaled, err := json.Marshal(got)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	var roundTrip cfg
	if err := json.Unmarshal(marshaled, &roundTrip); !errors.Is(err, secret.ErrRedactedSentinel) {
		t.Fatalf("round-trip UnmarshalJSON err = %v, want ErrRedactedSentinel", err)
	}

	// Empty secrets marshal as "" (and omit under omitzero) and round-trip cleanly.
	var emptyCfg cfg
	emptyJSON, err := json.Marshal(emptyCfg)
	if err != nil {
		t.Fatalf("json.Marshal empty: %v", err)
	}
	if string(emptyJSON) != `{"token":""}` {
		t.Fatalf("empty JSON = %s, want {\"token\":\"\"}", emptyJSON)
	}
	var emptyRoundTrip cfg
	if err := json.Unmarshal(emptyJSON, &emptyRoundTrip); err != nil {
		t.Fatalf("empty round-trip UnmarshalJSON: %v", err)
	}
	if !emptyRoundTrip.Token.IsEmpty() || !emptyRoundTrip.Token.IsZero() {
		t.Fatal("expected empty/zero Secret after empty round-trip")
	}
	if emptyText, err := (secret.Secret{}).MarshalText(); err != nil || len(emptyText) != 0 {
		t.Fatalf("empty MarshalText = (%q, %v), want (\"\", nil)", emptyText, err)
	}

	// Invalid JSON type fails closed.
	if err := json.Unmarshal([]byte(`{"token":123}`), &got); err == nil {
		t.Fatal("expected error unmarshaling number into Secret")
	}

	var txt secret.Secret
	if err := txt.UnmarshalText([]byte("text-secret-val")); err != nil {
		t.Fatalf("UnmarshalText: %v", err)
	}
	if txt.Expose() != "text-secret-val" {
		t.Fatalf("Expose() after UnmarshalText = %q", txt.Expose())
	}
	if err := txt.UnmarshalText([]byte(secret.Redacted)); !errors.Is(err, secret.ErrRedactedSentinel) {
		t.Fatalf("UnmarshalText redacted sentinel err = %v, want ErrRedactedSentinel", err)
	}
	if txt.Expose() != "text-secret-val" {
		t.Fatalf("failed UnmarshalText clobbered existing secret")
	}
	if err := txt.UnmarshalText([]byte("")); err != nil {
		t.Fatalf("UnmarshalText empty: %v", err)
	}
	if !txt.IsEmpty() {
		t.Fatal("expected empty secret after empty UnmarshalText")
	}
}

func TestSecretEqualConstantTime(t *testing.T) {
	a := secret.New("alpha-secret-token")
	b := secret.New("alpha-secret-token")
	c := secret.New("alpha-secret-tokeX")
	d := secret.New("short")
	var empty secret.Secret

	if !a.Equal(b) {
		t.Fatal("identical secrets should be equal")
	}
	if a.Equal(c) {
		t.Fatal("different secrets of same length must not be equal")
	}
	if a.Equal(d) {
		t.Fatal("different secrets of different length must not be equal")
	}
	if a.Equal(empty) {
		t.Fatal("non-empty secret must not equal empty secret")
	}
	if !empty.Equal(secret.New("")) {
		t.Fatal("empty secrets must be equal")
	}
}
