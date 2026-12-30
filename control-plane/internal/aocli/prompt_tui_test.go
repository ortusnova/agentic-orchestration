package aocli

import (
	"bufio"
	"bytes"
	"errors"
	"slices"
	"strings"
	"testing"
)

func scriptedKeys(keys ...[]byte) func() ([]byte, error) {
	i := 0
	return func() ([]byte, error) {
		if i >= len(keys) {
			return []byte{'\r'}, nil
		}
		k := keys[i]
		i++
		return k, nil
	}
}

func TestRunCheckboxTUI_ToggleNavigateAndConfirm(t *testing.T) {
	t.Parallel()

	items := []promptChoice{
		{Value: "deepinfra", Desc: "DeepInfra"},
		{Value: "custom-openai", Desc: "Custom"},
		{Value: "antigravity", Desc: "Antigravity"},
	}
	checked := []bool{false, false, false}
	var out bytes.Buffer

	// Down arrow -> Space (check #2) -> 'j' -> Space (check #3) -> '1' (toggle #1 on) -> '2' (toggle #2 off) -> Enter.
	got, err := runCheckboxTUI(
		&out,
		"Select providers to configure (Space to toggle, Enter to confirm):",
		items,
		checked,
		scriptedKeys(
			[]byte("\x1b[B"),
			[]byte(" "),
			[]byte("j"),
			[]byte(" "),
			[]byte("1"),
			[]byte("2"),
			[]byte("\r"),
		),
	)
	if err != nil {
		t.Fatalf("runCheckboxTUI error = %v", err)
	}
	want := []string{"deepinfra", "antigravity"}
	if !slices.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	rendered := out.String()
	if !strings.Contains(rendered, "\x1b[?25l") || !strings.Contains(rendered, "\x1b[?25h") {
		t.Fatalf("expected cursor hide/restore ANSI sequences in output: %q", rendered)
	}
	if !strings.Contains(rendered, "> [x] deepinfra: DeepInfra") {
		t.Fatalf("expected consistent checkbox format in output: %q", rendered)
	}
}

func TestRunCheckboxTUI_CtrlCInterruptsAndRestoresCursor(t *testing.T) {
	t.Parallel()

	items := []promptChoice{{Value: "deepinfra", Desc: "DeepInfra"}}
	var out bytes.Buffer
	_, err := runCheckboxTUI(&out, "Select:", items, []bool{false}, scriptedKeys([]byte{0x03}))
	if !errors.Is(err, errPromptInterrupted) {
		t.Fatalf("err = %v, want errPromptInterrupted", err)
	}
	if !strings.Contains(out.String(), "\x1b[?25h") {
		t.Fatalf("cursor must be restored on interrupt")
	}
}

func TestRunRadioTUI_NavigateWrapAndConfirm(t *testing.T) {
	t.Parallel()

	items := []promptChoice{
		{Value: "org", Desc: "shared across tenant"},
		{Value: "personal", Desc: "per-user personal custody"},
	}
	var out bytes.Buffer

	// Up arrow wraps from index 0 -> index 1 ("personal"), Enter confirms.
	got, err := runRadioTUI(&out, "Select credential scope:", 0, items, scriptedKeys([]byte("\x1b[A"), []byte("\r")))
	if err != nil {
		t.Fatalf("runRadioTUI error = %v", err)
	}
	if got != "personal" {
		t.Fatalf("got %q, want personal", got)
	}
	if !strings.Contains(out.String(), "(*) personal: per-user personal custody") {
		t.Fatalf("expected consistent radio format in output: %q", out.String())
	}
}

func TestPromptCheckboxAndRadio_NonTTYFallback(t *testing.T) {
	t.Parallel()

	items := []promptChoice{
		{Value: "deepinfra", Desc: "DeepInfra", Aliases: []string{"DeepInfra"}},
		{Value: "custom-openai", Desc: "Custom"},
	}

	// Non-TTY checkbox accepts comma-separated numbers/names.
	var errBuf bytes.Buffer
	in := strings.NewReader("2, DeepInfra\n")
	got, err := promptCheckbox(bufio.NewReader(in), in, &errBuf, "Select providers:", items)
	if err != nil {
		t.Fatalf("promptCheckbox error = %v", err)
	}
	if !slices.Equal(got, []string{"deepinfra", "custom-openai"}) {
		t.Fatalf("got %v, want [deepinfra custom-openai]", got)
	}
	if !strings.Contains(errBuf.String(), "  [ ] deepinfra: DeepInfra") {
		t.Fatalf("expected checkbox formatting in non-TTY output: %q", errBuf.String())
	}

	// Non-TTY checkbox "none" clears pre-checked items.
	preChecked := []promptChoice{{Value: "pi", Desc: "Pi", Checked: true}}
	inNone := strings.NewReader("none\n")
	gotNone, err := promptCheckbox(bufio.NewReader(inNone), inNone, &errBuf, "Select:", preChecked)
	if err != nil {
		t.Fatalf("promptCheckbox none error = %v", err)
	}
	if len(gotNone) != 0 {
		t.Fatalf("expected empty selection on 'none', got %v", gotNone)
	}

	// Non-TTY radio empty line keeps default; explicit value selects match.
	radioItems := []promptChoice{
		{Value: "local", Desc: "local"},
		{Value: "api", Desc: "api"},
	}
	inEmpty := strings.NewReader("\n")
	gotRadio, err := promptRadio(bufio.NewReader(inEmpty), inEmpty, &errBuf, "Select billing mode:", 1, radioItems)
	if err != nil {
		t.Fatalf("promptRadio empty error = %v", err)
	}
	if gotRadio != "api" {
		t.Fatalf("got %q, want api", gotRadio)
	}
}
