package aocli

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
)

var errPromptInterrupted = errors.New("prompt interrupted")

type promptChoice struct {
	Value   string
	Desc    string
	Aliases []string
	Checked bool
}

func isPromptTTY(stdin io.Reader, stderr io.Writer, br *bufio.Reader) (*os.File, bool) {
	if br != nil && br.Buffered() > 0 {
		return nil, false
	}
	inFile, okIn := stdin.(*os.File)
	errFile, okErr := stderr.(*os.File)
	if !okIn || !okErr {
		return nil, false
	}
	if !isTerminalFD(inFile.Fd()) || !isTerminalFD(errFile.Fd()) {
		return nil, false
	}
	return inFile, true
}

func readRawPromptKey(r io.Reader) ([]byte, error) {
	var buf [8]byte
	n, err := r.Read(buf[:])
	if err != nil {
		return nil, err
	}
	return buf[:n], nil
}

// promptRadio renders an interactive single-select radio prompt matching the
// repo's shared UX (`(*) val: desc` / `( ) val: desc`, Up/Down/j/k/1-9, Enter).
// When stdin/stderr are not a TTY, it renders the list once and reads a line.
func promptRadio(br *bufio.Reader, stdin io.Reader, stderr io.Writer, title string, defaultIdx int, items []promptChoice) (string, error) {
	if len(items) == 0 {
		return "", nil
	}
	safeIdx := 0
	if defaultIdx >= 0 && defaultIdx < len(items) {
		safeIdx = defaultIdx
	}
	defaultVal := items[safeIdx].Value

	if inFile, ok := isPromptTTY(stdin, stderr, br); ok {
		restore, err := makeRawTerm(inFile.Fd())
		if err == nil {
			defer restore()
			return runRadioTUI(stderr, title, safeIdx, items, func() ([]byte, error) {
				return readRawPromptKey(inFile)
			})
		}
	}

	renderRadioList(stderr, title, safeIdx, items, false, true)
	line, err := br.ReadString('\n')
	if err != nil && !errors.Is(err, io.EOF) {
		return "", err
	}
	sel := strings.TrimSpace(line)
	if sel == "" {
		return defaultVal, nil
	}
	if idx, ok := matchPromptChoice(items, sel); ok {
		return items[idx].Value, nil
	}
	return defaultVal, nil
}

func runRadioTUI(stderr io.Writer, title string, defaultIdx int, items []promptChoice, readKey func() ([]byte, error)) (string, error) {
	if len(items) == 0 {
		return "", nil
	}
	idx := 0
	if defaultIdx >= 0 && defaultIdx < len(items) {
		idx = defaultIdx
	}
	_, _ = fmt.Fprintf(stderr, "%s\r\n", title)
	_, _ = io.WriteString(stderr, "\x1b[?25l")
	defer func() {
		_, _ = io.WriteString(stderr, "\x1b[?25h")
	}()
	renderRadioList(stderr, "", idx, items, true, true)

	for {
		seq, err := readKey()
		if err != nil {
			if errors.Is(err, io.EOF) {
				return items[idx].Value, nil
			}
			return "", err
		}
		if len(seq) == 0 {
			return items[idx].Value, nil
		}
		switch {
		case seq[0] == '\r' || seq[0] == '\n':
			return items[idx].Value, nil
		case seq[0] == 0x03:
			return "", errPromptInterrupted
		case seq[0] == 'k' || seq[0] == 'K' || isUpArrow(seq):
			idx = (idx - 1 + len(items)) % len(items)
			renderRadioList(stderr, "", idx, items, true, false)
		case seq[0] == 'j' || seq[0] == 'J' || isDownArrow(seq):
			idx = (idx + 1) % len(items)
			renderRadioList(stderr, "", idx, items, true, false)
		case seq[0] >= '1' && seq[0] <= '9':
			n := int(seq[0] - '1')
			if n < len(items) {
				idx = n
				renderRadioList(stderr, "", idx, items, true, false)
			}
		}
	}
}

func renderRadioList(stderr io.Writer, title string, idx int, items []promptChoice, isTTY bool, first bool) {
	eol := "\n"
	if isTTY {
		eol = "\r\n"
	}
	if title != "" {
		_, _ = fmt.Fprintf(stderr, "%s%s", title, eol)
	}
	if !first && isTTY {
		_, _ = fmt.Fprintf(stderr, "\x1b[%dA", len(items))
	}
	for i, item := range items {
		mark := " "
		if i == idx {
			mark = "*"
		}
		line := formatChoiceLine(fmt.Sprintf("(%s) ", mark), item)
		if isTTY && i == idx {
			_, _ = fmt.Fprintf(stderr, "\r\x1b[K\x1b[1m%s\x1b[0m\r\n", line)
		} else if isTTY {
			_, _ = fmt.Fprintf(stderr, "\r\x1b[K%s\r\n", line)
		} else {
			_, _ = fmt.Fprintf(stderr, "%s\n", line)
		}
	}
}

// promptCheckbox renders an interactive multi-select checkbox prompt matching
// the repo's shared UX (`> [x] val: desc` / `  [ ] val: desc`, Space to toggle,
// Up/Down/j/k/1-9, Enter to confirm). When stdin/stderr are not a TTY, it
// renders the list once and parses a comma/space-separated line ("none" clears).
func promptCheckbox(br *bufio.Reader, stdin io.Reader, stderr io.Writer, title string, items []promptChoice) ([]string, error) {
	if len(items) == 0 {
		return nil, nil
	}
	checked := make([]bool, len(items))
	for i, item := range items {
		checked[i] = item.Checked
	}

	if inFile, ok := isPromptTTY(stdin, stderr, br); ok {
		restore, err := makeRawTerm(inFile.Fd())
		if err == nil {
			defer restore()
			return runCheckboxTUI(stderr, title, items, checked, func() ([]byte, error) {
				return readRawPromptKey(inFile)
			})
		}
	}

	renderCheckboxList(stderr, title, 0, items, checked, false, true)
	line, err := br.ReadString('\n')
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	sel := strings.TrimSpace(line)
	if strings.EqualFold(sel, "none") {
		return nil, nil
	}
	if sel != "" {
		clear(checked)
		for tok := range strings.FieldsSeq(strings.ReplaceAll(sel, ",", " ")) {
			if idx, ok := matchPromptChoice(items, tok); ok {
				checked[idx] = true
			}
		}
	}
	return collectCheckedValues(items, checked), nil
}

func runCheckboxTUI(stderr io.Writer, title string, items []promptChoice, checked []bool, readKey func() ([]byte, error)) ([]string, error) {
	idx := 0
	_, _ = fmt.Fprintf(stderr, "%s\r\n", title)
	_, _ = io.WriteString(stderr, "\x1b[?25l")
	defer func() {
		_, _ = io.WriteString(stderr, "\x1b[?25h")
	}()
	renderCheckboxList(stderr, "", idx, items, checked, true, true)

	for {
		seq, err := readKey()
		if err != nil {
			if errors.Is(err, io.EOF) {
				return collectCheckedValues(items, checked), nil
			}
			return nil, err
		}
		if len(seq) == 0 {
			return collectCheckedValues(items, checked), nil
		}
		switch {
		case seq[0] == '\r' || seq[0] == '\n':
			return collectCheckedValues(items, checked), nil
		case seq[0] == 0x03:
			return nil, errPromptInterrupted
		case seq[0] == ' ':
			checked[idx] = !checked[idx]
			renderCheckboxList(stderr, "", idx, items, checked, true, false)
		case seq[0] == 'k' || seq[0] == 'K' || isUpArrow(seq):
			idx = (idx - 1 + len(items)) % len(items)
			renderCheckboxList(stderr, "", idx, items, checked, true, false)
		case seq[0] == 'j' || seq[0] == 'J' || isDownArrow(seq):
			idx = (idx + 1) % len(items)
			renderCheckboxList(stderr, "", idx, items, checked, true, false)
		case seq[0] >= '1' && seq[0] <= '9':
			n := int(seq[0] - '1')
			if n < len(items) {
				idx = n
				checked[n] = !checked[n]
				renderCheckboxList(stderr, "", idx, items, checked, true, false)
			}
		}
	}
}

func renderCheckboxList(stderr io.Writer, title string, idx int, items []promptChoice, checked []bool, isTTY bool, first bool) {
	eol := "\n"
	if isTTY {
		eol = "\r\n"
	}
	if title != "" {
		_, _ = fmt.Fprintf(stderr, "%s%s", title, eol)
	}
	if !first && isTTY {
		_, _ = fmt.Fprintf(stderr, "\x1b[%dA", len(items))
	}
	for i, item := range items {
		mark := " "
		if checked[i] {
			mark = "x"
		}
		pointer := " "
		if isTTY && i == idx {
			pointer = ">"
		}
		line := formatChoiceLine(fmt.Sprintf("%s [%s] ", pointer, mark), item)
		if isTTY && i == idx {
			_, _ = fmt.Fprintf(stderr, "\r\x1b[K\x1b[1m%s\x1b[0m\r\n", line)
		} else if isTTY {
			_, _ = fmt.Fprintf(stderr, "\r\x1b[K%s\r\n", line)
		} else {
			_, _ = fmt.Fprintf(stderr, "%s\n", line)
		}
	}
}

func formatChoiceLine(prefix string, item promptChoice) string {
	if item.Desc == "" {
		return prefix + item.Value
	}
	return prefix + item.Value + ": " + item.Desc
}

func matchPromptChoice(items []promptChoice, token string) (int, bool) {
	tok := strings.TrimSpace(token)
	if tok == "" {
		return -1, false
	}
	if n, err := strconv.Atoi(tok); err == nil && n >= 1 && n <= len(items) {
		return n - 1, true
	}
	for i, item := range items {
		if strings.EqualFold(item.Value, tok) {
			return i, true
		}
		for _, alias := range item.Aliases {
			if strings.EqualFold(alias, tok) {
				return i, true
			}
		}
	}
	return -1, false
}

func collectCheckedValues(items []promptChoice, checked []bool) []string {
	var out []string
	for i, item := range items {
		if checked[i] {
			out = append(out, item.Value)
		}
	}
	return out
}

func isUpArrow(seq []byte) bool {
	return len(seq) >= 3 && seq[0] == 0x1b && (seq[1] == '[' || seq[1] == 'O') && seq[2] == 'A'
}

func isDownArrow(seq []byte) bool {
	return len(seq) >= 3 && seq[0] == 0x1b && (seq[1] == '[' || seq[1] == 'O') && seq[2] == 'B'
}
