// Package steward implements the Rung-4 autonomous planning and specification
// hygiene Hatchet workflows (planner-steward and spec-steward).
package steward

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"unicode/utf8"
)

type yamlKind int

const (
	yamlNull yamlKind = iota
	yamlScalar
	yamlMapping
	yamlSequence
)

type yamlNode struct {
	kind   yamlKind
	line   int
	scalar string
	quoted bool
	// Mapping entries preserve insertion order for deterministic processing.
	keys   []string
	fields map[string]*yamlNode
	items  []*yamlNode
}

type yamlLine struct {
	num    int
	indent int
	text   string // trimmed of leading indentation and unquoted trailing comments
	raw    string // original line after leading indentation (for block scalars)
}

// parseYAML parses a YAML document (or JSON subset) using only the Go standard
// library, preserving line numbers and rejecting duplicate keys and tab
// indentation.
func parseYAML(data []byte) (*yamlNode, error) {
	if !utf8.Valid(data) {
		return nil, fmt.Errorf("yaml: input is not valid UTF-8")
	}
	trimmed := strings.TrimSpace(string(data))
	if trimmed == "" {
		return nil, fmt.Errorf("yaml: empty document")
	}
	// JSON is a strict subset of YAML; if the document begins with '{' or '[',
	// decode via a strict token stream so duplicate keys and exact types are
	// still handled cleanly.
	if trimmed[0] == '{' || trimmed[0] == '[' {
		return parseJSONAsYAML(trimmed)
	}

	rawLines := strings.Split(strings.ReplaceAll(string(data), "\r\n", "\n"), "\n")
	lines := make([]yamlLine, 0, len(rawLines))
	inBlockScalar := false
	blockParentIndent := 0
	for i, raw := range rawLines {
		lineNum := i + 1
		// Check leading whitespace for tabs (forbidden by YAML spec).
		indent := 0
		for indent < len(raw) {
			if raw[indent] == ' ' {
				indent++
				continue
			}
			if raw[indent] == '\t' {
				return nil, fmt.Errorf("yaml: line %d: tab characters are not allowed for indentation", lineNum)
			}
			break
		}
		rest := raw[indent:]
		if inBlockScalar {
			if rest == "" {
				continue
			}
			if indent > blockParentIndent {
				// Block scalar body lines are read verbatim from rawLines by
				// parseBlockScalar; do not strip comments or parse quotes here.
				continue
			}
			inBlockScalar = false
		}
		if rest == "" || rest[0] == '#' {
			continue
		}
		// Document start/end markers at column 0.
		if indent == 0 && (rest == "---" || strings.HasPrefix(rest, "--- ") || strings.HasPrefix(rest, "---#")) {
			continue
		}
		if indent == 0 && (rest == "..." || strings.HasPrefix(rest, "... ") || strings.HasPrefix(rest, "...#")) {
			break
		}
		cleaned, err := stripInlineComment(rest, lineNum)
		if err != nil {
			return nil, err
		}
		cleaned = strings.TrimRight(cleaned, " \t")
		if cleaned == "" {
			continue
		}
		lines = append(lines, yamlLine{
			num:    lineNum,
			indent: indent,
			text:   cleaned,
			raw:    rest,
		})
		if parentIndent, ok := detectBlockScalarHeader(cleaned, indent, lineNum); ok {
			inBlockScalar = true
			blockParentIndent = parentIndent
		}
	}
	if len(lines) == 0 {
		return nil, fmt.Errorf("yaml: empty document")
	}

	p := &yamlParser{
		lines:    lines,
		rawLines: rawLines,
	}
	node, err := p.parseBlock(lines[0].indent)
	if err != nil {
		return nil, err
	}
	if p.pos < len(p.lines) {
		return nil, fmt.Errorf("yaml: line %d: unexpected trailing content %q", p.lines[p.pos].num, p.lines[p.pos].text)
	}
	return node, nil
}

type yamlParser struct {
	lines    []yamlLine
	rawLines []string
	pos      int
}

func (p *yamlParser) parseBlock(expectedIndent int) (*yamlNode, error) {
	if p.pos >= len(p.lines) {
		return &yamlNode{kind: yamlNull}, nil
	}
	cur := p.lines[p.pos]
	if cur.indent != expectedIndent {
		return nil, fmt.Errorf("yaml: line %d: unexpected indentation %d (expected %d)", cur.num, cur.indent, expectedIndent)
	}
	if isSequenceLine(cur.text) {
		return p.parseSequence(expectedIndent)
	}
	return p.parseMapping(expectedIndent)
}

func isSequenceLine(text string) bool {
	return text == "-" || strings.HasPrefix(text, "- ")
}

func (p *yamlParser) parseSequence(indent int) (*yamlNode, error) {
	seq := &yamlNode{
		kind: yamlSequence,
		line: p.lines[p.pos].num,
	}
	for p.pos < len(p.lines) {
		cur := p.lines[p.pos]
		if cur.indent < indent {
			break
		}
		if cur.indent > indent {
			return nil, fmt.Errorf("yaml: line %d: unexpected indentation %d inside sequence at indent %d", cur.num, cur.indent, indent)
		}
		if !isSequenceLine(cur.text) {
			break
		}
		p.pos++
		afterDash := strings.TrimSpace(strings.TrimPrefix(cur.text, "-"))
		if afterDash == "" {
			if p.pos < len(p.lines) && p.lines[p.pos].indent > indent {
				child, err := p.parseBlock(p.lines[p.pos].indent)
				if err != nil {
					return nil, err
				}
				seq.items = append(seq.items, child)
			} else {
				seq.items = append(seq.items, &yamlNode{kind: yamlNull, line: cur.num})
			}
			continue
		}

		// Inline mapping item on the same line as '-': e.g. "- id: goal-1"
		if key, val, ok, err := splitMappingEntry(afterDash, cur.num); err != nil {
			return nil, err
		} else if ok {
			itemIndent := cur.indent + 2
			// Account for extra spaces after '-' (e.g. "-   id: foo").
			for idx := 1; idx < len(cur.text) && cur.text[idx] == ' '; idx++ {
				itemIndent = cur.indent + idx + 1
			}
			m := &yamlNode{
				kind:   yamlMapping,
				line:   cur.num,
				fields: make(map[string]*yamlNode),
			}
			parentIndent := cur.indent
			if isBlockScalarHeader(val) {
				parentIndent = itemIndent
			}
			vnode, err := p.parseValue(val, cur.num, itemIndent, parentIndent)
			if err != nil {
				return nil, err
			}
			if err := m.addField(key, vnode, cur.num); err != nil {
				return nil, err
			}
			// Continue reading remaining keys of this inline mapping item.
			if p.pos < len(p.lines) && p.lines[p.pos].indent > indent {
				nextIndent := p.lines[p.pos].indent
				if err := p.parseMappingInto(m, nextIndent); err != nil {
					return nil, err
				}
			}
			seq.items = append(seq.items, m)
			continue
		}

		// Scalar or flow value on the same line as '-'.
		vnode, err := p.parseValue(afterDash, cur.num, cur.indent+2, cur.indent)
		if err != nil {
			return nil, err
		}
		seq.items = append(seq.items, vnode)
	}
	return seq, nil
}

func (p *yamlParser) parseMapping(indent int) (*yamlNode, error) {
	m := &yamlNode{
		kind:   yamlMapping,
		line:   p.lines[p.pos].num,
		fields: make(map[string]*yamlNode),
	}
	if err := p.parseMappingInto(m, indent); err != nil {
		return nil, err
	}
	return m, nil
}

func (p *yamlParser) parseMappingInto(m *yamlNode, indent int) error {
	for p.pos < len(p.lines) {
		cur := p.lines[p.pos]
		if cur.indent < indent {
			break
		}
		if cur.indent > indent {
			return fmt.Errorf("yaml: line %d: unexpected indentation %d in mapping at indent %d", cur.num, cur.indent, indent)
		}
		if isSequenceLine(cur.text) {
			break
		}
		key, val, ok, err := splitMappingEntry(cur.text, cur.num)
		if err != nil {
			return err
		}
		if !ok {
			return fmt.Errorf("yaml: line %d: expected mapping entry 'key: value', got %q", cur.num, cur.text)
		}
		p.pos++
		vnode, err := p.parseValue(val, cur.num, indent, indent)
		if err != nil {
			return err
		}
		if err := m.addField(key, vnode, cur.num); err != nil {
			return err
		}
	}
	return nil
}

func (p *yamlParser) parseValue(val string, lineNum, keyIndent, parentIndent int) (*yamlNode, error) {
	val = strings.TrimSpace(val)
	if val == "" {
		if p.pos < len(p.lines) {
			next := p.lines[p.pos]
			if next.indent > keyIndent || (next.indent == keyIndent && isSequenceLine(next.text) && next.indent >= parentIndent) {
				return p.parseBlock(next.indent)
			}
		}
		return &yamlNode{kind: yamlNull, line: lineNum}, nil
	}

	// Block scalar: |, |-, |+, >, >-, >+
	if isBlockScalarHeader(val) {
		return p.parseBlockScalar(val, lineNum, parentIndent)
	}

	// Flow sequence [...]
	if strings.HasPrefix(val, "[") {
		return parseFlowSequence(val, lineNum)
	}
	// Flow mapping {...}
	if strings.HasPrefix(val, "{") {
		return parseFlowMapping(val, lineNum)
	}
	return parseScalarToken(val, lineNum)
}

func (p *yamlParser) parseBlockScalar(style string, headerLine, parentIndent int) (*yamlNode, error) {
	folded := style[0] == '>'
	chomp := "clip"
	if len(style) == 2 {
		switch style[1] {
		case '-':
			chomp = "strip"
		case '+':
			chomp = "keep"
		}
	}

	// Determine raw lines belonging to this block scalar starting after headerLine.
	startIdx := headerLine // rawLines is 0-indexed, headerLine is 1-indexed
	blockIndent := -1
	var collected []string
	lastLineNum := headerLine

	for idx := startIdx; idx < len(p.rawLines); idx++ {
		raw := p.rawLines[idx]
		lineNum := idx + 1
		if strings.TrimSpace(raw) == "" {
			collected = append(collected, "")
			lastLineNum = lineNum
			continue
		}
		indent := 0
		for indent < len(raw) && raw[indent] == ' ' {
			indent++
		}
		if indent < len(raw) && raw[indent] == '\t' {
			return nil, fmt.Errorf("yaml: line %d: tab characters are not allowed for indentation", lineNum)
		}
		if indent <= parentIndent {
			break
		}
		if blockIndent == -1 {
			blockIndent = indent
		}
		if indent < blockIndent {
			break
		}
		collected = append(collected, raw[blockIndent:])
		lastLineNum = lineNum
	}

	// Advance p.pos past all parsed lines that were consumed by the block scalar.
	for p.pos < len(p.lines) && p.lines[p.pos].num <= lastLineNum {
		p.pos++
	}

	// Trim trailing empty lines according to chomping indicator.
	trailingEmpty := 0
	for len(collected) > 0 && collected[len(collected)-1] == "" {
		collected = collected[:len(collected)-1]
		trailingEmpty++
	}

	var body string
	if folded {
		var b strings.Builder
		for i, line := range collected {
			if i > 0 {
				if line == "" || collected[i-1] == "" {
					b.WriteByte('\n')
				} else {
					b.WriteByte(' ')
				}
			}
			b.WriteString(line)
		}
		body = b.String()
	} else {
		body = strings.Join(collected, "\n")
	}

	switch chomp {
	case "strip":
		// no trailing newline
	case "keep":
		if body != "" || trailingEmpty > 0 {
			body += "\n" + strings.Repeat("\n", trailingEmpty)
		}
	default: // clip
		if body != "" {
			body += "\n"
		}
	}

	return &yamlNode{
		kind:   yamlScalar,
		line:   headerLine,
		scalar: body,
		quoted: true,
	}, nil
}

func (n *yamlNode) addField(key string, val *yamlNode, lineNum int) error {
	if _, exists := n.fields[key]; exists {
		return fmt.Errorf("yaml: line %d: duplicate key %q", lineNum, key)
	}
	n.keys = append(n.keys, key)
	n.fields[key] = val
	return nil
}

func isBlockScalarHeader(val string) bool {
	switch strings.TrimSpace(val) {
	case "|", "|-", "|+", ">", ">-", ">+":
		return true
	default:
		return false
	}
}

func detectBlockScalarHeader(cleaned string, indent, lineNum int) (int, bool) {
	if isSequenceLine(cleaned) {
		afterDash := strings.TrimSpace(strings.TrimPrefix(cleaned, "-"))
		if isBlockScalarHeader(afterDash) {
			return indent, true
		}
		if _, val, ok, err := splitMappingEntry(afterDash, lineNum); err == nil && ok && isBlockScalarHeader(val) {
			itemIndent := indent + 2
			for idx := 1; idx < len(cleaned) && cleaned[idx] == ' '; idx++ {
				itemIndent = indent + idx + 1
			}
			return itemIndent, true
		}
		return 0, false
	}
	if _, val, ok, err := splitMappingEntry(cleaned, lineNum); err == nil && ok && isBlockScalarHeader(val) {
		return indent, true
	}
	return 0, false
}

// isQuoteStart reports whether a quote character at s[i] begins a YAML quoted
// scalar rather than appearing mid-word inside a plain scalar (such as
// "worker's" or "don't").
func isQuoteStart(s string, i int) bool {
	if i == 0 {
		return true
	}
	switch s[i-1] {
	case ' ', '\t', '[', '{', ',', ':':
		return true
	default:
		return false
	}
}

func splitMappingEntry(text string, lineNum int) (string, string, bool, error) {
	inSingle := false
	inDouble := false
	escaped := false
	for i := 0; i < len(text); i++ {
		c := text[i]
		if escaped {
			escaped = false
			continue
		}
		if inDouble {
			switch c {
			case '\\':
				escaped = true
			case '"':
				inDouble = false
			}
			continue
		}
		if inSingle {
			if c == '\'' {
				if i+1 < len(text) && text[i+1] == '\'' {
					i++
					continue
				}
				inSingle = false
			}
			continue
		}
		switch c {
		case '"':
			if isQuoteStart(text, i) {
				inDouble = true
			}
		case '\'':
			if isQuoteStart(text, i) {
				inSingle = true
			}
		case ':':
			if i+1 == len(text) || text[i+1] == ' ' || text[i+1] == '\t' {
				rawKey := strings.TrimSpace(text[:i])
				if rawKey == "" {
					return "", "", false, fmt.Errorf("yaml: line %d: empty mapping key", lineNum)
				}
				keyNode, err := parseScalarToken(rawKey, lineNum)
				if err != nil {
					return "", "", false, err
				}
				return keyNode.scalar, strings.TrimSpace(text[i+1:]), true, nil
			}
		}
	}
	if inSingle || inDouble {
		return "", "", false, fmt.Errorf("yaml: line %d: unterminated quoted string", lineNum)
	}
	return "", "", false, nil
}

func stripInlineComment(s string, lineNum int) (string, error) {
	inSingle := false
	inDouble := false
	escaped := false
	for i := 0; i < len(s); i++ {
		c := s[i]
		if escaped {
			escaped = false
			continue
		}
		if inDouble {
			switch c {
			case '\\':
				escaped = true
			case '"':
				inDouble = false
			}
			continue
		}
		if inSingle {
			if c == '\'' {
				if i+1 < len(s) && s[i+1] == '\'' {
					i++
					continue
				}
				inSingle = false
			}
			continue
		}
		switch c {
		case '"':
			if isQuoteStart(s, i) {
				inDouble = true
			}
		case '\'':
			if isQuoteStart(s, i) {
				inSingle = true
			}
		case '#':
			if i == 0 || s[i-1] == ' ' || s[i-1] == '\t' {
				return s[:i], nil
			}
		}
	}
	if inSingle || inDouble {
		return "", fmt.Errorf("yaml: line %d: unterminated quoted string", lineNum)
	}
	return s, nil
}

func parseScalarToken(tok string, lineNum int) (*yamlNode, error) {
	tok = strings.TrimSpace(tok)
	if tok == "" || tok == "null" || tok == "~" {
		return &yamlNode{kind: yamlNull, line: lineNum}, nil
	}
	if tok[0] == '"' {
		if len(tok) < 2 || tok[len(tok)-1] != '"' {
			return nil, fmt.Errorf("yaml: line %d: unterminated double-quoted string", lineNum)
		}
		var out string
		if err := json.Unmarshal([]byte(tok), &out); err != nil {
			return nil, fmt.Errorf("yaml: line %d: invalid double-quoted string: %w", lineNum, err)
		}
		return &yamlNode{kind: yamlScalar, line: lineNum, scalar: out, quoted: true}, nil
	}
	if tok[0] == '\'' {
		if len(tok) < 2 || tok[len(tok)-1] != '\'' {
			return nil, fmt.Errorf("yaml: line %d: unterminated single-quoted string", lineNum)
		}
		inner := tok[1 : len(tok)-1]
		out := strings.ReplaceAll(inner, "''", "'")
		return &yamlNode{kind: yamlScalar, line: lineNum, scalar: out, quoted: true}, nil
	}
	return &yamlNode{kind: yamlScalar, line: lineNum, scalar: tok, quoted: false}, nil
}

func parseFlowSequence(tok string, lineNum int) (*yamlNode, error) {
	if !strings.HasSuffix(tok, "]") {
		return nil, fmt.Errorf("yaml: line %d: unterminated flow sequence", lineNum)
	}
	inner := strings.TrimSpace(tok[1 : len(tok)-1])
	seq := &yamlNode{kind: yamlSequence, line: lineNum}
	if inner == "" {
		return seq, nil
	}
	parts, err := splitFlowItems(inner, lineNum)
	if err != nil {
		return nil, err
	}
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" {
			return nil, fmt.Errorf("yaml: line %d: empty element in flow sequence", lineNum)
		}
		var child *yamlNode
		switch {
		case strings.HasPrefix(part, "["):
			child, err = parseFlowSequence(part, lineNum)
		case strings.HasPrefix(part, "{"):
			child, err = parseFlowMapping(part, lineNum)
		default:
			child, err = parseScalarToken(part, lineNum)
		}
		if err != nil {
			return nil, err
		}
		seq.items = append(seq.items, child)
	}
	return seq, nil
}

func parseFlowMapping(tok string, lineNum int) (*yamlNode, error) {
	if !strings.HasSuffix(tok, "}") {
		return nil, fmt.Errorf("yaml: line %d: unterminated flow mapping", lineNum)
	}
	inner := strings.TrimSpace(tok[1 : len(tok)-1])
	m := &yamlNode{kind: yamlMapping, line: lineNum, fields: make(map[string]*yamlNode)}
	if inner == "" {
		return m, nil
	}
	parts, err := splitFlowItems(inner, lineNum)
	if err != nil {
		return nil, err
	}
	for _, part := range parts {
		part = strings.TrimSpace(part)
		key, val, ok, err := splitMappingEntry(part, lineNum)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, fmt.Errorf("yaml: line %d: invalid flow mapping entry %q", lineNum, part)
		}
		var child *yamlNode
		switch {
		case strings.HasPrefix(val, "["):
			child, err = parseFlowSequence(val, lineNum)
		case strings.HasPrefix(val, "{"):
			child, err = parseFlowMapping(val, lineNum)
		default:
			child, err = parseScalarToken(val, lineNum)
		}
		if err != nil {
			return nil, err
		}
		if err := m.addField(key, child, lineNum); err != nil {
			return nil, err
		}
	}
	return m, nil
}

func splitFlowItems(s string, lineNum int) ([]string, error) {
	var parts []string
	depthBracket := 0
	depthBrace := 0
	inSingle := false
	inDouble := false
	escaped := false
	start := 0
	for i := 0; i < len(s); i++ {
		c := s[i]
		if escaped {
			escaped = false
			continue
		}
		if inDouble {
			switch c {
			case '\\':
				escaped = true
			case '"':
				inDouble = false
			}
			continue
		}
		if inSingle {
			if c == '\'' {
				if i+1 < len(s) && s[i+1] == '\'' {
					i++
					continue
				}
				inSingle = false
			}
			continue
		}
		switch c {
		case '"':
			if isQuoteStart(s, i) {
				inDouble = true
			}
		case '\'':
			if isQuoteStart(s, i) {
				inSingle = true
			}
		case '[':
			depthBracket++
		case ']':
			depthBracket--
			if depthBracket < 0 {
				return nil, fmt.Errorf("yaml: line %d: unmatched ']'", lineNum)
			}
		case '{':
			depthBrace++
		case '}':
			depthBrace--
			if depthBrace < 0 {
				return nil, fmt.Errorf("yaml: line %d: unmatched '}'", lineNum)
			}
		case ',':
			if depthBracket == 0 && depthBrace == 0 {
				parts = append(parts, s[start:i])
				start = i + 1
			}
		}
	}
	if inSingle || inDouble || depthBracket != 0 || depthBrace != 0 {
		return nil, fmt.Errorf("yaml: line %d: unterminated flow collection", lineNum)
	}
	parts = append(parts, s[start:])
	return parts, nil
}

func parseJSONAsYAML(s string) (*yamlNode, error) {
	dec := json.NewDecoder(strings.NewReader(s))
	dec.UseNumber()
	node, err := decodeJSONValue(dec)
	if err != nil {
		return nil, fmt.Errorf("yaml: %w", err)
	}
	if dec.More() {
		return nil, fmt.Errorf("yaml: unexpected trailing JSON content")
	}
	return node, nil
}

func decodeJSONValue(dec *json.Decoder) (*yamlNode, error) {
	tok, err := dec.Token()
	if err != nil {
		return nil, err
	}
	return jsonTokenToNode(tok, dec)
}

func jsonTokenToNode(tok json.Token, dec *json.Decoder) (*yamlNode, error) {
	switch v := tok.(type) {
	case json.Delim:
		switch v {
		case '{':
			m := &yamlNode{kind: yamlMapping, line: 1, fields: make(map[string]*yamlNode)}
			for dec.More() {
				ktok, err := dec.Token()
				if err != nil {
					return nil, err
				}
				key, ok := ktok.(string)
				if !ok {
					return nil, fmt.Errorf("expected string key")
				}
				val, err := decodeJSONValue(dec)
				if err != nil {
					return nil, err
				}
				if err := m.addField(key, val, 1); err != nil {
					return nil, err
				}
			}
			if _, err := dec.Token(); err != nil {
				return nil, err
			}
			return m, nil
		case '[':
			seq := &yamlNode{kind: yamlSequence, line: 1}
			for dec.More() {
				item, err := decodeJSONValue(dec)
				if err != nil {
					return nil, err
				}
				seq.items = append(seq.items, item)
			}
			if _, err := dec.Token(); err != nil {
				return nil, err
			}
			return seq, nil
		default:
			return nil, fmt.Errorf("unexpected delimiter %q", v)
		}
	case nil:
		return &yamlNode{kind: yamlNull, line: 1}, nil
	case string:
		return &yamlNode{kind: yamlScalar, line: 1, scalar: v, quoted: true}, nil
	case bool:
		return &yamlNode{kind: yamlScalar, line: 1, scalar: strconv.FormatBool(v)}, nil
	case json.Number:
		return &yamlNode{kind: yamlScalar, line: 1, scalar: v.String()}, nil
	case float64:
		return &yamlNode{kind: yamlScalar, line: 1, scalar: strconv.FormatFloat(v, 'f', -1, 64)}, nil
	default:
		return nil, fmt.Errorf("unsupported JSON token %T", tok)
	}
}

func (n *yamlNode) asString(field string) (string, error) {
	if n == nil || n.kind == yamlNull {
		return "", nil
	}
	if n.kind != yamlScalar {
		return "", fmt.Errorf("field %q (line %d): expected string", field, n.line)
	}
	return n.scalar, nil
}

func (n *yamlNode) asInt(field string) (int, error) {
	if n == nil || n.kind != yamlScalar || n.quoted {
		line := 0
		if n != nil {
			line = n.line
		}
		return 0, fmt.Errorf("field %q (line %d): expected integer", field, line)
	}
	v, err := strconv.Atoi(n.scalar)
	if err != nil {
		return 0, fmt.Errorf("field %q (line %d): invalid integer %q", field, n.line, n.scalar)
	}
	return v, nil
}

func (n *yamlNode) asBool(field string) (bool, error) {
	if n == nil || n.kind != yamlScalar || n.quoted {
		line := 0
		if n != nil {
			line = n.line
		}
		return false, fmt.Errorf("field %q (line %d): expected boolean", field, line)
	}
	switch strings.ToLower(n.scalar) {
	case "true":
		return true, nil
	case "false":
		return false, nil
	default:
		return false, fmt.Errorf("field %q (line %d): invalid boolean %q", field, n.line, n.scalar)
	}
}

func (n *yamlNode) asStringSlice(field string) ([]string, error) {
	if n == nil || n.kind == yamlNull {
		return nil, nil
	}
	if n.kind != yamlSequence {
		return nil, fmt.Errorf("field %q (line %d): expected sequence of strings", field, n.line)
	}
	out := make([]string, 0, len(n.items))
	for i, item := range n.items {
		if item == nil || item.kind != yamlScalar {
			line := n.line
			if item != nil {
				line = item.line
			}
			return nil, fmt.Errorf("field %q[%d] (line %d): expected string", field, i, line)
		}
		out = append(out, item.scalar)
	}
	return out, nil
}
