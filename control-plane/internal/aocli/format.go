package aocli

import (
	"fmt"
	"maps"
	"math"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"unicode/utf8"
)

var ansiEscapeRe = regexp.MustCompile(`\x1b\[[0-9;]*[A-Za-z]`)

var validInboxKinds = []string{
	"hitl_gate",
	"arch_boundary",
	"release_promotion",
	"incident_brief",
	"escalation",
	"needs_breakdown",
	"draft_approval_batch",
	"operator_task",
	"metal_task",
	"unattached_change",
	"goals_drift",
}

var severityRank = map[string]int{
	"critical": 0,
	"high":     1,
	"medium":   2,
	"low":      3,
}

var kindRank = map[string]int{
	"incident_brief":       0,
	"escalation":           0,
	"hitl_gate":            1,
	"release_promotion":    2,
	"arch_boundary":        3,
	"goals_drift":          4,
	"draft_approval_batch": 5,
	"needs_breakdown":      6,
	"operator_task":        7,
	"metal_task":           8,
	"unattached_change":    9,
}

func visibleWidth(s string) int {
	return utf8.RuneCountInString(ansiEscapeRe.ReplaceAllString(s, ""))
}

// FormatTable renders an aligned plain-text table matching ao_cli.py.
func FormatTable(headers []string, rows [][]string) string {
	widths := make([]int, len(headers))
	for i, h := range headers {
		widths[i] = visibleWidth(h)
	}
	for _, row := range rows {
		for i := 0; i < len(headers) && i < len(row); i++ {
			if w := visibleWidth(row[i]); w > widths[i] {
				widths[i] = w
			}
		}
	}

	var lines []string
	var hdrCells []string
	var sepCells []string
	for i, h := range headers {
		hdrCells = append(hdrCells, padRight(h, widths[i]))
		sepCells = append(sepCells, strings.Repeat("-", widths[i]))
	}
	lines = append(lines, strings.TrimRight(strings.Join(hdrCells, "  "), " "))
	lines = append(lines, strings.TrimRight(strings.Join(sepCells, "  "), " "))
	for _, row := range rows {
		cells := make([]string, len(headers))
		for i := range headers {
			cell := ""
			if i < len(row) {
				cell = row[i]
			}
			cells[i] = padRight(cell, widths[i])
		}
		lines = append(lines, strings.TrimRight(strings.Join(cells, "  "), " "))
	}
	return strings.Join(lines, "\n")
}

func padRight(s string, width int) string {
	w := visibleWidth(s)
	if w >= width {
		return s
	}
	return s + strings.Repeat(" ", width-w)
}

// FormatGoalsTable formats operator goals for terminal display.
func FormatGoalsTable(goals []map[string]any) string {
	if len(goals) == 0 {
		return "No goals found."
	}
	rows := make([][]string, 0, len(goals))
	for _, g := range goals {
		prio := 50
		if v, ok := asOptIntZeroOK(g["priority"]); ok {
			prio = v
		}
		rows = append(rows, []string{
			strconv.Itoa(prio),
			stringField(g, "status", "active"),
			stringField(g, "id", "-"),
			stringField(g, "project", "-"),
			stringField(g, "title", "-"),
		})
	}
	return FormatTable([]string{"PRIORITY", "STATUS", "ID", "PROJECT", "TITLE"}, rows)
}

// RankInboxItems deterministically sorts unified inbox attention items.
func RankInboxItems(items []map[string]any) []map[string]any {
	out := make([]map[string]any, len(items))
	copy(out, items)
	sort.SliceStable(out, func(i, j int) bool {
		a, b := out[i], out[j]
		aPending := 1
		if stringField(a, "status", "pending") == "pending" {
			aPending = 0
		}
		bPending := 1
		if stringField(b, "status", "pending") == "pending" {
			bPending = 0
		}
		if aPending != bPending {
			return aPending < bPending
		}

		aSev := lookupRank(severityRank, strings.ToLower(stringField(a, "severity", "medium")), 9)
		bSev := lookupRank(severityRank, strings.ToLower(stringField(b, "severity", "medium")), 9)
		if aSev != bSev {
			return aSev < bSev
		}

		aKind := lookupRank(kindRank, strings.ToLower(stringField(a, "kind", "")), 20)
		bKind := lookupRank(kindRank, strings.ToLower(stringField(b, "kind", "")), 20)
		if aKind != bKind {
			return aKind < bKind
		}

		aCreated, _ := asOptFloat(a["created_at"])
		bCreated, _ := asOptFloat(b["created_at"])
		if aCreated != bCreated {
			return aCreated < bCreated
		}

		return stringField(a, "id", "") < stringField(b, "id", "")
	})
	return out
}

func lookupRank(m map[string]int, key string, fallback int) int {
	if v, ok := m[key]; ok {
		return v
	}
	return fallback
}

func inboxActionHint(item map[string]any) string {
	status := stringField(item, "status", "pending")
	if status != "pending" {
		return status
	}
	if bpSummary := FormatBoundaryProposalSummary(item); bpSummary != "" {
		return bpSummary
	}
	mode := stringField(item, "decision_mode", "")
	if mode == "signed_git" {
		fallback := "ao approve <id>"
		if id := stringField(item, "gate_id", stringField(item, "id", "")); id != "" {
			fallback = "ao approve " + id
		}
		return stringField(item, "decision_command", fallback)
	}
	if mode == "informational" {
		if cmd := stringField(item, "decision_command", ""); cmd != "" {
			return cmd
		}
		return stringField(item, "url", "backlog")
	}
	gateID := stringField(item, "gate_id", stringField(item, "id", ""))
	ws := stringField(item, "workstream_id", "")
	var parts []string
	if gateID != "" {
		parts = append(parts, "ao approve "+gateID)
	}
	if ws != "" {
		parts = append(parts, "ao attach "+ws)
	}
	if len(parts) > 0 {
		return strings.Join(parts, " | ")
	}
	return stringField(item, "url", "-")
}

// FormatInboxTable renders ranked attention items as a terminal table.
func FormatInboxTable(items []map[string]any) string {
	if len(items) == 0 {
		return "No pending attention items."
	}
	ranked := RankInboxItems(items)
	rows := make([][]string, 0, len(ranked))
	for idx, item := range ranked {
		rows = append(rows, []string{
			strconv.Itoa(idx + 1),
			strings.ToUpper(stringField(item, "severity", "medium")),
			stringField(item, "kind", "-"),
			stringField(item, "id", "-"),
			stringField(item, "workstream_id", "-"),
			stringField(item, "title", "-"),
			inboxActionHint(item),
		})
	}
	return FormatTable([]string{"#", "SEVERITY", "KIND", "ID", "WORKSTREAM", "TITLE", "ACTION"}, rows)
}

// FormatSessionsTable renders interactive sandbox sessions.
func FormatSessionsTable(sessions []map[string]any) string {
	if len(sessions) == 0 {
		return "No interactive sessions found."
	}
	rows := make([][]string, 0, len(sessions))
	for _, s := range sessions {
		rows = append(rows, []string{
			stringField(s, "id", "-"),
			stringField(s, "status", "-"),
			stringField(s, "profile", "-"),
			stringField(s, "backend", "-"),
			stringField(s, "model", "-"),
			stringField(s, "workspace_uri", "-"),
		})
	}
	return FormatTable([]string{"ID", "STATUS", "PROFILE", "BACKEND", "MODEL", "WORKSPACE"}, rows)
}

// ParseAttachInput translates an interactive operator line into a local detach
// action or acp-broker command payload.
func ParseAttachInput(line string) (action string, cmd map[string]any, ok bool) {
	text := strings.TrimSpace(line)
	if text == "" {
		return "", nil, false
	}
	switch text {
	case "/detach", "/quit", "/exit":
		return "detach", nil, true
	case "/interrupt":
		return "command", map[string]any{"op": "interrupt"}, true
	case "/handback":
		return "command", map[string]any{"op": "handback"}, true
	case "/state":
		return "command", map[string]any{"op": "state"}, true
	}
	if rest, found := strings.CutPrefix(text, "/permit "); found {
		opt := strings.TrimSpace(rest)
		if opt != "" {
			return "command", map[string]any{"op": "permit", "option": opt}, true
		}
		return "", nil, false
	}
	if rest, found := strings.CutPrefix(text, "/prompt "); found {
		promptText := strings.TrimSpace(rest)
		if promptText != "" {
			return "command", map[string]any{"op": "prompt", "text": promptText}, true
		}
		return "", nil, false
	}
	return "command", map[string]any{"op": "steer", "text": text}, true
}

// FormatSSEEvent renders one SSE event from an attached workstream or session.
func FormatSSEEvent(ev SSEEvent) string {
	data, isMap := ev.Data.(map[string]any)
	if ev.Event == "run" && isMap {
		stage := stringField(data, "stage", "-")
		sessionID := stringField(data, "session_id", "-")
		return fmt.Sprintf("[run] session=%s stage=%s", sessionID, stage)
	}
	if ev.Event == "ended" && isMap {
		ident := stringField(data, "identifier", stringField(data, "workstream_id", ""))
		return strings.TrimSpace("[ended] " + ident)
	}
	if ev.Event == "transcript" && isMap {
		rawEvents, _ := data["events"].([]any)
		lines := []string{fmt.Sprintf("[transcript] %d recent event(s)", len(rawEvents))}
		for _, entry := range rawEvents {
			if m, ok := entry.(map[string]any); ok {
				txt := stringField(m, "text", stringField(m, "tool_line", ""))
				if txt != "" {
					lines = append(lines, "  "+txt)
				}
			}
		}
		return strings.Join(lines, "\n")
	}
	if isMap {
		if update, ok := data["update"].(map[string]any); ok {
			inner := update
			if nested, ok := update["update"].(map[string]any); ok {
				inner = nested
			}
			kind := stringField(inner, "sessionUpdate", stringField(data, "type", ev.Event))
			if content, ok := inner["content"].(map[string]any); ok {
				if text, ok := content["text"].(string); ok {
					if kind == "agent_message_chunk" {
						return text
					}
					return fmt.Sprintf("[%s] %s", kind, text)
				}
			}
			if title := stringField(inner, "title", stringField(inner, "toolName", "")); title != "" {
				return fmt.Sprintf("[%s] %s", kind, title)
			}
		}
		if text, ok := data["text"].(string); ok {
			return text
		}
		if msg, ok := data["message"].(string); ok {
			return fmt.Sprintf("[%s] %s", ev.Event, msg)
		}
	}
	return fmt.Sprintf("[%s] %s", ev.Event, ev.Raw)
}

// ParseBindingArg parses URI[:MODE[:MOUNT]] without splitting the scheme:// colon.
func ParseBindingArg(raw string) (map[string]any, error) {
	text := strings.TrimSpace(raw)
	scheme, rest, found := strings.Cut(text, "://")
	if !found || scheme == "" || rest == "" {
		return nil, fmt.Errorf("invalid --binding %q: expected scheme://...[:mode[:mount]]", raw)
	}
	parts := strings.Split(rest, ":")
	uri := scheme + "://" + parts[0]
	out := map[string]any{"uri": uri}
	if len(parts) >= 2 && strings.TrimSpace(parts[1]) != "" {
		out["mode"] = strings.TrimSpace(parts[1])
	}
	if len(parts) >= 3 && strings.TrimSpace(parts[2]) != "" {
		out["mount_path"] = strings.TrimSpace(parts[2])
	}
	return out, nil
}

// ---------------------------------------------------------------------------
// Usage & Subscription Quota Normalization and Formatting
// ---------------------------------------------------------------------------

func normalizeBillingMode(raw any, fallback string) string {
	s, ok := raw.(string)
	if !ok {
		return fallback
	}
	val := strings.ToLower(strings.TrimSpace(s))
	if val == "" {
		return fallback
	}
	if val == "metered" {
		return "api"
	}
	switch val {
	case "api", "subscription", "local":
		return val
	default:
		return fallback
	}
}

func asInt(v any, fallback int) int {
	if i, ok := asOptIntZeroOK(v); ok {
		return i
	}
	return fallback
}

func asOptIntZeroOK(v any) (int, bool) {
	switch n := v.(type) {
	case int:
		return n, true
	case int64:
		return int(n), true
	case float64:
		if !math.IsNaN(n) && !math.IsInf(n, 0) {
			return int(n), true
		}
		return 0, false
	default:
		return 0, false
	}
}

func asOptPositiveInt(v any) (int, bool) {
	switch n := v.(type) {
	case int:
		return n, n > 0
	case int64:
		return int(n), n > 0
	case float64:
		if !math.IsNaN(n) && !math.IsInf(n, 0) && n > 0 {
			return int(math.Round(n)), true
		}
		return 0, false
	default:
		return 0, false
	}
}

func confidenceForSamples(samples int) string {
	switch {
	case samples <= 0:
		return "uncalibrated"
	case samples < 3:
		return "low"
	case samples < 6:
		return "medium"
	default:
		return "high"
	}
}

// FormatTokens formats a token count concisely (e.g., "850 tok", "18.1k tok").
func FormatTokens(tokens any) string {
	n := max(0, asInt(tokens, 0))
	switch {
	case n < 1_000:
		return fmt.Sprintf("%d tok", n)
	case n < 999_950:
		return fmt.Sprintf("%.1fk tok", float64(n)/1_000)
	case n < 999_950_000:
		return fmt.Sprintf("%.1fM tok", float64(n)/1_000_000)
	default:
		return fmt.Sprintf("%.1fB tok", float64(n)/1_000_000_000)
	}
}

// FormatUSD formats a nullable USD cost without coercing nil to $0.00.
func FormatUSD(cost any) (string, bool) {
	val, ok := asOptFloat(cost)
	if !ok || math.IsNaN(val) || math.IsInf(val, 0) {
		return "", false
	}
	if val == 0 {
		return "$0.00", true
	}
	if math.Abs(val) < 0.0001 {
		return "<$0.0001", true
	}
	if math.Abs(val) < 0.01 {
		return fmt.Sprintf("$%.4f", val), true
	}
	return fmt.Sprintf("$%.2f", val), true
}

// FormatQuotaStatus formats empirical subscription quota usage.
func FormatQuotaStatus(estimatedQuotaUsedPct any) string {
	pct, ok := asOptFloat(estimatedQuotaUsedPct)
	if ok && !math.IsNaN(pct) && !math.IsInf(pct, 0) {
		rounded := max(0, int(math.Round(pct)))
		return fmt.Sprintf("~%d%% est. quota", rounded)
	}
	return "calibrating"
}

// FormatBillingUsage renders one billing-mode usage string.
func FormatBillingUsage(billingMode any, costUSD any, totalTokens any, estimatedQuotaUsedPct any, limitUSD any) string {
	mode := normalizeBillingMode(billingMode, "api")
	tokText := FormatTokens(totalTokens)
	if mode == "api" {
		if usd, ok := FormatUSD(costUSD); ok {
			if lim, hasLim := asOptFloat(limitUSD); hasLim && lim > 0 {
				if limText, ok := FormatUSD(lim); ok {
					return usd + " / " + limText
				}
			}
			return usd
		}
		return tokText
	}
	if mode == "subscription" {
		return tokText + " · " + FormatQuotaStatus(estimatedQuotaUsedPct)
	}
	return "local · " + tokText
}

// NormalizeUsageReport normalizes a /api/.../egress/usage payload while
// preserving nullable cost_usd for subscription/local billing modes.
func NormalizeUsageReport(data map[string]any) map[string]any {
	out := make(map[string]any, len(data)+4)
	maps.Copy(out, data)
	jobs := normalizeUsageSubjects(data["jobs"], "job")
	workstreams := normalizeUsageSubjects(data["workstreams"], "workstream")
	out["jobs"] = jobs
	out["workstreams"] = workstreams
	if rawOv, ok := data["overrides"].([]any); ok {
		out["overrides"] = rawOv
	} else {
		out["overrides"] = []any{}
	}
	quotas := extractSubscriptionQuotas(out)
	billingModes := extractBillingModes(out)
	out["subscription_quotas"] = quotas
	out["billing_modes"] = billingModes
	return out
}

func normalizeUsageSubjects(raw any, defaultScope string) map[string]map[string]any {
	switch m := raw.(type) {
	case map[string]map[string]any:
		out := make(map[string]map[string]any, len(m))
		for k, v := range m {
			out[k] = normalizeSubjectUsage(v, k, defaultScope)
		}
		return out
	case map[string]any:
		out := make(map[string]map[string]any, len(m))
		for k, v := range m {
			entry, ok := v.(map[string]any)
			if !ok {
				continue
			}
			out[k] = normalizeSubjectUsage(entry, k, defaultScope)
		}
		return out
	default:
		return map[string]map[string]any{}
	}
}

func normalizeSubjectUsage(entry map[string]any, defaultID, defaultScope string) map[string]any {
	out := make(map[string]any, len(entry)+10)
	maps.Copy(out, entry)
	mode := normalizeBillingMode(entry["billing_mode"], "api")
	inTok := max(0, asInt(entry["input_tokens"], 0))
	outTok := max(0, asInt(entry["output_tokens"], 0))
	crTok := max(0, asInt(entry["cache_read_tokens"], 0))
	cwTok := max(0, asInt(entry["cache_write_tokens"], 0))
	totalTok := max(0, asInt(entry["total_tokens"], inTok+outTok+crTok+cwTok))

	var costUSD any
	if mode == "api" {
		if c, ok := asOptFloat(entry["cost_usd"]); ok {
			costUSD = c
		}
	}

	out["id"] = stringField(entry, "id", defaultID)
	out["scope"] = stringField(entry, "scope", defaultScope)
	out["billing_mode"] = mode
	out["input_tokens"] = inTok
	out["output_tokens"] = outTok
	out["cache_read_tokens"] = crTok
	out["cache_write_tokens"] = cwTok
	out["total_tokens"] = totalTok
	out["cost_usd"] = costUSD
	out["requests"] = max(0, asInt(entry["requests"], 0))

	if mode == "subscription" {
		if pctVal, has := entry["estimated_quota_used_pct"]; has {
			if pct, ok := asOptFloat(pctVal); ok {
				out["estimated_quota_used_pct"] = math.Round(pct*100) / 100
			} else {
				out["estimated_quota_used_pct"] = nil
			}
		}
		if _, has := entry["calibration_samples"]; has {
			samples := max(0, asInt(entry["calibration_samples"], 0))
			out["calibration_samples"] = samples
			conf := strings.ToLower(stringField(entry, "confidence", ""))
			if conf != "uncalibrated" && conf != "low" && conf != "medium" && conf != "high" {
				conf = confidenceForSamples(samples)
			}
			out["confidence"] = conf
		}
		if rawW, has := entry["window_tokens_used"]; has {
			out["window_tokens_used"] = max(0, asInt(rawW, totalTok))
		} else if rawW, has := entry["tokens_consumed_in_window"]; has {
			out["window_tokens_used"] = max(0, asInt(rawW, totalTok))
		}
	}
	return out
}

func extractSubscriptionQuotas(payload map[string]any) []map[string]any {
	usageObj, _ := payload["usage"].(map[string]any)
	candidates := []any{
		payload["subscription_quotas"],
		nil,
		payload["subscription_windows"],
		nil,
	}
	if usageObj != nil {
		candidates[1] = usageObj["subscription_quotas"]
		candidates[3] = usageObj["subscription_windows"]
	}
	var rawList []map[string]any
	for _, c := range candidates {
		switch list := c.(type) {
		case []map[string]any:
			if len(list) > 0 {
				rawList = list
			}
		case []any:
			if len(list) > 0 {
				rawList = make([]map[string]any, 0, len(list))
				for _, item := range list {
					if m, ok := item.(map[string]any); ok {
						rawList = append(rawList, m)
					}
				}
			}
		}
		if len(rawList) > 0 {
			break
		}
	}
	out := make([]map[string]any, 0, len(rawList))
	for _, m := range rawList {
		out = append(out, normalizeSubscriptionQuota(m))
	}
	sort.Slice(out, func(i, j int) bool {
		a, b := out[i], out[j]
		for _, k := range []string{"source", "provider", "account", "model"} {
			sa, sb := stringField(a, k, ""), stringField(b, k, "")
			if sa != sb {
				return sa < sb
			}
		}
		return false
	})
	return out
}

func normalizeSubscriptionQuota(entry map[string]any) map[string]any {
	provider := stringField(entry, "provider", "default")
	account := stringField(entry, "account", "default")
	model := stringField(entry, "model", "unknown")
	mode := normalizeBillingMode(entry["billing_mode"], "subscription")

	inTok := max(0, asInt(entry["input_tokens"], 0))
	outTok := max(0, asInt(entry["output_tokens"], 0))
	crTok := max(0, asInt(entry["cache_read_tokens"], 0))
	cwTok := max(0, asInt(entry["cache_write_tokens"], 0))
	totalTok := max(0, asInt(entry["total_tokens"], inTok+outTok+crTok+cwTok))

	rawWin := entry["tokens_consumed_in_window"]
	if rawWin == nil {
		rawWin = entry["window_tokens_used"]
	}
	tokensConsumed := max(0, asInt(rawWin, totalTok))
	samples := max(0, asInt(entry["calibration_samples"], 0))
	conf := strings.ToLower(stringField(entry, "confidence", ""))
	if conf != "uncalibrated" && conf != "low" && conf != "medium" && conf != "high" {
		conf = confidenceForSamples(samples)
	}

	var capTok any
	if c, ok := asOptPositiveInt(entry["estimated_window_capacity_tokens"]); ok {
		capTok = c
	} else if samples == 0 {
		if seed, ok := asOptPositiveInt(entry["estimated_window_tokens"]); ok {
			capTok = seed
		}
	}

	var usedPct any
	if p, ok := asOptFloat(entry["estimated_quota_used_pct"]); ok {
		usedPct = math.Round(p*100) / 100
	} else if capInt, ok := capTok.(int); ok && capInt > 0 {
		usedPct = math.Round((float64(tokensConsumed)/float64(capInt))*10000) / 100
	}

	out := map[string]any{
		"provider":                         provider,
		"account":                          account,
		"model":                            model,
		"billing_mode":                     mode,
		"tokens_consumed_in_window":        tokensConsumed,
		"window_tokens_used":               tokensConsumed,
		"total_tokens":                     totalTok,
		"requests":                         max(0, asInt(entry["requests"], 0)),
		"estimated_window_capacity_tokens": capTok,
		"estimated_quota_used_pct":         usedPct,
		"calibration_samples":              samples,
		"confidence":                       conf,
	}
	if src := stringField(entry, "source", ""); src != "" {
		out["source"] = src
	}
	return out
}

func toMapOfMaps(raw any) map[string]map[string]any {
	switch m := raw.(type) {
	case map[string]map[string]any:
		return m
	case map[string]any:
		out := make(map[string]map[string]any, len(m))
		for k, v := range m {
			if inner, ok := v.(map[string]any); ok {
				out[k] = inner
			}
		}
		return out
	default:
		return nil
	}
}

func extractBillingModes(payload map[string]any) map[string]map[string]any {
	usageObj, _ := payload["usage"].(map[string]any)
	rawModes := toMapOfMaps(payload["billing_modes"])
	if len(rawModes) == 0 && usageObj != nil {
		rawModes = toMapOfMaps(usageObj["billing_modes"])
	}

	out := map[string]map[string]any{}
	ensureMode := func(mode string) map[string]any {
		if e, ok := out[mode]; ok {
			return e
		}
		e := map[string]any{
			"billing_mode":       mode,
			"input_tokens":       0,
			"output_tokens":      0,
			"cache_read_tokens":  0,
			"cache_write_tokens": 0,
			"total_tokens":       0,
			"requests":           0,
			"job_count":          0,
			"cost_usd":           nil,
		}
		out[mode] = e
		return e
	}

	if len(rawModes) > 0 {
		for rawKey, rawEntry := range rawModes {
			mode := normalizeBillingMode(rawEntry["billing_mode"], normalizeBillingMode(rawKey, "api"))
			e := ensureMode(mode)
			e["input_tokens"] = asInt(e["input_tokens"], 0) + max(0, asInt(rawEntry["input_tokens"], 0))
			e["output_tokens"] = asInt(e["output_tokens"], 0) + max(0, asInt(rawEntry["output_tokens"], 0))
			e["cache_read_tokens"] = asInt(e["cache_read_tokens"], 0) + max(0, asInt(rawEntry["cache_read_tokens"], 0))
			e["cache_write_tokens"] = asInt(e["cache_write_tokens"], 0) + max(0, asInt(rawEntry["cache_write_tokens"], 0))
			e["total_tokens"] = asInt(e["total_tokens"], 0) + max(0, asInt(rawEntry["total_tokens"], 0))
			e["requests"] = asInt(e["requests"], 0) + max(0, asInt(rawEntry["requests"], 0))
			e["job_count"] = asInt(e["job_count"], 0) + max(0, asInt(rawEntry["job_count"], 0))
			if mode == "api" {
				if c, ok := asOptFloat(rawEntry["cost_usd"]); ok {
					prev, _ := asOptFloat(e["cost_usd"])
					e["cost_usd"] = math.Round((prev+c)*1e6) / 1e6
				}
			}
		}
		return out
	}

	jobs, _ := payload["jobs"].(map[string]map[string]any)
	for _, job := range jobs {
		mode := normalizeBillingMode(job["billing_mode"], "api")
		e := ensureMode(mode)
		e["input_tokens"] = asInt(e["input_tokens"], 0) + max(0, asInt(job["input_tokens"], 0))
		e["output_tokens"] = asInt(e["output_tokens"], 0) + max(0, asInt(job["output_tokens"], 0))
		e["cache_read_tokens"] = asInt(e["cache_read_tokens"], 0) + max(0, asInt(job["cache_read_tokens"], 0))
		e["cache_write_tokens"] = asInt(e["cache_write_tokens"], 0) + max(0, asInt(job["cache_write_tokens"], 0))
		e["total_tokens"] = asInt(e["total_tokens"], 0) + max(0, asInt(job["total_tokens"], 0))
		e["requests"] = asInt(e["requests"], 0) + max(0, asInt(job["requests"], 0))
		e["job_count"] = asInt(e["job_count"], 0) + 1
		if mode == "api" {
			if c, ok := asOptFloat(job["cost_usd"]); ok {
				prev, _ := asOptFloat(e["cost_usd"])
				e["cost_usd"] = math.Round((prev+c)*1e6) / 1e6
			}
		}
	}
	return out
}

func aggregateSubscriptionQuotaPct(quotas []map[string]any) any {
	var bestPct *float64
	for _, q := range quotas {
		if pct, ok := asOptFloat(q["estimated_quota_used_pct"]); ok {
			if bestPct == nil || pct > *bestPct {
				v := pct
				bestPct = &v
			}
		}
	}
	if bestPct == nil {
		return nil
	}
	return *bestPct
}

func matchSubscriptionQuota(entry map[string]any, quotas []map[string]any) map[string]any {
	if len(quotas) == 0 {
		return nil
	}
	provider := stringField(entry, "provider", "")
	account := stringField(entry, "account", "")
	model := stringField(entry, "model", "")
	if provider != "" || account != "" || model != "" {
		for _, q := range quotas {
			if (provider == "" || stringField(q, "provider", "") == provider) &&
				(account == "" || stringField(q, "account", "") == account) &&
				(model == "" || stringField(q, "model", "") == model) {
				return q
			}
		}
		if provider != "" && model != "" {
			for _, q := range quotas {
				if stringField(q, "provider", "") == provider && stringField(q, "model", "") == model {
					return q
				}
			}
		}
		if provider != "" {
			for _, q := range quotas {
				if stringField(q, "provider", "") == provider {
					return q
				}
			}
		}
	}
	if len(quotas) == 1 {
		return quotas[0]
	}
	return nil
}

func sortSubjects(m map[string]map[string]any) []map[string]any {
	list := make([]map[string]any, 0, len(m))
	for _, v := range m {
		list = append(list, v)
	}
	sort.Slice(list, func(i, j int) bool {
		a, b := list[i], list[j]
		aMode := normalizeBillingMode(a["billing_mode"], "api")
		bMode := normalizeBillingMode(b["billing_mode"], "api")
		aCost, aHasCost := 0.0, false
		if aMode == "api" {
			aCost, aHasCost = asOptFloat(a["cost_usd"])
		}
		bCost, bHasCost := 0.0, false
		if bMode == "api" {
			bCost, bHasCost = asOptFloat(b["cost_usd"])
		}
		if aHasCost != bHasCost {
			return aHasCost
		}
		if aHasCost && aCost != bCost {
			return aCost > bCost
		}
		aTok := max(0, asInt(a["total_tokens"], 0))
		bTok := max(0, asInt(b["total_tokens"], 0))
		if aTok != bTok {
			return aTok > bTok
		}
		return stringField(a, "id", "") < stringField(b, "id", "")
	})
	return list
}

// FormatUsageReport renders billing modes, subscription quotas, and job/workstream usage.
func FormatUsageReport(data map[string]any) string {
	norm := NormalizeUsageReport(data)
	cfg1, _ := norm["configured"].(bool)
	cfg2, _ := norm["acp_gateway_configured"].(bool)
	configured := cfg1 || cfg2
	quotas, _ := norm["subscription_quotas"].([]map[string]any)
	billingModes, _ := norm["billing_modes"].(map[string]map[string]any)
	jobsMap, _ := norm["jobs"].(map[string]map[string]any)
	wsMap, _ := norm["workstreams"].(map[string]map[string]any)
	jobs := sortSubjects(jobsMap)
	workstreams := sortSubjects(wsMap)

	if !configured && len(quotas) == 0 && len(billingModes) == 0 && len(jobs) == 0 && len(workstreams) == 0 {
		return "LLM usage telemetry is not configured."
	}

	var sections []string
	if warnings, ok := norm["warnings"].([]any); ok && len(warnings) > 0 {
		var wLines []string
		for _, w := range warnings {
			wLines = append(wLines, fmt.Sprintf("! %v", w))
		}
		sections = append(sections, strings.Join(wLines, "\n"))
	}

	if len(billingModes) > 0 {
		subPct := aggregateSubscriptionQuotaPct(quotas)
		modeKeys := make([]string, 0, len(billingModes))
		for k := range billingModes {
			modeKeys = append(modeKeys, k)
		}
		slices.Sort(modeKeys)
		rows := make([][]string, 0, len(modeKeys))
		for _, mode := range modeKeys {
			bm := billingModes[mode]
			var pct any
			if mode == "subscription" {
				pct = subPct
			}
			usage := FormatBillingUsage(mode, bm["cost_usd"], bm["total_tokens"], pct, nil)
			rows = append(rows, []string{
				mode,
				FormatTokens(bm["total_tokens"]),
				strconv.Itoa(asInt(bm["requests"], 0)),
				usage,
			})
		}
		sections = append(sections, "Billing Modes\n"+FormatTable([]string{"MODE", "TOKENS", "REQUESTS", "USAGE / SPEND"}, rows))
	}

	if len(quotas) > 0 {
		rows := make([][]string, 0, len(quotas))
		for _, q := range quotas {
			capStr := "n/a"
			if q["estimated_window_capacity_tokens"] != nil {
				capStr = FormatTokens(q["estimated_window_capacity_tokens"])
			}
			winTokens := q["window_tokens_used"]
			if winTokens == nil {
				winTokens = q["tokens_consumed_in_window"]
			}
			rows = append(rows, []string{
				fmt.Sprintf("%s/%s/%s", stringField(q, "provider", "default"), stringField(q, "account", "default"), stringField(q, "model", "unknown")),
				FormatTokens(winTokens),
				capStr,
				FormatQuotaStatus(q["estimated_quota_used_pct"]),
				stringField(q, "confidence", "uncalibrated"),
				strconv.Itoa(asInt(q["calibration_samples"], 0)),
			})
		}
		sections = append(sections, "Subscription Quotas\n"+FormatTable([]string{"BUCKET", "WINDOW TOKENS", "EST. CAPACITY", "QUOTA", "CONFIDENCE", "SAMPLES"}, rows))
	}

	subjectUsageStr := func(sub map[string]any) string {
		mode := normalizeBillingMode(sub["billing_mode"], "api")
		pct := sub["estimated_quota_used_pct"]
		if mode == "subscription" && pct == nil {
			if matched := matchSubscriptionQuota(sub, quotas); matched != nil {
				pct = matched["estimated_quota_used_pct"]
			}
		}
		var lim any
		if mode == "api" {
			lim = sub["limit_usd"]
		}
		return FormatBillingUsage(mode, sub["cost_usd"], sub["total_tokens"], pct, lim)
	}

	if len(jobs) > 0 {
		rows := make([][]string, 0, len(jobs))
		for _, j := range jobs {
			status := "ok"
			if blocked, _ := j["blocked"].(bool); blocked {
				status = stringField(j, "stop_reason", "blocked")
			}
			rows = append(rows, []string{
				stringField(j, "id", "-"),
				stringField(j, "workstream_id", stringField(j, "id", "-")),
				stringField(j, "billing_mode", "api"),
				FormatTokens(j["total_tokens"]),
				subjectUsageStr(j),
				status,
			})
		}
		sections = append(sections, "Jobs\n"+FormatTable([]string{"JOB", "WORKSTREAM", "MODE", "TOKENS", "USAGE / SPEND", "STATUS"}, rows))
	}

	if len(workstreams) > 0 {
		rows := make([][]string, 0, len(workstreams))
		for _, ws := range workstreams {
			status := "ok"
			if blocked, _ := ws["blocked"].(bool); blocked {
				status = stringField(ws, "stop_reason", "blocked")
			}
			rows = append(rows, []string{
				stringField(ws, "id", "-"),
				stringField(ws, "billing_mode", "api"),
				FormatTokens(ws["total_tokens"]),
				subjectUsageStr(ws),
				status,
			})
		}
		sections = append(sections, "Workstreams\n"+FormatTable([]string{"WORKSTREAM", "MODE", "TOKENS", "USAGE / SPEND", "STATUS"}, rows))
	}

	if len(sections) == 0 {
		return "No LLM usage recorded yet."
	}
	return strings.Join(sections, "\n\n")
}
