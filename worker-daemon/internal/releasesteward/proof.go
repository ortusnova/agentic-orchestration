package releasesteward

import (
	"fmt"
	"net/url"
	"slices"
	"strings"
	"time"
)

// RenderPromotionProofBundle generates a deterministic Markdown proof bundle
// attached to the batched fleet promotion PR. It documents all included
// commits/PRs, verified zot digest signatures, dev/ENV=vm check results,
// exact prior rollback digests, any excluded/refused builds, and the human
// Flux approval gate / CanaryAutoPromote policy decision.
func RenderPromotionProofBundle(rec PromotionRecord, now time.Time) string {
	var b strings.Builder
	b.WriteString("# Release Steward Promotion Proof Bundle\n\n")
	fmt.Fprintf(&b, "- **Promotion ID:** `%s`\n", sanitizeCell(rec.PromotionID))
	fmt.Fprintf(&b, "- **Deploy Env:** `%s`\n", sanitizeCell(rec.DeployEnv))
	fmt.Fprintf(&b, "- **Target Environment:** `%s`\n", sanitizeCell(rec.TargetEnvironment))
	fmt.Fprintf(&b, "- **Fleet Repository:** `%s`\n", sanitizeCell(rec.FleetRepo))
	if rec.Urgent {
		b.WriteString("- **Fast-Path:** `URGENT` (batch wait bypassed)\n")
	} else {
		b.WriteString("- **Fast-Path:** standard batched promotion\n")
	}
	fmt.Fprintf(&b, "- **Generated At:** `%s`\n\n", now.UTC().Format(time.RFC3339))

	// 1. Included commits and PRs.
	b.WriteString("## Included Commits & PRs\n\n")
	if len(rec.IncludedBuilds) == 0 {
		b.WriteString("_No merged builds included._\n\n")
	} else {
		b.WriteString("| Repository | PR | Commit | Author | Source | Title |\n")
		b.WriteString("| --- | --- | --- | --- | --- | --- |\n")
		for _, build := range rec.IncludedBuilds {
			prCell := fmt.Sprintf("#%d", build.PRNumber)
			if safeURL, ok := sanitizeLinkURL(build.PRURL); ok {
				prCell = fmt.Sprintf("[#%d](%s)", build.PRNumber, safeURL)
			}
			src := build.SourceWorkflow
			if src == "" {
				src = "standard"
			}
			if build.Urgent {
				src += " (urgent)"
			}
			fmt.Fprintf(&b, "| `%s` | %s | `%s` | %s | %s | %s |\n",
				sanitizeCell(build.Repository),
				prCell,
				shortSHA(build.CommitSHA),
				sanitizeCell(defaultDash(build.Author)),
				sanitizeCell(src),
				sanitizeCell(build.Title),
			)
		}
		b.WriteString("\n")
	}

	// 2. Verified signed image digests in zot.
	b.WriteString("## Verified Signed Image Digests\n\n")
	if len(rec.Pins) == 0 {
		b.WriteString("_No image digests pinned._\n\n")
	} else {
		b.WriteString("| Component | Manifest Path | Image | Pinned Digest | Signature Ref | Signer |\n")
		b.WriteString("| --- | --- | --- | --- | --- | --- |\n")
		for _, pin := range rec.Pins {
			fmt.Fprintf(&b, "| `%s` | `%s` | `%s` | `%s` | `%s` | %s |\n",
				sanitizeCell(pin.Component),
				sanitizeCell(pin.ManifestPath),
				sanitizeCell(pin.Image),
				sanitizeCell(pin.Digest),
				sanitizeCell(defaultDash(pin.SignatureRef)),
				sanitizeCell(defaultDash(pin.SignerIdentity)),
			)
		}
		b.WriteString("\n")
	}

	// 3. Test & verification results (dev / ENV=vm).
	b.WriteString("## Verification Results (`dev` / `ENV=vm`)\n\n")
	if len(rec.CheckResults) == 0 {
		b.WriteString("_No verification check records attached._\n\n")
	} else {
		b.WriteString("| Build | Check | Status | Summary |\n")
		b.WriteString("| --- | --- | --- | --- |\n")
		buildIDs := make([]string, 0, len(rec.CheckResults))
		for id := range rec.CheckResults {
			buildIDs = append(buildIDs, id)
		}
		slices.Sort(buildIDs)
		for _, id := range buildIDs {
			checks := slices.Clone(rec.CheckResults[id])
			slices.SortFunc(checks, func(a, b CheckResult) int {
				return strings.Compare(a.Name, b.Name)
			})
			for _, chk := range checks {
				summary := defaultDash(chk.Summary)
				if safeURL, ok := sanitizeLinkURL(chk.URL); ok {
					summary = fmt.Sprintf("[%s](%s)", sanitizeCell(summary), safeURL)
				} else {
					summary = sanitizeCell(summary)
				}
				fmt.Fprintf(&b, "| `%s` | `%s` | `%s` | %s |\n",
					sanitizeCell(id),
					sanitizeCell(chk.Name),
					sanitizeCell(chk.Status),
					summary,
				)
			}
		}
		b.WriteString("\n")
	}

	// 4. Exact prior pinned digests for clean rollback.
	b.WriteString("## Rollback Digests (Prior Pinned State)\n\n")
	if len(rec.RollbackPins) == 0 {
		b.WriteString("_No prior pinned digests recorded._\n\n")
	} else {
		b.WriteString("| Component | Manifest Path | Image | Rollback Digest |\n")
		b.WriteString("| --- | --- | --- | --- |\n")
		for _, pin := range rec.RollbackPins {
			fmt.Fprintf(&b, "| `%s` | `%s` | `%s` | `%s` |\n",
				sanitizeCell(pin.Component),
				sanitizeCell(pin.ManifestPath),
				sanitizeCell(pin.Image),
				sanitizeCell(pin.Digest),
			)
		}
		b.WriteString("\n")
	}

	// 5. Excluded / refused builds (if any).
	if len(rec.RefusedBuilds) > 0 {
		b.WriteString("## Excluded Builds (Verification Refused)\n\n")
		b.WriteString("| Build | Repository | PR | Code | Reason |\n")
		b.WriteString("| --- | --- | --- | --- | --- |\n")
		for _, ref := range rec.RefusedBuilds {
			fmt.Fprintf(&b, "| `%s` | `%s` | #%d | `%s` | %s |\n",
				sanitizeCell(ref.BuildID),
				sanitizeCell(ref.Repository),
				ref.PRNumber,
				sanitizeCell(string(ref.Code)),
				sanitizeCell(ref.Reason),
			)
		}
		b.WriteString("\n")
	}

	// 6. Human Flux approval gate and CanaryAutoPromote policy extension point.
	b.WriteString("## Human Flux Approval Gate\n\n")
	fmt.Fprintf(&b, "- **Human Approval Required:** `%t`\n", rec.PolicyDecision.RequireHumanGate)
	fmt.Fprintf(&b, "- **Auto-Promote Allowed:** `%t`\n", rec.PolicyDecision.AllowAutoPromote)
	fmt.Fprintf(&b, "- **Canary Policy Extension:** `%s`\n", sanitizeCell(defaultDash(rec.PolicyDecision.PolicyID)))
	fmt.Fprintf(&b, "- **Policy Decision:** %s\n", sanitizeCell(rec.PolicyDecision.Reason))
	b.WriteString("\n> Merge this pull request only after reviewing the proof bundle above. Post-rollout OpenObserve soak watch starts automatically after merge.\n")

	return b.String()
}

// RenderRollbackBody generates a deterministic Markdown body for an automated
// rollback PR triggered by post-rollout OpenObserve soak regression.
func RenderRollbackBody(rec PromotionRecord, soak SoakWatchOutput) string {
	var b strings.Builder
	b.WriteString("# Automated Rollback: Post-Rollout OpenObserve Regression\n\n")
	fmt.Fprintf(&b, "- **Failed Promotion ID:** `%s`\n", sanitizeCell(rec.PromotionID))
	fmt.Fprintf(&b, "- **Failed Promotion PR:** #%d", rec.PR.Number)
	if rec.PR.URL != "" {
		fmt.Fprintf(&b, " (%s)", sanitizeCell(rec.PR.URL))
	}
	b.WriteString("\n")
	fmt.Fprintf(&b, "- **Target Environment:** `%s` (`deploy_env: %s`)\n", sanitizeCell(rec.TargetEnvironment), sanitizeCell(rec.DeployEnv))
	fmt.Fprintf(&b, "- **Soak Window:** `%s` to `%s` (%d poll(s))\n\n",
		soak.SoakStartedAt.UTC().Format(time.RFC3339),
		soak.SoakEndedAt.UTC().Format(time.RFC3339),
		soak.PollsCompleted,
	)

	b.WriteString("## Regression Threshold Breaches\n\n")
	b.WriteString("| Metric | Observed | Threshold | Summary |\n")
	b.WriteString("| --- | --- | --- | --- |\n")
	for _, br := range soak.Breaches {
		fmt.Fprintf(&b, "| `%s` | `%s` | `%s` | %s |\n",
			sanitizeCell(br.Metric),
			sanitizeCell(br.Observed),
			sanitizeCell(br.Threshold),
			sanitizeCell(br.Summary),
		)
	}
	b.WriteString("\n")

	b.WriteString("## Restored Prior Pinned Digests\n\n")
	b.WriteString("| Component | Manifest Path | Image | Restored Prior Digest | Reverted Digest |\n")
	b.WriteString("| --- | --- | --- | --- | --- |\n")
	revertedByComp := make(map[string]string, len(rec.Pins))
	for _, p := range rec.Pins {
		revertedByComp[p.Component] = p.Digest
	}
	for _, pin := range soak.RestoredPins {
		fmt.Fprintf(&b, "| `%s` | `%s` | `%s` | `%s` | `%s` |\n",
			sanitizeCell(pin.Component),
			sanitizeCell(pin.ManifestPath),
			sanitizeCell(pin.Image),
			sanitizeCell(pin.Digest),
			sanitizeCell(defaultDash(revertedByComp[pin.Component])),
		)
	}
	b.WriteString("\n")

	if len(soak.CrashLoopPods) > 0 || len(soak.NotReadyPods) > 0 {
		b.WriteString("## Pod CrashLoop & Readiness Regressions\n\n")
		b.WriteString("| Namespace | Pod | Container | Reason | Restarts | Message |\n")
		b.WriteString("| --- | --- | --- | --- | --- | --- |\n")
		for _, pod := range append(slices.Clone(soak.CrashLoopPods), soak.NotReadyPods...) {
			fmt.Fprintf(&b, "| `%s` | `%s` | `%s` | `%s` | %d | %s |\n",
				sanitizeCell(pod.Namespace),
				sanitizeCell(pod.Pod),
				sanitizeCell(defaultDash(pod.Container)),
				sanitizeCell(pod.Reason),
				pod.RestartCount,
				sanitizeCell(defaultDash(pod.Message)),
			)
		}
		b.WriteString("\n")
	}

	if len(soak.ActiveAlerts) > 0 {
		b.WriteString("## Firing Alerts\n\n")
		b.WriteString("| Alert | Severity | State | Starts At | Summary |\n")
		b.WriteString("| --- | --- | --- | --- | --- |\n")
		for _, al := range soak.ActiveAlerts {
			fmt.Fprintf(&b, "| `%s` | `%s` | `%s` | `%s` | %s |\n",
				sanitizeCell(al.Name),
				sanitizeCell(al.Severity),
				sanitizeCell(al.State),
				al.StartsAt.UTC().Format(time.RFC3339),
				sanitizeCell(al.Summary),
			)
		}
		b.WriteString("\n")
	}

	b.WriteString("## Correlated OpenObserve Error Logs\n\n")
	if len(soak.CorrelatedLogs) == 0 {
		b.WriteString("_No correlated error logs returned by openobserve-ro._\n\n")
	} else {
		b.WriteString("| Timestamp | Service | Level | Trace ID | Message |\n")
		b.WriteString("| --- | --- | --- | --- | --- |\n")
		for _, entry := range soak.CorrelatedLogs {
			fmt.Fprintf(&b, "| `%s` | `%s` | `%s` | `%s` | %s |\n",
				entry.Timestamp.UTC().Format(time.RFC3339),
				sanitizeCell(defaultDash(entry.Service)),
				sanitizeCell(defaultDash(entry.Level)),
				sanitizeCell(defaultDash(entry.TraceID)),
				sanitizeCell(entry.Message),
			)
		}
		b.WriteString("\n")
	}

	b.WriteString("## Correlated OpenObserve Traces\n\n")
	if len(soak.CorrelatedTraces) == 0 {
		b.WriteString("_No correlated error traces returned by openobserve-ro._\n\n")
	} else {
		b.WriteString("| Trace ID | Service | Operation | Status | Duration (ms) | Error |\n")
		b.WriteString("| --- | --- | --- | --- | --- | --- |\n")
		for _, tr := range soak.CorrelatedTraces {
			fmt.Fprintf(&b, "| `%s` | `%s` | `%s` | `%s` | %.1f | %s |\n",
				sanitizeCell(tr.TraceID),
				sanitizeCell(tr.Service),
				sanitizeCell(tr.Operation),
				sanitizeCell(tr.Status),
				tr.DurationMs,
				sanitizeCell(defaultDash(tr.ErrorMsg)),
			)
		}
		b.WriteString("\n")
	}

	return b.String()
}

func sanitizeCell(s string) string {
	s = strings.ReplaceAll(s, "\r\n", " ")
	s = strings.ReplaceAll(s, "\n", " ")
	s = strings.ReplaceAll(s, "\r", " ")
	s = strings.ReplaceAll(s, "`", "'")
	s = strings.ReplaceAll(s, "|", `\|`)
	return strings.TrimSpace(s)
}

func sanitizeLinkURL(raw string) (string, bool) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", false
	}
	u, err := url.Parse(trimmed)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil {
		return "", false
	}
	s := sanitizeCell(u.String())
	s = strings.ReplaceAll(s, "(", "%28")
	s = strings.ReplaceAll(s, ")", "%29")
	return s, true
}

func defaultDash(s string) string {
	if strings.TrimSpace(s) == "" {
		return "-"
	}
	return s
}

func shortSHA(sha string) string {
	s := strings.TrimSpace(sha)
	if len(s) > 12 {
		return s[:12]
	}
	return s
}
