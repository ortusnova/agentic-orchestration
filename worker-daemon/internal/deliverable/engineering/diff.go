package engineering

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"os/exec"
	"strconv"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
)

const (
	githubPRFilesPerPage   = 100
	githubPRFilesMaxPages  = 30
	defaultMaxPRPatchBytes = 256 << 10
)

// PRDiff captures the full changed-file list (including both old and new paths
// on renames/copies) and optional unified patch for a pull request or commit range.
type PRDiff struct {
	HeadSHA string                `json:"head_sha,omitempty"`
	Files   []workclass.DiffEntry `json:"files"`
	Patch   string                `json:"patch,omitempty"`
}

// PRDiffInspector inspects a pull request's full changed-file list and diff patch.
// *GitHubSCM implements PRDiffInspector over the GitHub PR files API.
type PRDiffInspector interface {
	InspectPRDiff(ctx context.Context, spec StorySpec, pr PullRequest, headSHA string) (PRDiff, error)
}

// InspectPRDiff fetches the pull request's full paginated changed-file list from
// GitHub, preserving both previous_filename and filename on renames/copies.
// It fails closed on API errors, invalid PR numbers, or GitHub's 3000-file truncation cap.
func (g *GitHubSCM) InspectPRDiff(ctx context.Context, spec StorySpec, pr PullRequest, headSHA string) (PRDiff, error) {
	if g == nil {
		return PRDiff{}, errors.New("engineering: no SCM client is configured")
	}
	if !validRepository(spec.Repository) {
		return PRDiff{}, fmt.Errorf("engineering: %q is not an owner/repository", spec.Repository)
	}
	ctx = WithEgressScope(ctx, EgressScope{Job: spec.StoryID, Repository: spec.Repository, Write: false})
	if pr.Number <= 0 || (headSHA != "" && pr.HeadSHA == "") {
		found, err := g.findPullRequest(ctx, spec)
		if err != nil {
			return PRDiff{}, fmt.Errorf("engineering: resolve PR for diff inspection: %w", err)
		}
		if pr.Number > 0 && found.Number != pr.Number {
			return PRDiff{}, fmt.Errorf("engineering: expected PR #%d for branch %s, found #%d", pr.Number, spec.Branch, found.Number)
		}
		pr = found
	}
	if pr.Number <= 0 {
		return PRDiff{}, errors.New("engineering: pull request number must be positive for diff inspection")
	}
	if headSHA != "" && pr.HeadSHA != "" && pr.HeadSHA != headSHA {
		return PRDiff{}, fmt.Errorf("engineering: PR #%d head %s does not match expected head %s", pr.Number, pr.HeadSHA, headSHA)
	}

	var entries []workclass.DiffEntry
	var patchBuf strings.Builder
	for page := 1; page <= githubPRFilesMaxPages; page++ {
		var files []struct {
			Filename         string `json:"filename"`
			PreviousFilename string `json:"previous_filename"`
			Status           string `json:"status"`
			Patch            string `json:"patch"`
		}
		apiPath := fmt.Sprintf("/repos/%s/pulls/%d/files?per_page=%d&page=%d",
			spec.Repository, pr.Number, githubPRFilesPerPage, page)
		if err := g.call(ctx, http.MethodGet, apiPath, nil, &files); err != nil {
			return PRDiff{}, err
		}
		for _, f := range files {
			entries = append(entries, githubFileToDiffEntry(f.Status, f.PreviousFilename, f.Filename))
			appendFilePatch(&patchBuf, f.PreviousFilename, f.Filename, f.Patch, defaultMaxPRPatchBytes)
		}
		if len(files) < githubPRFilesPerPage {
			return PRDiff{
				HeadSHA: firstNonEmpty(pr.HeadSHA, headSHA),
				Files:   entries,
				Patch:   patchBuf.String(),
			}, nil
		}
	}
	return PRDiff{}, fmt.Errorf("engineering: PR #%d changed-file list hit %d-file API cap; refusing fail-closed",
		pr.Number, githubPRFilesPerPage*githubPRFilesMaxPages)
}

func githubFileToDiffEntry(status, prev, curr string) workclass.DiffEntry {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case "added":
		return workclass.DiffEntry{Operation: workclass.DiffAdd, Path: curr, NewPath: curr}
	case "modified", "changed":
		return workclass.DiffEntry{Operation: workclass.DiffModify, Path: curr, NewPath: curr}
	case "removed":
		return workclass.DiffEntry{Operation: workclass.DiffDelete, Path: curr, OldPath: curr}
	case "renamed":
		return workclass.DiffEntry{Operation: workclass.DiffRename, OldPath: prev, NewPath: curr}
	case "copied":
		return workclass.DiffEntry{Operation: workclass.DiffCopy, OldPath: prev, NewPath: curr}
	default:
		// Preserve unrecognized status so PolicyEvaluator.CheckPaths fails closed.
		return workclass.DiffEntry{Operation: workclass.DiffOperation(status), OldPath: prev, NewPath: curr, Path: curr}
	}
}

func appendFilePatch(b *strings.Builder, prev, curr, patch string, maxBytes int) {
	if patch == "" || b.Len() >= maxBytes {
		return
	}
	oldName := prev
	if oldName == "" {
		oldName = curr
	}
	header := fmt.Sprintf("--- a/%s\n+++ b/%s\n", oldName, curr)
	if b.Len()+len(header) >= maxBytes {
		return
	}
	b.WriteString(header)
	remain := maxBytes - b.Len()
	if len(patch) > remain {
		b.WriteString(patch[:remain])
		b.WriteString("\n")
		return
	}
	b.WriteString(patch)
	if !strings.HasSuffix(patch, "\n") {
		b.WriteString("\n")
	}
}

// InspectLocalGitDiff reads changed files (preserving both old and new paths on
// renames/copies via -z -M -C) and unified patch from a local git checkout.
func InspectLocalGitDiff(ctx context.Context, gitBin, dir, baseRef, headRef string, maxPatchBytes int) (PRDiff, error) {
	if dir == "" {
		return PRDiff{}, errors.New("engineering: local git diff requires workspace directory")
	}
	if !validGitDiffRef(baseRef) {
		return PRDiff{}, fmt.Errorf("engineering: invalid diff base ref %q", baseRef)
	}
	if !validGitDiffRef(headRef) {
		return PRDiff{}, fmt.Errorf("engineering: invalid diff head ref %q", headRef)
	}
	if gitBin == "" {
		gitBin = "git"
	}
	if maxPatchBytes <= 0 {
		maxPatchBytes = defaultMaxPRPatchBytes
	}

	cctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()

	rangeSpec := baseRef + "..." + headRef
	nameArgs := append(hostGitArgs(dir), "diff", "--name-status", "-z", "-M", "-C", rangeSpec)
	cmd := exec.CommandContext(cctx, gitBin, nameArgs...) // #nosec G204 -- validated refs and host git flags
	var nameOut, nameErr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &nameOut, &nameErr
	if err := cmd.Run(); err != nil {
		return PRDiff{}, fmt.Errorf("engineering: git diff --name-status: %w: %s", err, strings.TrimSpace(nameErr.String()))
	}
	entries, err := parseGitNameStatusZ(nameOut.Bytes())
	if err != nil {
		return PRDiff{}, err
	}

	patchArgs := append(hostGitArgs(dir), "diff", "--no-color", "-M", "-C", rangeSpec)
	pcmd := exec.CommandContext(cctx, gitBin, patchArgs...) // #nosec G204 -- validated refs and host git flags
	var patchOut, patchErr bytes.Buffer
	pcmd.Stdout, pcmd.Stderr = &patchOut, &patchErr
	if err := pcmd.Run(); err != nil {
		return PRDiff{}, fmt.Errorf("engineering: git diff patch: %w: %s", err, strings.TrimSpace(patchErr.String()))
	}
	patch := patchOut.String()
	if len(patch) > maxPatchBytes {
		patch = patch[:maxPatchBytes] + "\n... [diff truncated]\n"
	}
	return PRDiff{
		HeadSHA: headRef,
		Files:   entries,
		Patch:   patch,
	}, nil
}

func validGitDiffRef(ref string) bool {
	if ref == "" {
		return false
	}
	return validCommitRef(ref) || validBranchName(ref)
}

func parseGitNameStatusZ(raw []byte) ([]workclass.DiffEntry, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	tokens := bytes.Split(raw, []byte{0})
	// Trailing NUL yields one empty token at the end.
	if len(tokens) > 0 && len(tokens[len(tokens)-1]) == 0 {
		tokens = tokens[:len(tokens)-1]
	}
	var entries []workclass.DiffEntry
	for i := 0; i < len(tokens); {
		status := string(tokens[i])
		i++
		if status == "" {
			return nil, errors.New("engineering: malformed git diff --name-status -z output: empty status")
		}
		code := status[0]
		switch code {
		case 'R', 'C':
			if len(status) > 1 {
				if _, err := strconv.Atoi(status[1:]); err != nil {
					return nil, fmt.Errorf("engineering: invalid git diff status %q", status)
				}
			}
			if i+1 >= len(tokens) {
				return nil, fmt.Errorf("engineering: truncated git diff %q entry", status)
			}
			oldPath := string(tokens[i])
			newPath := string(tokens[i+1])
			i += 2
			op := workclass.DiffRename
			if code == 'C' {
				op = workclass.DiffCopy
			}
			entries = append(entries, workclass.DiffEntry{
				Operation: op,
				OldPath:   oldPath,
				NewPath:   newPath,
			})
		case 'A', 'M', 'D', 'T':
			if i >= len(tokens) {
				return nil, fmt.Errorf("engineering: truncated git diff %q entry", status)
			}
			p := string(tokens[i])
			i++
			var entry workclass.DiffEntry
			switch code {
			case 'A':
				entry = workclass.DiffEntry{Operation: workclass.DiffAdd, Path: p, NewPath: p}
			case 'D':
				entry = workclass.DiffEntry{Operation: workclass.DiffDelete, Path: p, OldPath: p}
			default:
				entry = workclass.DiffEntry{Operation: workclass.DiffModify, Path: p, NewPath: p}
			}
			entries = append(entries, entry)
		default:
			return nil, fmt.Errorf("engineering: unsupported git diff status %q", status)
		}
	}
	return entries, nil
}
