"""The git reads that decision records need: the default branch's
first-parent history, what each first-parent commit brings in, and SSH
signatures checked against an allowed-signers file.

Every command runs with a fixed configuration, so a person's own git
settings (a signing format, an allowed-signers file, a pager) never change
what planlib reads.
"""

from __future__ import annotations

import subprocess
import tempfile
from dataclasses import dataclass
from pathlib import Path

# Settings that override the caller's own git configuration.
_FIXED = ["-c", "gpg.format=ssh", "-c", "log.showSignature=false", "-c", "core.quotePath=false"]


class GitError(Exception):
    """A git command failed."""


@dataclass(frozen=True)
class Signature:
    """What git says about a commit's signature: ``status`` is git's %G?
    (``G`` is a good signature by a known principal), ``signer`` the
    principal from the allowed-signers file, ``fingerprint`` the key's."""

    status: str
    signer: str
    fingerprint: str


class Git:
    def __init__(self, root: Path):
        self.root = Path(root)

    def run(self, *args: str, check: bool = True, extra: list[str] | None = None) -> str:
        cmd = ["git", *_FIXED, *(extra or []), "-C", str(self.root), *args]
        proc = subprocess.run(cmd, capture_output=True, text=True)
        if check and proc.returncode != 0:
            raise GitError(f"git {' '.join(args)}: {proc.stderr.strip() or proc.returncode}")
        return proc.stdout

    def is_repo(self) -> bool:
        proc = subprocess.run(["git", "-C", str(self.root), "rev-parse", "--git-dir"], capture_output=True, text=True)
        return proc.returncode == 0

    def resolve(self, rev: str) -> str:
        return self.run("rev-parse", "--verify", "--quiet", f"{rev}^{{commit}}").strip()

    def first_parent(self, tip: str, path: str) -> list[str]:
        """The first-parent commits up to ``tip`` whose tree differs from
        their first parent's under ``path``, oldest first."""
        out = self.run("rev-list", "--first-parent", "--reverse", tip, "--", path)
        return out.split()

    def first_parent_merges(self, tip: str, path: str) -> list[str]:
        """First-parent merge commits up to ``tip`` touching ``path``, oldest first."""
        out = self.run("rev-list", "--first-parent", "--merges", "--reverse", tip, "--", path)
        return out.split()

    def first_parent_with_parents(self, tip: str, *paths: str) -> list[tuple[str, list[str]]]:
        """First-parent commits touching any of ``paths`` with their parents, oldest first."""
        args = ["rev-list", "--first-parent", "--parents", "--reverse", tip]
        if paths:
            args += ["--", *paths]
        out = self.run(*args)
        rows: list[tuple[str, list[str]]] = []
        for line in out.splitlines():
            parts = line.split()
            if parts:
                rows.append((parts[0], parts[1:]))
        return rows

    def parents(self, commit: str) -> list[str]:
        return self.run("rev-list", "--parents", "-n", "1", commit).split()[1:]

    def changes(self, parent: str | None, commit: str, path: str) -> list[tuple[str, str]]:
        """(status, path) for each file under ``path`` that ``commit``
        changes against ``parent`` (the empty tree for a root commit)."""
        if parent is None:
            lines = self.run("diff-tree", "--root", "-r", "--no-commit-id", "--no-renames", "--name-status",
                             commit, "--", path).splitlines()
        else:
            lines = self.run("diff", "--no-renames", "--name-status", parent, commit, "--", path).splitlines()
        return [(ln.split("\t", 1)[0][0], ln.split("\t", 1)[1]) for ln in lines if "\t" in ln]

    def brought_in(self, parent: str, commit: str) -> list[str]:
        """The commits that ``commit`` brings into the first-parent line
        after ``parent``, in topological order, oldest first."""
        return self.run("rev-list", "--topo-order", "--reverse", f"{parent}..{commit}").split()

    def adding_commits(self, parent: str, commit: str, path: str) -> dict[str, str]:
        """For each file under ``path``, the newest non-merge commit among
        those ``commit`` brings in that added it."""
        out = self.run("log", "--format=>%H", "--name-only", "--diff-filter=A", "--no-merges", "--no-renames",
                       f"{parent}..{commit}", "--", path)
        found: dict[str, str] = {}
        current = None
        for line in out.splitlines():
            if line.startswith(">"):
                current = line[1:]
            elif line and current:
                found.setdefault(line, current)
        return found

    def commits_touching(self, parent: str, commit: str, path: str) -> list[str]:
        """The non-merge commits that ``commit`` brings in that change ``path``, newest first."""
        return self.run("log", "--format=%H", "--no-merges", f"{parent}..{commit}", "--", path).split()

    def is_merge(self, commit: str) -> bool:
        return len(self.parents(commit)) > 1

    def blob(self, commit: str, path: str) -> str | None:
        out = self.run("rev-parse", "--verify", "--quiet", f"{commit}:{path}", check=False).strip()
        return out or None

    def show(self, commit: str, path: str) -> bytes:
        cmd = ["git", *_FIXED, "-C", str(self.root), "show", f"{commit}:{path}"]
        proc = subprocess.run(cmd, capture_output=True)
        if proc.returncode != 0:
            raise GitError(f"git show {commit}:{path}: {proc.stderr.decode().strip()}")
        return proc.stdout

    def commit_metadata(self, commits: list[str]) -> dict[str, tuple[str, str]]:
        """Batch-read ``(iso_utc_time, full_message)`` for ``commits`` in one git call."""
        if not commits:
            return {}
        from datetime import datetime, timezone
        out = self.run("log", "--no-walk=unsorted", "--format=%H%x1f%ct%x1f%B%x1e", *commits)
        result: dict[str, tuple[str, str]] = {}
        for rec in out.split("\x1e"):
            rec = rec.strip("\n")
            if not rec:
                continue
            parts = rec.split("\x1f", 2)
            if len(parts) == 3:
                sha, ct, body = parts
                iso = datetime.fromtimestamp(int(ct.strip()), tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
                result[sha.strip()] = (iso, body)
        return result

    def signatures(self, commits: list[str], allowed_signers: str) -> dict[str, Signature]:
        """Each commit's signature, checked against the allowed-signers
        text ``allowed_signers``."""
        if not commits:
            return {}
        with tempfile.NamedTemporaryFile("w", suffix=".allowed_signers", delete=True) as f:
            f.write(allowed_signers)
            f.flush()
            extra = ["-c", f"gpg.ssh.allowedSignersFile={f.name}"]
            out = self.run("log", "--no-walk=unsorted", "--format=%H%x00%G?%x00%GS%x00%GF", *commits, extra=extra)
        result = {}
        for line in out.splitlines():
            parts = line.split("\x00")
            if len(parts) == 4:
                result[parts[0]] = Signature(status=parts[1], signer=parts[2], fingerprint=parts[3])
        return result


def fingerprint(key_line: str) -> str | None:
    """The SHA256 fingerprint of an OpenSSH public key line, as ssh-keygen prints it."""
    proc = subprocess.run(["ssh-keygen", "-l", "-E", "sha256", "-f", "-"], input=key_line + "\n",
                          capture_output=True, text=True)
    if proc.returncode != 0:
        return None
    parts = proc.stdout.split()
    return parts[1] if len(parts) > 1 else None
