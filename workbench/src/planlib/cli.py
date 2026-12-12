"""planlib command line: `planlib validate`, `planlib graph`, `planlib next` and `planlib decide`."""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

from .backlog import build_backlog, format_backlog
from .errors import PlanLoadError
from .forge import ForgeError, read_facts
from .schemas import Schemas
from .store import load_store
from .validate import validate

EXIT_OK, EXIT_INVALID, EXIT_UNUSABLE = 0, 1, 2


def _repositories(values: list[str]) -> dict[str, str]:
    out = {}
    for v in values:
        name, sep, repo = v.partition("=")
        if not sep or "/" not in repo:
            raise SystemExit(f"planlib: --repository {v!r}: write NAME=OWNER/REPO")
        out[name] = repo
    return out


def _decision_args(p: argparse.ArgumentParser) -> None:
    p.add_argument("--root-key", default=os.environ.get("PLANLIB_ROOT_KEY"),
                   help="the pinned SHA256 fingerprint of the first keys.yaml's signer (default: $PLANLIB_ROOT_KEY)")
    p.add_argument("--repository", action="append", default=[], metavar="NAME=OWNER/REPO",
                   help="the GitHub repository of a breakdown's repository name; repeat for each")
    p.add_argument("--default-repository", metavar="OWNER/REPO",
                   help="the GitHub repository of a story that names none")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="planlib", description="Validate an OpenSpec store's plan.")
    sub = parser.add_subparsers(dest="command", required=True)
    for name, help_text in (
        ("validate", "check plan.yaml and every breakdown.yaml; list every problem"),
        ("graph", "print the validated plan graph as JSON; print nothing but errors when invalid"),
        ("next", "print the canonical backlog projection (ready stories, needs_breakdown, person tasks, drift)"),
    ):
        p = sub.add_parser(name, help=help_text)
        p.add_argument("--store", default=".", help="spec store root (default: current directory)")
        p.add_argument("--json", action="store_true",
                       help="print output (or errors) as JSON" if name == "next" else "print errors as JSON")
        _decision_args(p)
        if name == "graph":
            p.add_argument("-o", "--output", help="write the graph to this file instead of stdout")
        if name in ("graph", "next"):
            p.add_argument("--offline", action="store_true",
                           help="do not read the forge: started and delivered stay unknown; for a person to read, "
                                "never for Sortie")
    d = sub.add_parser("decide", help="write decision records about stories and sign them in one commit")
    d.add_argument("decision", choices=["approve", "withdraw", "cancel"])
    d.add_argument("stories", nargs="+", metavar="CHANGE/STORY")
    d.add_argument("--store", default=".", help="spec store root (default: current directory)")
    d.add_argument("--by", default=os.environ.get("PLANLIB_PERSON"), help="your name in keys.yaml (default: $PLANLIB_PERSON)")
    d.add_argument("--reason", help="why: required for withdraw and cancel")
    d.add_argument("--no-fetch", action="store_true", help="do not fetch the store's remote first")
    _decision_args(d)

    ap = sub.add_parser("approve-pr", help="validate and merge a spec branch or PR with a signed merge commit")
    ap.add_argument("ref", metavar="BRANCH_OR_PR", help="branch name, origin/<branch>, commit SHA, or PR number (e.g. 224)")
    ap.add_argument("--store", default=".", help="spec store root (default: current directory)")
    ap.add_argument("--remote", default="origin", help="git remote name (default: origin)")
    ap.add_argument("--no-fetch", action="store_true", help="do not fetch the store's remote first")
    ap.add_argument("--dry-run", action="store_true", help="preview stories that would be approved without merging")
    _decision_args(ap)

    args = parser.parse_args(argv)
    if args.command == "decide":
        return _decide(args)
    if args.command == "approve-pr":
        return _approve_pr(args)

    root = Path(args.store)
    try:
        facts = None
        uses_forge = args.repository or args.default_repository
        signed = Schemas.load(root).has("decision")
        if signed and args.command == "graph" and not args.offline:
            if not uses_forge:
                print("planlib: the store keeps signed decisions: name its repositories with --repository, "
                      "or pass --offline", file=sys.stderr)
                return EXIT_UNUSABLE
        if (signed or args.command == "next") and uses_forge and not getattr(args, "offline", False):
            facts = read_facts(load_store(root), _repositories(args.repository), args.default_repository)
        result = validate(root, root_key=args.root_key, facts=facts)
    except PlanLoadError as exc:
        print(f"planlib: {exc}", file=sys.stderr)
        return EXIT_UNUSABLE
    except ForgeError as exc:
        print(f"planlib: the forge cannot be read, so no graph is printed: {exc}", file=sys.stderr)
        return EXIT_UNUSABLE

    if result.errors:
        if args.json:
            json.dump({"ok": False, "errors": [e.to_dict() for e in result.errors]}, sys.stdout, indent=2)
            print()
        else:
            for e in result.errors:
                print(e)
            print(f"planlib: {len(result.errors)} problem(s) found", file=sys.stderr)
        return EXIT_INVALID

    if args.command == "next":
        doc = build_backlog(result, facts=facts, offline=facts is None)
        if args.json:
            sys.stdout.write(json.dumps(doc, indent=2) + "\n")
        else:
            sys.stdout.write(format_backlog(doc))
            if signed and facts is None and not args.offline:
                print("note: the forge was not read: which stories started and were delivered is unknown",
                      file=sys.stderr)
        return EXIT_OK

    if args.command == "validate":
        nodes = result.graph["nodes"]
        epics = sum(1 for n in nodes if n["kind"] == "epic")
        summary = f"plan is valid: {epics} epic(s), {len(nodes) - epics} story(ies)"
        if result.milestones_declared:
            summary += f", {len(result.milestones)} milestone(s)"
        notes = _decision_notes(result, facts)
        if args.json:
            json.dump({"ok": True, "errors": [], "summary": summary, "notes": notes}, sys.stdout)
            print()
        else:
            print(summary)
            for n in notes:
                print(f"note: {n}", file=sys.stderr)
        return EXIT_OK

    text = json.dumps(result.graph, indent=2) + "\n"
    if args.output:
        Path(args.output).write_text(text)
    else:
        sys.stdout.write(text)
    return EXIT_OK


def _decision_notes(result, facts) -> list[str]:
    """What a person should know about the decision records: each one that
    does not count, and the facts that are unknown."""
    log = result.decisions
    if log is None:
        return []
    notes = []
    notes += log.warnings
    if not log.checked:
        notes.append("no root key was given, so no decision counts: pass --root-key or set PLANLIB_ROOT_KEY")
    elif facts is None:
        notes.append("the forge was not read: which stories started is unknown")
    for r in log.not_counted():
        if log.checked:
            notes.append(f"{r.path} does not count: {r.why}")
    return notes


def _decide(args) -> int:
    from .decide import DecideError, check_at_tip, decide

    root = Path(args.store)
    if not args.by:
        print("planlib: name yourself with --by or PLANLIB_PERSON", file=sys.stderr)
        return EXIT_UNUSABLE
    try:
        check_at_tip(root, fetch=not args.no_fetch)
        facts = None
        if args.repository or args.default_repository:
            facts = read_facts(load_store(root), _repositories(args.repository), args.default_repository)
        result = validate(root, root_key=args.root_key, facts=facts)
        if facts is None:
            print("planlib: note: the forge was not read: an approval of a story that started may not count",
                  file=sys.stderr)
        done = decide(result, args.decision, args.stories, by=args.by, reason=args.reason,
                      notify=lambda note: print(f"planlib: {note}", file=sys.stderr, flush=True))
    except (DecideError, ForgeError, PlanLoadError) as exc:
        print(f"planlib: {exc}", file=sys.stderr)
        return EXIT_UNUSABLE
    print(f"signed {done.commit[:12]}:")
    for p in done.paths:
        print(f"  {p}")
    print("push it to the default branch, or open a pull request and merge it with a merge commit")
    return EXIT_OK


def _approve_pr(args) -> int:
    from .decide import DecideError, approve_pr

    root = Path(args.store)
    try:
        done = approve_pr(
            root,
            args.ref,
            root_key=args.root_key,
            remote=args.remote,
            fetch=not args.no_fetch,
            dry_run=args.dry_run,
            notify=lambda note: print(f"planlib: {note}", file=sys.stderr, flush=True),
        )
    except (DecideError, PlanLoadError) as exc:
        print(f"planlib: {exc}", file=sys.stderr)
        return EXIT_UNUSABLE
    if done.dry_run:
        print(f"dry-run {done.ref}: would approve {len(done.stories)} story(ies):")
        for s in done.stories:
            print(f"  {s}")
        return EXIT_OK
    print(f"signed merge {done.commit[:12]} ({done.ref}): approved {len(done.stories)} story(ies):")
    for s in done.stories:
        print(f"  {s}")
    print(f"push with: git -C {root} push {args.remote} HEAD")
    return EXIT_OK


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
