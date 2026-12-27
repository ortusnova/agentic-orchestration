#!/usr/bin/env python3
"""Fail-closed Write-to-Effect contract gate for control-plane catalog & policy APIs.

Prevents the "CRUD dead-end" failure mode where a persisted tenant catalog,
routing, quota, or policy table has migrations, repositories, REST handlers,
and RLS tests, yet zero runtime dataplane consumers outside CRUD.

For every resource exposed in `control-plane/internal/api/http/catalog_routes.go`:
  1. Extracts the repository methods (`repos.<Repo>.<Method>`) touched by its
     REST handlers dynamically from Go source (no stale hardcoded allowlists).
  2. Scans all non-test Go source files under `control-plane/` outside
     `internal/api/store/` and `internal/api/http/catalog_routes.go` for at
     least one live runtime consumer of that resource's repository methods.
  3. Requires every resource with zero runtime consumers to be explicitly
     tracked as an architecture-reviewed `impl.Gap` on
     `write_to_effect_control_plane_wiring` in `.ael/system.k` (tagged with
     `<resource>:`), and fails closed if any tracked gap becomes stale once
     runtime wiring lands.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
from pathlib import Path
import re
import sys

REPO_ROOT = Path(__file__).resolve().parents[2]
CATALOG_ROUTES_REL = Path("control-plane/internal/api/http/catalog_routes.go")
CRUD_ROUTE_FILES_REL = frozenset(
    {
        CATALOG_ROUTES_REL,
        Path("control-plane/internal/api/http/onboarding_routes.go"),
    }
)
AEL_SYSTEM_REL = Path(".ael/system.k")
CONTROL_PLANE_REL = Path("control-plane")

ROUTE_RE = re.compile(
    r'mux\.Handle\(\s*"(GET|POST|PUT|PATCH|DELETE)\s+([^"]+)"\s*,\s*protect\(\s*h\.([A-Za-z0-9_]+)\s*,'
)
HANDLER_DEF_RE = re.compile(
    r"^func\s+\([^)]+\)\s+([A-Za-z0-9_]+)\s*\([^)]*\)\s*\{", re.MULTILINE
)
REPO_CALL_RE = re.compile(
    r"\b(?:repos|txRepos|r)\.(Catalog|Metering|Connections)\.([A-Z][A-Za-z0-9_]*)\s*\("
)
WRITE_TO_EFFECT_BIND_RE = re.compile(
    r'impl\.Bind\(ref\.invariant\("write_to_effect_control_plane_wiring"\)\)\s*\{(?P<body>.*?)\n\}',
    re.DOTALL,
)
GAP_REASON_RE = re.compile(r'reason\s*=\s*"([^"]+)"')
GAP_TAG_RE = re.compile(r"^([a-z0-9_]+):")


@dataclass(frozen=True)
class ResourceAudit:
    resource: str
    routes: tuple[str, ...]
    repo_methods: tuple[str, ...]
    runtime_consumers: tuple[str, ...]


def normalize_resource_name(route_path: str) -> str:
    """Map `/api/v1/catalog/provider-routes/{id}` -> `provider_routes`."""
    parts = [p for p in route_path.strip("/").split("/") if p and not p.startswith("{")]
    # Strip `/api/v1` and category prefix (`catalog` / `metering`).
    if len(parts) >= 2 and parts[0] == "api" and parts[1].startswith("v"):
        parts = parts[2:]
    if len(parts) >= 2 and parts[0] in ("catalog", "metering"):
        parts = parts[1:]
    if not parts:
        return route_path
    return parts[-1].replace("-", "_")


def extract_handler_bodies(source: str) -> dict[str, str]:
    """Return mapping of handler method name -> Go function body slice."""
    matches = list(HANDLER_DEF_RE.finditer(source))
    bodies: dict[str, str] = {}
    for idx, match in enumerate(matches):
        name = match.group(1)
        start = match.end()
        end = matches[idx + 1].start() if idx + 1 < len(matches) else len(source)
        bodies[name] = source[start:end]
    return bodies


def discover_catalog_resources(catalog_routes_path: Path) -> dict[str, tuple[set[str], set[str]]]:
    """Parse catalog_routes.go into {resource: (routes, repo_methods)}."""
    text = catalog_routes_path.read_text(encoding="utf-8")
    handler_bodies = extract_handler_bodies(text)
    resources: dict[str, tuple[set[str], set[str]]] = {}

    for method, route_path, handler_name in ROUTE_RE.findall(text):
        resource = normalize_resource_name(route_path)
        routes, repo_methods = resources.setdefault(resource, (set(), set()))
        routes.add(f"{method} {route_path}")
        body = handler_bodies.get(handler_name, "")
        for repo, fn in REPO_CALL_RE.findall(body):
            repo_methods.add(f"{repo}.{fn}")
    return resources


def find_runtime_consumers(repo_root: Path, repo_methods: set[str]) -> list[str]:
    """Find non-test Go files in control-plane consuming any method outside store/CRUD."""
    if not repo_methods:
        return []
    cp_dir = repo_root / CONTROL_PLANE_REL
    store_dir = cp_dir / "internal" / "api" / "store"
    crud_files = {repo_root / rel for rel in CRUD_ROUTE_FILES_REL}

    patterns = [re.compile(rf"\.{re.escape(rm)}\s*\(") for rm in sorted(repo_methods)]
    hits: list[str] = []
    for go_file in sorted(cp_dir.rglob("*.go")):
        if go_file.name.endswith("_test.go"):
            continue
        if go_file in crud_files:
            continue
        try:
            go_file.relative_to(store_dir)
            continue
        except ValueError:
            pass
        content = go_file.read_text(encoding="utf-8")
        if any(pat.search(content) for pat in patterns):
            hits.append(str(go_file.relative_to(repo_root)))
    return hits


def parse_ael_write_to_effect_gaps(ael_system_path: Path) -> set[str]:
    """Extract `<resource>:` tags declared as impl.Gap under write_to_effect_control_plane_wiring."""
    text = ael_system_path.read_text(encoding="utf-8")
    match = WRITE_TO_EFFECT_BIND_RE.search(text)
    if not match:
        return set()
    tags: set[str] = set()
    for reason in GAP_REASON_RE.findall(match.group("body")):
        tag_match = GAP_TAG_RE.match(reason.strip())
        if tag_match:
            tags.add(tag_match.group(1))
    return tags


def audit_repository(repo_root: Path) -> tuple[list[ResourceAudit], list[str]]:
    """Audit all catalog/policy/metering resources and return (audits, errors)."""
    catalog_routes = repo_root / CATALOG_ROUTES_REL
    ael_system = repo_root / AEL_SYSTEM_REL
    errors: list[str] = []

    if not catalog_routes.is_file():
        return [], [f"missing catalog routes file: {catalog_routes}"]
    if not ael_system.is_file():
        return [], [f"missing AEL system spec: {ael_system}"]

    discovered = discover_catalog_resources(catalog_routes)
    if not discovered:
        return [], [f"no catalog routes discovered in {CATALOG_ROUTES_REL}"]

    declared_gaps = parse_ael_write_to_effect_gaps(ael_system)
    audits: list[ResourceAudit] = []

    for resource in sorted(discovered):
        routes, repo_methods = discovered[resource]
        if not repo_methods:
            errors.append(
                f"resource {resource!r} ({', '.join(sorted(routes))}) has no discovered repo methods in {CATALOG_ROUTES_REL}"
            )
            continue
        consumers = find_runtime_consumers(repo_root, repo_methods)
        audits.append(
            ResourceAudit(
                resource=resource,
                routes=tuple(sorted(routes)),
                repo_methods=tuple(sorted(repo_methods)),
                runtime_consumers=tuple(consumers),
            )
        )
        if not consumers and resource not in declared_gaps:
            errors.append(
                f"dead-end control-plane resource {resource!r}: exposed via {', '.join(sorted(routes))} "
                f"using {', '.join(sorted(repo_methods))}, but has ZERO non-CRUD runtime consumers under "
                f"control-plane/ and no tracked `{resource}:` impl.Gap under "
                f"`write_to_effect_control_plane_wiring` in {AEL_SYSTEM_REL}"
            )
        elif consumers and resource in declared_gaps:
            errors.append(
                f"stale AEL impl.Gap for {resource!r}: runtime consumers now exist ({', '.join(consumers)}); "
                f"remove `{resource}:` from `write_to_effect_control_plane_wiring` unverified gaps in "
                f"{AEL_SYSTEM_REL} and pin a behavioral two-tenant verifier test"
            )

    unknown_gaps = sorted(declared_gaps - set(discovered))
    for orphan in unknown_gaps:
        errors.append(
            f"unknown AEL impl.Gap tag {orphan!r} in `write_to_effect_control_plane_wiring` "
            f"does not match any resource in {CATALOG_ROUTES_REL} ({', '.join(sorted(discovered))})"
        )

    return audits, errors


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--repo-root",
        type=Path,
        default=REPO_ROOT,
        help="Repository root directory (defaults to this script's repo).",
    )
    parser.add_argument(
        "--verbose",
        action="store_true",
        help="Print every audited resource and its runtime consumers.",
    )
    args = parser.parse_args(argv)

    audits, errors = audit_repository(args.repo_root.resolve())
    if args.verbose:
        for item in audits:
            status = f"{len(item.runtime_consumers)} consumer(s)" if item.runtime_consumers else "TRACKED GAP"
            print(f"  {item.resource}: {status} -> {', '.join(item.runtime_consumers) or 'none'}")

    if errors:
        print("check-write-to-effect: FAILED", file=sys.stderr)
        for err in errors:
            print(f"  - {err}", file=sys.stderr)
        return 1

    wired = sum(1 for item in audits if item.runtime_consumers)
    gapped = len(audits) - wired
    print(f"check-write-to-effect: ok ({wired} wired, {gapped} explicitly tracked AEL gap(s))")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
