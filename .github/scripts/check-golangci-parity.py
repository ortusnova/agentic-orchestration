#!/usr/bin/env python3
"""Fail-closed parity guard for .golangci.yml across all Go modules.

Verifies that every Go module in the repository declares a .golangci.yml that
enforces the canonical v2 linter baseline, required settings, strict exclusion
bounds, formatter configuration, and module-specific depguard architecture
rules so no individual module can drift or silently weaken linting.
"""

from __future__ import annotations

import pathlib
import subprocess
import sys
from typing import Any

REQUIRED_BASELINE_LINTERS = frozenset(
    {
        "bodyclose",
        "copyloopvar",
        "errcheck",
        "errorlint",
        "exhaustive",
        "forbidigo",
        "gosec",
        "misspell",
        "modernize",
        "nilerr",
        "noctx",
        "nolintlint",
        "rowserrcheck",
        "sloglint",
        "sqlclosecheck",
        "unconvert",
        "unparam",
    }
)

REQUIRED_FORBIDIGO_PATTERNS = frozenset(
    {
        r"^http\.(Get|Post|PostForm|Head|ListenAndServe|ListenAndServeTLS)$",
        r"^http\.(DefaultClient|DefaultTransport)$",
    }
)

ALLOWED_EXCLUSION_RULES = [
    {
        "path": r"_test\.go",
        "linters": ["errorlint", "forbidigo", "gosec", "noctx"],
    },
    {
        "path": r"_test\.go",
        "linters": ["errcheck"],
        "text": r"^Error return value is not checked$",
    },
]

DEPGUARD_MODULES = frozenset({"control-plane", "worker-daemon", "pkg/workclass"})


def _strip_comment(line: str) -> str:
    in_single = False
    in_double = False
    escaped = False
    for idx, ch in enumerate(line):
        if escaped:
            escaped = False
            continue
        if in_double and ch == "\\":
            escaped = True
            continue
        if ch == "'" and not in_double:
            in_single = not in_single
        elif ch == '"' and not in_single:
            in_double = not in_double
        elif ch == "#" and not in_single and not in_double:
            if idx == 0 or line[idx - 1].isspace():
                return line[:idx]
    return line


def _parse_scalar(raw: str) -> Any:
    val = raw.strip()
    if not val:
        return None
    if len(val) >= 2 and val[0] == "'" and val[-1] == "'":
        return val[1:-1].replace("''", "'")
    if len(val) >= 2 and val[0] == '"' and val[-1] == '"':
        # Decode standard double-quoted escapes (\\, \", \n, \t).
        out: list[str] = []
        i = 1
        end = len(val) - 1
        while i < end:
            if val[i] == "\\" and i + 1 < end:
                nxt = val[i + 1]
                out.append({"n": "\n", "t": "\t", "r": "\r", "\\": "\\", '"': '"'}.get(nxt, nxt))
                i += 2
            else:
                out.append(val[i])
                i += 1
        return "".join(out)
    low = val.lower()
    if low == "true":
        return True
    if low == "false":
        return False
    if low in ("null", "~"):
        return None
    if val.isdigit() or (val.startswith("-") and val[1:].isdigit()):
        return int(val)
    return val


def _split_key_value(content: str) -> tuple[str, str] | None:
    in_single = False
    in_double = False
    escaped = False
    for idx, ch in enumerate(content):
        if escaped:
            escaped = False
            continue
        if in_double and ch == "\\":
            escaped = True
            continue
        if ch == "'" and not in_double:
            in_single = not in_single
        elif ch == '"' and not in_single:
            in_double = not in_double
        elif ch == ":" and not in_single and not in_double:
            if idx + 1 == len(content) or content[idx + 1].isspace():
                return content[:idx].strip(), content[idx + 1 :].strip()
    return None


def parse_simple_yaml(text: str) -> Any:
    """Parse block-style YAML (mappings, sequences, scalars) using stdlib only."""
    tokens: list[tuple[int, str]] = []
    for raw_line in text.splitlines():
        cleaned = _strip_comment(raw_line).rstrip()
        if not cleaned.strip():
            continue
        indent = len(cleaned) - len(cleaned.lstrip(" "))
        if "\t" in cleaned[:indent]:
            raise ValueError(f"tabs not allowed in YAML indentation: {raw_line!r}")
        tokens.append((indent, cleaned[indent:]))

    if not tokens:
        return {}

    def parse_block(idx: int, min_indent: int) -> tuple[Any, int]:
        indent, content = tokens[idx]
        if indent < min_indent:
            return None, idx
        if content == "-" or content.startswith("- "):
            return parse_seq(idx, indent)
        return parse_map(idx, indent)

    def parse_seq(idx: int, seq_indent: int) -> tuple[list[Any], int]:
        items: list[Any] = []
        while idx < len(tokens):
            indent, content = tokens[idx]
            if indent < seq_indent:
                break
            if indent > seq_indent or not (content == "-" or content.startswith("- ")):
                break
            rest = content[2:].lstrip(" ") if content.startswith("- ") else ""
            if not rest:
                idx += 1
                if idx < len(tokens) and tokens[idx][0] > seq_indent:
                    val, idx = parse_block(idx, seq_indent + 1)
                    items.append(val)
                else:
                    items.append(None)
                continue
            kv = _split_key_value(rest)
            if kv is not None:
                key, val_str = kv
                item_indent = seq_indent + (len(content) - len(rest))
                entry: dict[str, Any] = {}
                if val_str:
                    entry[key] = _parse_scalar(val_str)
                    idx += 1
                else:
                    idx += 1
                    if idx < len(tokens) and tokens[idx][0] > item_indent:
                        val, idx = parse_block(idx, item_indent + 1)
                        entry[key] = val
                    else:
                        entry[key] = None
                while idx < len(tokens) and tokens[idx][0] == item_indent:
                    nxt_content = tokens[idx][1]
                    if nxt_content == "-" or nxt_content.startswith("- "):
                        break
                    sub_kv = _split_key_value(nxt_content)
                    if sub_kv is None:
                        raise ValueError(f"expected mapping entry in sequence item: {nxt_content!r}")
                    sk, sv = sub_kv
                    if sv:
                        entry[sk] = _parse_scalar(sv)
                        idx += 1
                    else:
                        idx += 1
                        if idx < len(tokens) and tokens[idx][0] > item_indent:
                            val, idx = parse_block(idx, item_indent + 1)
                            entry[sk] = val
                        else:
                            entry[sk] = None
                items.append(entry)
            else:
                items.append(_parse_scalar(rest))
                idx += 1
        return items, idx

    def parse_map(idx: int, map_indent: int) -> tuple[dict[str, Any], int]:
        mapping: dict[str, Any] = {}
        while idx < len(tokens):
            indent, content = tokens[idx]
            if indent < map_indent:
                break
            if indent > map_indent:
                raise ValueError(f"unexpected indentation in mapping: {content!r}")
            if content == "-" or content.startswith("- "):
                break
            kv = _split_key_value(content)
            if kv is None:
                raise ValueError(f"expected key: value in mapping: {content!r}")
            key, val_str = kv
            if val_str:
                mapping[key] = _parse_scalar(val_str)
                idx += 1
            else:
                idx += 1
                if idx < len(tokens) and tokens[idx][0] > map_indent:
                    val, idx = parse_block(idx, map_indent + 1)
                    mapping[key] = val
                else:
                    mapping[key] = None
        return mapping, idx

    parsed, end_idx = parse_block(0, 0)
    if end_idx != len(tokens):
        raise ValueError(f"unparsed trailing YAML starting at {tokens[end_idx]!r}")
    return parsed


def discover_go_modules(root: pathlib.Path) -> list[str]:
    """Return sorted relative directory paths for all Go modules in the repo."""
    out = subprocess.check_output(
        ["git", "-C", str(root), "ls-files", "--cached", "--others", "--exclude-standard", "*go.mod"],
        text=True,
    )
    modules: set[str] = set()
    for line in out.splitlines():
        rel = line.strip()
        if not rel or pathlib.Path(rel).name != "go.mod":
            continue
        mod_dir = str(pathlib.Path(rel).parent)
        if mod_dir == ".":
            continue
        modules.add(mod_dir)
    return sorted(modules)


def _normalize_exclusions(rules: Any) -> list[dict[str, Any]]:
    if not isinstance(rules, list):
        return []
    normalized: list[dict[str, Any]] = []
    for rule in rules:
        if not isinstance(rule, dict):
            normalized.append({"_invalid": rule})
            continue
        copy = dict(rule)
        if isinstance(copy.get("linters"), list):
            copy["linters"] = sorted(copy["linters"])
        normalized.append(copy)
    return normalized


def _check_depguard(mod: str, cfg: dict[str, Any], errors: list[str]) -> None:
    linters = cfg.get("linters") or {}
    enabled = set(linters.get("enable") or [])
    if "depguard" not in enabled:
        errors.append(f"{mod}: depguard must be enabled in linters.enable")
        return
    settings = linters.get("settings") or {}
    depguard = settings.get("depguard") or {}
    rules = depguard.get("rules") or {}
    if not isinstance(rules, dict):
        errors.append(f"{mod}: linters.settings.depguard.rules must be a mapping")
        return

    if mod == "pkg/workclass":
        rule = rules.get("stdlib-only")
        if not isinstance(rule, dict):
            errors.append(f"{mod}: missing depguard rule 'stdlib-only'")
            return
        if rule.get("list-mode") != "strict":
            errors.append(f"{mod}: depguard 'stdlib-only' must set list-mode: strict")
        allow = set(rule.get("allow") or [])
        expected_allow = {"$gostd", "github.com/ortusnova/agentic-orchestration/pkg/workclass"}
        if allow != expected_allow:
            errors.append(f"{mod}: depguard 'stdlib-only' allow={sorted(allow)}, want {sorted(expected_allow)}")

    elif mod == "worker-daemon":
        rule = rules.get("machine-no-workclass")
        if not isinstance(rule, dict):
            errors.append(f"{mod}: missing depguard rule 'machine-no-workclass'")
            return
        denied = {d.get("pkg") for d in (rule.get("deny") or []) if isinstance(d, dict)}
        if "github.com/ortusnova/agentic-orchestration/pkg/workclass" not in denied:
            errors.append(f"{mod}: depguard 'machine-no-workclass' must deny pkg/workclass")

    elif mod == "control-plane":
        for req_rule in (
            "core-services-no-http",
            "admin-cli-no-http",
            "no-sql-outside-store",
            "no-sql-drivers-outside-store-root",
        ):
            if not isinstance(rules.get(req_rule), dict):
                errors.append(f"{mod}: missing depguard rule '{req_rule}'")

        for http_rule in ("core-services-no-http", "admin-cli-no-http"):
            rule = rules.get(http_rule) or {}
            denied = {d.get("pkg") for d in (rule.get("deny") or []) if isinstance(d, dict)}
            for pkg in ("net/http", "github.com/ortusnova/agentic-orchestration/control-plane/internal/api/http"):
                if pkg not in denied:
                    errors.append(f"{mod}: depguard '{http_rule}' must deny {pkg}")

        sql_rule = rules.get("no-sql-outside-store") or {}
        sql_denied = {d.get("pkg") for d in (sql_rule.get("deny") or []) if isinstance(d, dict)}
        if "database/sql" not in sql_denied:
            errors.append(f"{mod}: depguard 'no-sql-outside-store' must deny database/sql")
        sql_files = set(sql_rule.get("files") or [])
        if "!**/internal/api/store/**/*.go" in sql_files:
            errors.append(f"{mod}: depguard 'no-sql-outside-store' must not broadly exempt !**/internal/api/store/**/*.go")

        drv_rule = rules.get("no-sql-drivers-outside-store-root") or {}
        drv_denied = {d.get("pkg") for d in (drv_rule.get("deny") or []) if isinstance(d, dict)}
        for pkg in ("github.com/jackc/pgx/v5", "modernc.org/sqlite"):
            if pkg not in drv_denied:
                errors.append(f"{mod}: depguard 'no-sql-drivers-outside-store-root' must deny {pkg}")
        drv_files = set(drv_rule.get("files") or [])
        for forbidden_exempt in (
            "!**/internal/api/store/**/*.go",
            "!**/internal/api/store/tenant/*.go",
            "!**/internal/api/store/system/*.go",
        ):
            if forbidden_exempt in drv_files:
                errors.append(
                    f"{mod}: depguard 'no-sql-drivers-outside-store-root' must not exempt {forbidden_exempt}"
                )


def check_module_config(root: pathlib.Path, mod: str) -> list[str]:
    errors: list[str] = []
    cfg_path = root / mod / ".golangci.yml"
    if not cfg_path.is_file():
        return [f"{mod}: missing .golangci.yml"]

    try:
        cfg = parse_simple_yaml(cfg_path.read_text(encoding="utf-8"))
    except Exception as exc:  # noqa: BLE001
        return [f"{mod}/.golangci.yml: YAML parse error: {exc}"]

    if not isinstance(cfg, dict):
        return [f"{mod}/.golangci.yml: top-level document must be a mapping"]

    if str(cfg.get("version")) != "2":
        errors.append(f"{mod}: version must be \"2\" (got {cfg.get('version')!r})")

    linters = cfg.get("linters")
    if not isinstance(linters, dict):
        return errors + [f"{mod}: missing linters section"]

    if linters.get("default") != "standard":
        errors.append(f"{mod}: linters.default must be 'standard' (got {linters.get('default')!r})")

    enabled = set(linters.get("enable") or [])
    missing_linters = sorted(REQUIRED_BASELINE_LINTERS - enabled)
    if missing_linters:
        errors.append(f"{mod}: missing required baseline linters: {', '.join(missing_linters)}")

    settings = linters.get("settings") or {}
    if not isinstance(settings, dict):
        errors.append(f"{mod}: missing linters.settings section")
        settings = {}

    # errcheck
    errcheck = settings.get("errcheck") or {}
    if errcheck.get("check-type-assertions") is not True:
        errors.append(f"{mod}: linters.settings.errcheck.check-type-assertions must be true")
    if errcheck.get("exclude-functions"):
        errors.append(f"{mod}: linters.settings.errcheck.exclude-functions must not weaken errcheck")

    # exhaustive
    exhaustive = settings.get("exhaustive") or {}
    if exhaustive.get("default-signifies-exhaustive") is not True:
        errors.append(f"{mod}: linters.settings.exhaustive.default-signifies-exhaustive must be true")

    # forbidigo
    forbidigo = settings.get("forbidigo") or {}
    if forbidigo.get("analyze-types") is not True:
        errors.append(f"{mod}: linters.settings.forbidigo.analyze-types must be true")
    forbid_patterns = {
        entry.get("pattern")
        for entry in (forbidigo.get("forbid") or [])
        if isinstance(entry, dict) and entry.get("pattern")
    }
    missing_forbid = sorted(REQUIRED_FORBIDIGO_PATTERNS - forbid_patterns)
    if missing_forbid:
        errors.append(f"{mod}: missing required forbidigo patterns: {', '.join(missing_forbid)}")

    # govet
    govet = settings.get("govet") or {}
    if "unusedwrite" not in set(govet.get("enable") or []):
        errors.append(f"{mod}: linters.settings.govet.enable must include 'unusedwrite'")

    # modernize
    modernize = settings.get("modernize") or {}
    if modernize.get("disable") != ["omitzero"]:
        errors.append(f"{mod}: linters.settings.modernize.disable must be ['omitzero'] (got {modernize.get('disable')!r})")

    # nolintlint
    nolintlint = settings.get("nolintlint") or {}
    if nolintlint.get("require-specific") is not True:
        errors.append(f"{mod}: linters.settings.nolintlint.require-specific must be true")
    if nolintlint.get("require-explanation") is not True:
        errors.append(f"{mod}: linters.settings.nolintlint.require-explanation must be true")
    if nolintlint.get("allow-unused") is not False:
        errors.append(f"{mod}: linters.settings.nolintlint.allow-unused must be false")

    # sloglint
    sloglint = settings.get("sloglint") or {}
    if sloglint.get("attr-only") is not True:
        errors.append(f"{mod}: linters.settings.sloglint.attr-only must be true")
    if sloglint.get("static-msg") is not True:
        errors.append(f"{mod}: linters.settings.sloglint.static-msg must be true")
    if sloglint.get("key-naming-case") != "snake":
        errors.append(f"{mod}: linters.settings.sloglint.key-naming-case must be 'snake'")

    # exclusions: lock strictly to the canonical _test.go rules so no module can silently exempt prod files.
    exclusions = linters.get("exclusions") or {}
    got_rules = _normalize_exclusions(exclusions.get("rules"))
    want_rules = _normalize_exclusions(ALLOWED_EXCLUSION_RULES)
    if got_rules != want_rules:
        errors.append(
            f"{mod}: linters.exclusions.rules drifted from canonical baseline\n"
            f"    got:  {got_rules}\n"
            f"    want: {want_rules}"
        )

    # formatters
    formatters = cfg.get("formatters") or {}
    fmt_enabled = set(formatters.get("enable") or [])
    if not {"gofmt", "goimports"}.issubset(fmt_enabled):
        errors.append(f"{mod}: formatters.enable must include gofmt and goimports")
    local_prefixes = ((formatters.get("settings") or {}).get("goimports") or {}).get("local-prefixes") or []
    if "github.com/ortusnova/agentic-orchestration" not in local_prefixes:
        errors.append(f"{mod}: formatters.settings.goimports.local-prefixes must include github.com/ortusnova/agentic-orchestration")

    # issues
    issues = cfg.get("issues") or {}
    if issues.get("max-issues-per-linter") != 0 or issues.get("max-same-issues") != 0:
        errors.append(f"{mod}: issues.max-issues-per-linter and issues.max-same-issues must both be 0")

    # module-specific depguard rules
    if mod in DEPGUARD_MODULES:
        _check_depguard(mod, cfg, errors)

    return errors


def main() -> int:
    root = pathlib.Path(__file__).resolve().parents[2]
    modules = discover_go_modules(root)
    if not modules:
        print("FAIL: discovered 0 Go modules in repository", file=sys.stderr)
        return 1

    errors: list[str] = []
    for mod in modules:
        errors.extend(check_module_config(root, mod))

    if errors:
        print("FAIL: .golangci.yml parity check failed:", file=sys.stderr)
        for err in errors:
            print(f"  - {err}", file=sys.stderr)
        return 1

    print(
        f"golangci-parity: ok ({len(modules)} Go modules verified against canonical baseline: "
        f"{', '.join(modules)})"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
