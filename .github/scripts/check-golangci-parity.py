#!/usr/bin/env python3
"""Fail-closed parity guard for .golangci.yml across all Go modules.

Verifies that every Go module in the repository declares a .golangci.yml that
enforces the canonical v2 linter baseline, exact key allowlists at every level,
strict exclusion bounds, formatter configuration, and exact module-specific
depguard architecture rules so no individual module can drift or silently
weaken linting.
"""

from __future__ import annotations

import pathlib
import subprocess
import sys
from typing import Any

REQUIRED_BASELINE_LINTERS = frozenset(
    {
        "bodyclose",
        "contextcheck",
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
        "spancheck",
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

ALLOWED_TOP_LEVEL_KEYS = frozenset({"version", "linters", "formatters", "issues"})
ALLOWED_LINTERS_KEYS = frozenset({"default", "enable", "settings", "exclusions"})
ALLOWED_EXCLUSIONS_KEYS = frozenset({"rules"})
ALLOWED_BASELINE_SETTINGS_KEYS = frozenset(
    {
        "errcheck",
        "exhaustive",
        "forbidigo",
        "govet",
        "modernize",
        "nolintlint",
        "sloglint",
    }
)
ALLOWED_FORMATTERS_KEYS = frozenset({"enable", "settings"})
ALLOWED_ISSUES_KEYS = frozenset({"max-issues-per-linter", "max-same-issues"})

DEPGUARD_MODULES = frozenset({"control-plane", "worker-daemon", "pkg/httpx", "pkg/secret", "pkg/workclass"})

EXPECTED_DEPGUARD_RULES: dict[str, dict[str, dict[str, Any]]] = {
    "pkg/httpx": {
        "stdlib-only": {
            "keys": frozenset({"list-mode", "files", "allow"}),
            "list-mode": "strict",
            "files": frozenset({"**/*.go"}),
            "allow": frozenset(
                {
                    "$gostd",
                    "github.com/ortusnova/agentic-orchestration/pkg/httpx",
                }
            ),
        },
    },
    "pkg/secret": {
        "stdlib-only": {
            "keys": frozenset({"list-mode", "files", "allow"}),
            "list-mode": "strict",
            "files": frozenset({"**/*.go"}),
            "allow": frozenset(
                {
                    "$gostd",
                    "github.com/ortusnova/agentic-orchestration/pkg/secret",
                }
            ),
        },
    },
    "pkg/workclass": {
        "stdlib-only": {
            "keys": frozenset({"list-mode", "files", "allow"}),
            "list-mode": "strict",
            "files": frozenset({"**/*.go"}),
            "allow": frozenset(
                {
                    "$gostd",
                    "github.com/ortusnova/agentic-orchestration/pkg/workclass",
                }
            ),
        },
    },
    "worker-daemon": {
        "machine-no-workclass": {
            "keys": frozenset({"files", "deny"}),
            "files": frozenset(
                {
                    "**/internal/machine/*.go",
                    "**/internal/machine/**/*.go",
                }
            ),
            "deny": frozenset(
                {
                    "github.com/ortusnova/agentic-orchestration/pkg/workclass",
                }
            ),
        },
        "hatchet-protocol-encapsulation": {
            "keys": frozenset({"files", "deny"}),
            "files": frozenset(
                {
                    "**/*.go",
                    "!**/internal/hatchet/*.go",
                    "!**/internal/hatchet/**/*.go",
                    "!**/internal/hatchetprotocol/*.go",
                    "!**/internal/hatchetprotocol/**/*.go",
                }
            ),
            "deny": frozenset(
                {
                    "github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchetprotocol",
                    "google.golang.org/grpc",
                }
            ),
        },
        "hatchet-no-deliverable": {
            "keys": frozenset({"files", "deny"}),
            "files": frozenset(
                {
                    "**/internal/hatchet/*.go",
                    "**/internal/hatchet/**/*.go",
                    "!$test",
                }
            ),
            "deny": frozenset(
                {
                    "github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable",
                }
            ),
        },
    },
    "control-plane": {
        "core-services-no-http": {
            "keys": frozenset({"files", "deny"}),
            "files": frozenset(
                {
                    "**/internal/api/service/*.go",
                    "**/internal/api/service/**/*.go",
                    "!$test",
                }
            ),
            "deny": frozenset(
                {
                    "net/http",
                    "github.com/ortusnova/agentic-orchestration/control-plane/internal/api/http",
                }
            ),
        },
        "admin-cli-no-http": {
            "keys": frozenset({"files", "deny"}),
            "files": frozenset(
                {
                    "**/internal/admin/*.go",
                    "**/internal/admin/**/*.go",
                    "!$test",
                }
            ),
            "deny": frozenset(
                {
                    "net/http",
                    "github.com/ortusnova/agentic-orchestration/control-plane/internal/api/http",
                }
            ),
        },
        "no-sql-outside-store": {
            "keys": frozenset({"files", "deny"}),
            "files": frozenset(
                {
                    "**/*.go",
                    "!**/internal/api/store/*.go",
                    "!**/internal/api/store/tenant/*.go",
                    "!**/internal/api/store/system/*.go",
                    "!$test",
                }
            ),
            "deny": frozenset({"database/sql"}),
        },
        "no-sql-drivers-outside-store-root": {
            "keys": frozenset({"files", "deny"}),
            "files": frozenset(
                {
                    "**/*.go",
                    "!**/internal/api/store/*.go",
                    "!$test",
                }
            ),
            "deny": frozenset(
                {
                    "github.com/jackc/pgx/v5",
                    "modernc.org/sqlite",
                }
            ),
        },
        "no-authtest-in-prod": {
            "keys": frozenset({"files", "deny"}),
            "files": frozenset(
                {
                    "**/*.go",
                    "!$test",
                }
            ),
            "deny": frozenset(
                {
                    "github.com/ortusnova/agentic-orchestration/control-plane/internal/authtest",
                }
            ),
        },
        "http-no-direct-store-repos": {
            "keys": frozenset({"files", "deny"}),
            "files": frozenset(
                {
                    "**/internal/api/http/*.go",
                    "**/internal/api/http/**/*.go",
                    "!$test",
                }
            ),
            "deny": frozenset(
                {
                    "github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store/tenant",
                    "github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store/system",
                }
            ),
        },
        "domain-stdlib-only": {
            "keys": frozenset({"list-mode", "files", "allow", "deny"}),
            "list-mode": "strict",
            "files": frozenset(
                {
                    "**/internal/api/domain/*.go",
                    "**/internal/api/domain/**/*.go",
                    "!$test",
                }
            ),
            "allow": frozenset({"$gostd"}),
            "deny": frozenset({"database/sql", "net/http"}),
        },
    },
}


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
        # Reject trailing unquoted junk or multiple quoted segments.
        inner = val[1:-1]
        if "'" in inner.replace("''", ""):
            raise ValueError(f"invalid single-quoted YAML scalar: {raw!r}")
        return inner.replace("''", "'")
    if len(val) >= 2 and val[0] == '"' and val[-1] == '"':
        out: list[str] = []
        i = 1
        end = len(val) - 1
        while i < end:
            if val[i] == "\\" and i + 1 < end:
                nxt = val[i + 1]
                out.append({"n": "\n", "t": "\t", "r": "\r", "\\": "\\", '"': '"'}.get(nxt, nxt))
                i += 2
            elif val[i] == '"':
                raise ValueError(f"invalid double-quoted YAML scalar: {raw!r}")
            else:
                out.append(val[i])
                i += 1
        return "".join(out)

    # Unquoted scalar: reject flow collections, anchors/aliases, tags, and block scalars
    # so there is zero parser-differential risk against yaml.v3.
    if val[0] in "[{":
        raise ValueError(f"flow-style YAML collections are forbidden; use canonical block style: {raw!r}")
    if val[-1] in "]}":
        raise ValueError(f"flow-style YAML collections are forbidden; use canonical block style: {raw!r}")
    if val[0] in "&*|>!%":
        raise ValueError(f"unsupported YAML construct (anchor/alias/tag/block scalar): {raw!r}")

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


def _parse_key(raw: str) -> str:
    val = _parse_scalar(raw)
    if not isinstance(val, str) or not val:
        raise ValueError(f"YAML mapping key must be a non-empty string: {raw!r}")
    if val == "<<":
        raise ValueError("YAML merge keys ('<<') are forbidden")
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
    """Parse strict canonical block-style YAML using stdlib only.

    Fails closed on duplicate keys, flow-style collections (`[...]`/`{...}`),
    anchors/aliases, merge keys, multi-document markers, and block scalars to
    eliminate parser-differential bypasses against yaml.v3.
    """
    tokens: list[tuple[int, str]] = []
    for raw_line in text.splitlines():
        cleaned = _strip_comment(raw_line).rstrip()
        if not cleaned.strip():
            continue
        indent = len(cleaned) - len(cleaned.lstrip(" "))
        if "\t" in cleaned[:indent]:
            raise ValueError(f"tabs not allowed in YAML indentation: {raw_line!r}")
        stripped = cleaned[indent:]
        if stripped in ("---", "...") or stripped.startswith("--- ") or stripped.startswith("... "):
            raise ValueError(f"multi-document YAML markers are forbidden: {raw_line!r}")
        if stripped[0] in "[{":
            raise ValueError(f"flow-style YAML collections are forbidden; use canonical block style: {raw_line!r}")
        tokens.append((indent, stripped))

    if not tokens:
        return {}

    def _set_unique(mapping: dict[str, Any], key: str, value: Any) -> None:
        if key in mapping:
            raise ValueError(f"duplicate YAML key: {key!r}")
        mapping[key] = value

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
            if rest[0] in "[{":
                raise ValueError(
                    f"flow-style YAML collections are forbidden; use canonical block style: {content!r}"
                )
            kv = _split_key_value(rest)
            if kv is not None:
                raw_key, val_str = kv
                key = _parse_key(raw_key)
                item_indent = seq_indent + (len(content) - len(rest))
                entry: dict[str, Any] = {}
                if val_str:
                    _set_unique(entry, key, _parse_scalar(val_str))
                    idx += 1
                else:
                    idx += 1
                    if idx < len(tokens) and tokens[idx][0] > item_indent:
                        val, idx = parse_block(idx, item_indent + 1)
                        _set_unique(entry, key, val)
                    else:
                        _set_unique(entry, key, None)
                while idx < len(tokens) and tokens[idx][0] == item_indent:
                    nxt_content = tokens[idx][1]
                    if nxt_content == "-" or nxt_content.startswith("- "):
                        break
                    sub_kv = _split_key_value(nxt_content)
                    if sub_kv is None:
                        raise ValueError(f"expected mapping entry in sequence item: {nxt_content!r}")
                    sk = _parse_key(sub_kv[0])
                    sv = sub_kv[1]
                    if sv:
                        _set_unique(entry, sk, _parse_scalar(sv))
                        idx += 1
                    else:
                        idx += 1
                        if idx < len(tokens) and tokens[idx][0] > item_indent:
                            val, idx = parse_block(idx, item_indent + 1)
                            _set_unique(entry, sk, val)
                        else:
                            _set_unique(entry, sk, None)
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
            key = _parse_key(kv[0])
            val_str = kv[1]
            if val_str:
                _set_unique(mapping, key, _parse_scalar(val_str))
                idx += 1
            else:
                idx += 1
                if idx < len(tokens) and tokens[idx][0] > map_indent:
                    val, idx = parse_block(idx, map_indent + 1)
                    _set_unique(mapping, key, val)
                else:
                    _set_unique(mapping, key, None)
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


def _check_exact_keys(
    mod: str,
    section: str,
    mapping: Any,
    expected_keys: frozenset[str],
    errors: list[str],
) -> bool:
    if not isinstance(mapping, dict):
        errors.append(f"{mod}: {section} must be a mapping")
        return False
    actual = frozenset(mapping.keys())
    unknown = sorted(actual - expected_keys)
    missing = sorted(expected_keys - actual)
    if unknown:
        errors.append(f"{mod}: {section} contains disallowed key(s): {', '.join(unknown)}")
    if missing:
        errors.append(f"{mod}: {section} missing required key(s): {', '.join(missing)}")
    return not unknown and not missing


def _check_str_list(mod: str, field: str, val: Any, errors: list[str]) -> list[str] | None:
    if not isinstance(val, list) or not all(isinstance(x, str) and x for x in val):
        errors.append(f"{mod}: {field} must be a list of non-empty strings")
        return None
    if len(set(val)) != len(val):
        errors.append(f"{mod}: {field} contains duplicate entries")
        return None
    return val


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
    depguard = settings.get("depguard")
    if not _check_exact_keys(mod, "linters.settings.depguard", depguard, frozenset({"rules"}), errors):
        return

    rules = depguard.get("rules")
    expected_rules = EXPECTED_DEPGUARD_RULES[mod]
    if not isinstance(rules, dict):
        errors.append(f"{mod}: linters.settings.depguard.rules must be a mapping")
        return

    missing_rules = sorted(set(expected_rules.keys()) - set(rules.keys()))
    if missing_rules:
        errors.append(f"{mod}: missing required depguard rule(s): {', '.join(missing_rules)}")

    for rule_name, spec in expected_rules.items():
        rule = rules.get(rule_name)
        section = f"linters.settings.depguard.rules.{rule_name}"
        if not _check_exact_keys(mod, section, rule, spec["keys"], errors):
            continue

        files_list = _check_str_list(mod, f"{section}.files", rule.get("files"), errors)
        if files_list is not None and frozenset(files_list) != spec["files"]:
            errors.append(
                f"{mod}: {section}.files drifted: got={sorted(files_list)}, want={sorted(spec['files'])}"
            )

        if "list-mode" in spec and rule.get("list-mode") != spec["list-mode"]:
            errors.append(
                f"{mod}: {section}.list-mode must be {spec['list-mode']!r} (got {rule.get('list-mode')!r})"
            )

        if "allow" in spec:
            allow_list = _check_str_list(mod, f"{section}.allow", rule.get("allow"), errors)
            if allow_list is not None and frozenset(allow_list) != spec["allow"]:
                errors.append(
                    f"{mod}: {section}.allow drifted: got={sorted(allow_list)}, want={sorted(spec['allow'])}"
                )

        if "deny" in spec:
            deny_entries = rule.get("deny")
            if not isinstance(deny_entries, list) or not deny_entries:
                errors.append(f"{mod}: {section}.deny must be a non-empty list")
                continue
            denied_pkgs: list[str] = []
            for idx, entry in enumerate(deny_entries):
                entry_sec = f"{section}.deny[{idx}]"
                if not _check_exact_keys(mod, entry_sec, entry, frozenset({"pkg", "desc"}), errors):
                    continue
                pkg = entry.get("pkg")
                desc = entry.get("desc")
                if not isinstance(pkg, str) or not pkg:
                    errors.append(f"{mod}: {entry_sec}.pkg must be a non-empty string")
                    continue
                if not isinstance(desc, str) or not desc.strip():
                    errors.append(f"{mod}: {entry_sec}.desc must be a non-empty explanation")
                    continue
                denied_pkgs.append(pkg)
            if len(set(denied_pkgs)) != len(denied_pkgs):
                errors.append(f"{mod}: {section}.deny contains duplicate pkg entries")
            elif frozenset(denied_pkgs) != spec["deny"]:
                errors.append(
                    f"{mod}: {section}.deny packages drifted: got={sorted(denied_pkgs)}, want={sorted(spec['deny'])}"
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

    # Top-level exact key allowlist (forbids run.tests: false, etc.).
    _check_exact_keys(mod, "top-level", cfg, ALLOWED_TOP_LEVEL_KEYS, errors)

    if str(cfg.get("version")) != "2":
        errors.append(f"{mod}: version must be \"2\" (got {cfg.get('version')!r})")

    # linters section exact key allowlist (forbids linters.disable, etc.).
    linters = cfg.get("linters")
    if not isinstance(linters, dict):
        return errors + [f"{mod}: missing linters section"]
    _check_exact_keys(mod, "linters", linters, ALLOWED_LINTERS_KEYS, errors)

    if linters.get("default") != "standard":
        errors.append(f"{mod}: linters.default must be 'standard' (got {linters.get('default')!r})")

    enabled_list = _check_str_list(mod, "linters.enable", linters.get("enable"), errors)
    if enabled_list is not None:
        enabled = frozenset(enabled_list)
        missing_linters = sorted(REQUIRED_BASELINE_LINTERS - enabled)
        if missing_linters:
            errors.append(f"{mod}: missing required baseline linters: {', '.join(missing_linters)}")

    # linters.settings exact key allowlist (forbids gosec.excludes, etc.).
    settings = linters.get("settings")
    expected_settings_keys = (
        ALLOWED_BASELINE_SETTINGS_KEYS | {"depguard"}
        if mod in DEPGUARD_MODULES
        else ALLOWED_BASELINE_SETTINGS_KEYS
    )
    if isinstance(settings, dict):
        _check_exact_keys(mod, "linters.settings", settings, expected_settings_keys, errors)
    else:
        errors.append(f"{mod}: missing linters.settings section")
        settings = {}

    # errcheck
    errcheck = settings.get("errcheck")
    if _check_exact_keys(mod, "linters.settings.errcheck", errcheck, frozenset({"check-type-assertions"}), errors):
        if errcheck.get("check-type-assertions") is not True:
            errors.append(f"{mod}: linters.settings.errcheck.check-type-assertions must be true")

    # exhaustive
    exhaustive = settings.get("exhaustive")
    if _check_exact_keys(
        mod, "linters.settings.exhaustive", exhaustive, frozenset({"default-signifies-exhaustive"}), errors
    ):
        if exhaustive.get("default-signifies-exhaustive") is not True:
            errors.append(f"{mod}: linters.settings.exhaustive.default-signifies-exhaustive must be true")

    # forbidigo
    forbidigo = settings.get("forbidigo")
    if _check_exact_keys(
        mod, "linters.settings.forbidigo", forbidigo, frozenset({"analyze-types", "forbid"}), errors
    ):
        if forbidigo.get("analyze-types") is not True:
            errors.append(f"{mod}: linters.settings.forbidigo.analyze-types must be true")
        forbid_list = forbidigo.get("forbid")
        if not isinstance(forbid_list, list) or not forbid_list:
            errors.append(f"{mod}: linters.settings.forbidigo.forbid must be a non-empty list")
        else:
            forbid_patterns: set[str] = set()
            for idx, entry in enumerate(forbid_list):
                if not isinstance(entry, dict):
                    errors.append(f"{mod}: linters.settings.forbidigo.forbid[{idx}] must be a mapping")
                    continue
                extra = sorted(set(entry.keys()) - {"pattern", "msg"})
                if extra:
                    errors.append(
                        f"{mod}: linters.settings.forbidigo.forbid[{idx}] contains disallowed key(s): {', '.join(extra)}"
                    )
                pat = entry.get("pattern")
                if not isinstance(pat, str) or not pat:
                    errors.append(f"{mod}: linters.settings.forbidigo.forbid[{idx}].pattern must be a non-empty string")
                    continue
                forbid_patterns.add(pat)
            missing_forbid = sorted(REQUIRED_FORBIDIGO_PATTERNS - forbid_patterns)
            if missing_forbid:
                errors.append(f"{mod}: missing required forbidigo patterns: {', '.join(missing_forbid)}")

    # govet
    govet = settings.get("govet")
    if _check_exact_keys(mod, "linters.settings.govet", govet, frozenset({"enable"}), errors):
        govet_enable = _check_str_list(mod, "linters.settings.govet.enable", govet.get("enable"), errors)
        if govet_enable is not None and "unusedwrite" not in set(govet_enable):
            errors.append(f"{mod}: linters.settings.govet.enable must include 'unusedwrite'")

    # modernize
    modernize = settings.get("modernize")
    if _check_exact_keys(mod, "linters.settings.modernize", modernize, frozenset({"disable"}), errors):
        if modernize.get("disable") != ["omitzero"]:
            errors.append(
                f"{mod}: linters.settings.modernize.disable must be ['omitzero'] (got {modernize.get('disable')!r})"
            )

    # nolintlint
    nolintlint = settings.get("nolintlint")
    if _check_exact_keys(
        mod,
        "linters.settings.nolintlint",
        nolintlint,
        frozenset({"require-specific", "require-explanation", "allow-unused"}),
        errors,
    ):
        if nolintlint.get("require-specific") is not True:
            errors.append(f"{mod}: linters.settings.nolintlint.require-specific must be true")
        if nolintlint.get("require-explanation") is not True:
            errors.append(f"{mod}: linters.settings.nolintlint.require-explanation must be true")
        if nolintlint.get("allow-unused") is not False:
            errors.append(f"{mod}: linters.settings.nolintlint.allow-unused must be false")

    # sloglint
    sloglint = settings.get("sloglint")
    if _check_exact_keys(
        mod,
        "linters.settings.sloglint",
        sloglint,
        frozenset({"attr-only", "static-msg", "key-naming-case"}),
        errors,
    ):
        if sloglint.get("attr-only") is not True:
            errors.append(f"{mod}: linters.settings.sloglint.attr-only must be true")
        if sloglint.get("static-msg") is not True:
            errors.append(f"{mod}: linters.settings.sloglint.static-msg must be true")
        if sloglint.get("key-naming-case") != "snake":
            errors.append(f"{mod}: linters.settings.sloglint.key-naming-case must be 'snake'")

    # exclusions exact key allowlist (forbids paths, paths-except, presets, generated, etc.)
    exclusions = linters.get("exclusions")
    if _check_exact_keys(mod, "linters.exclusions", exclusions, ALLOWED_EXCLUSIONS_KEYS, errors):
        got_rules = _normalize_exclusions(exclusions.get("rules"))
        want_rules = _normalize_exclusions(ALLOWED_EXCLUSION_RULES)
        if got_rules != want_rules:
            errors.append(
                f"{mod}: linters.exclusions.rules drifted from canonical baseline\n"
                f"    got:  {got_rules}\n"
                f"    want: {want_rules}"
            )

    # formatters exact key allowlist
    formatters = cfg.get("formatters")
    if _check_exact_keys(mod, "formatters", formatters, ALLOWED_FORMATTERS_KEYS, errors):
        fmt_enabled = _check_str_list(mod, "formatters.enable", formatters.get("enable"), errors)
        if fmt_enabled is not None and not {"gofmt", "goimports"}.issubset(set(fmt_enabled)):
            errors.append(f"{mod}: formatters.enable must include gofmt and goimports")
        fmt_settings = formatters.get("settings")
        if _check_exact_keys(mod, "formatters.settings", fmt_settings, frozenset({"goimports"}), errors):
            goimports = fmt_settings.get("goimports")
            if _check_exact_keys(mod, "formatters.settings.goimports", goimports, frozenset({"local-prefixes"}), errors):
                local_prefixes = _check_str_list(
                    mod, "formatters.settings.goimports.local-prefixes", goimports.get("local-prefixes"), errors
                )
                if local_prefixes is not None and "github.com/ortusnova/agentic-orchestration" not in local_prefixes:
                    errors.append(
                        f"{mod}: formatters.settings.goimports.local-prefixes must include github.com/ortusnova/agentic-orchestration"
                    )

    # issues exact key allowlist
    issues = cfg.get("issues")
    if _check_exact_keys(mod, "issues", issues, ALLOWED_ISSUES_KEYS, errors):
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
