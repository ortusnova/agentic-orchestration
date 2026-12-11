"""Tests for secret redaction, URL sanitization, and byte-bounded JSON output."""

from __future__ import annotations

import json

from org_context.redact import (
    REDACTED_PRIVATE_KEY,
    REDACTED_VALUE,
    Redactor,
    collect_env_secrets,
    format_bounded_json,
    sanitize_url,
)


def test_sanitize_url_strips_embedded_credentials() -> None:
    assert sanitize_url("https://oauth2:supersecret@forgejo.internal:8443/org/repo.git") == (
        "https://forgejo.internal:8443/org/repo.git"
    )
    assert sanitize_url("https://forgejo.internal/org/repo.git") == (
        "https://forgejo.internal/org/repo.git"
    )
    assert sanitize_url("") == ""


def test_redactor_scrubs_literals_patterns_and_sensitive_keys() -> None:
    redactor = Redactor(["forgejo-read-tok-999", "dbpass1234"])
    payload = {
        "title": "Auth notes",
        "token_count": 42,
        "input_tokens": 100,
        "git_token": "raw-token-value",
        "database_dsn": "postgresql://orgctx:dbpass1234@postgres:5432/org_context",
        "nested": {
            "url": "https://user:pass@forgejo.internal/org/repo.git",
            "header": "Bearer supersecrettokenvalue",
            "gh": "ghp_1234567890abcdef",
            "pem": "-----BEGIN RSA PRIVATE KEY-----\nABC\n-----END RSA PRIVATE KEY-----",
            "literal": "uses forgejo-read-tok-999 inside text",
            "kv": "api_key=sk-ant-secret12345678",
        },
    }

    scrubbed = redactor.scrub_value(payload)
    assert scrubbed["token_count"] == 42
    assert scrubbed["input_tokens"] == 100
    assert scrubbed["git_token"] == REDACTED_VALUE
    assert "dbpass1234" not in json.dumps(scrubbed)
    assert "forgejo-read-tok-999" not in json.dumps(scrubbed)
    assert "raw-token-value" not in json.dumps(scrubbed)
    assert "ghp_1234567890abcdef" not in json.dumps(scrubbed)
    assert "supersecrettokenvalue" not in json.dumps(scrubbed)
    assert "sk-ant-secret12345678" not in json.dumps(scrubbed)
    assert REDACTED_PRIVATE_KEY in scrubbed["nested"]["pem"]
    assert scrubbed["nested"]["url"] == f"https://{REDACTED_VALUE}@forgejo.internal/org/repo.git"


def test_collect_env_secrets_reads_tokens_and_db_password(tmp_path) -> None:
    tok_file = tmp_path / "forgejo.tok"
    tok_file.write_text("fj-file-token-xyz\n", encoding="utf-8")
    secrets = collect_env_secrets(
        {
            "ORG_CONTEXT_FORGEJO_TOKEN": "fj-env-token-abc",
            "ORG_CONTEXT_SORTIE_CONTROL_TOKEN_FILE": str(tok_file),
            "ORG_CONTEXT_DATABASE_URL": "postgresql://org_context:pgsecret99@pg:5432/org_context",
        }
    )
    assert "fj-env-token-abc" in secrets
    assert "fj-file-token-xyz" in secrets
    assert "pgsecret99" in secrets


def test_format_bounded_json_truncates_content_and_slices_within_budget() -> None:
    redactor = Redactor(["secret-token-1234"])
    big_doc = {
        "doc_id": "doc-1",
        "content": "hello secret-token-1234 " + ("x" * 2000),
    }
    encoded_doc = format_bounded_json(big_doc, max_bytes=300, redactor=redactor)
    assert len(encoded_doc.encode("utf-8")) <= 300
    parsed_doc = json.loads(encoded_doc)
    assert parsed_doc["truncated"] is True
    assert "secret-token-1234" not in encoded_doc

    many_hits = {
        "query": "pgvector",
        "hits": [{"id": f"c-{i}", "excerpt": "text " * 20} for i in range(50)],
    }
    encoded_hits = format_bounded_json(many_hits, max_bytes=512, redactor=redactor)
    assert len(encoded_hits.encode("utf-8")) <= 512
    parsed_hits = json.loads(encoded_hits)
    assert parsed_hits["truncated"] is True
    assert parsed_hits["returned"] < 50
    assert parsed_hits["total"] == 50
