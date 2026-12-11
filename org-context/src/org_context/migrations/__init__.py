"""Versioned migration loader for org-context PostgreSQL SQL migrations."""

from __future__ import annotations

import hashlib
import re
from dataclasses import dataclass
from importlib import resources

DEFAULT_EMBEDDING_DIMENSION = 1536
MAX_EMBEDDING_DIMENSION = 16000

_MIGRATION_FILE_RE = re.compile(r"^(\d{3,})_([a-z0-9_]+)\.sql$")


class MigrationError(RuntimeError):
    """Raised when SQL migrations are malformed or inconsistent."""


@dataclass(frozen=True)
class Migration:
    """A single versioned SQL migration script."""

    version: str
    name: str
    filename: str
    sql: str
    checksum: str


def _validate_dimension(dimension: int) -> int:
    if isinstance(dimension, bool) or not isinstance(dimension, int):
        raise ValueError(f"embedding_dimension must be an integer, got {type(dimension).__name__}")
    if dimension < 1 or dimension > MAX_EMBEDDING_DIMENSION:
        raise ValueError(
            f"embedding_dimension must be between 1 and {MAX_EMBEDDING_DIMENSION}, got {dimension}"
        )
    return dimension


def discover_migrations(
    *,
    embedding_dimension: int = DEFAULT_EMBEDDING_DIMENSION,
) -> list[Migration]:
    """Load and return all packaged SQL migrations sorted by version."""
    dim = _validate_dimension(embedding_dimension)
    pkg = resources.files("org_context.migrations")
    migrations: list[Migration] = []

    for entry in pkg.iterdir():
        if not entry.is_file() or not entry.name.endswith(".sql"):
            continue
        match = _MIGRATION_FILE_RE.fullmatch(entry.name)
        if not match:
            raise MigrationError(
                f"Invalid migration filename {entry.name!r}: expected '<version>_<name>.sql'"
            )
        version, name = match.group(1), match.group(2)
        sql = entry.read_text(encoding="utf-8")
        if dim != DEFAULT_EMBEDDING_DIMENSION:
            sql = sql.replace(f"vector({DEFAULT_EMBEDDING_DIMENSION})", f"vector({dim})")
        checksum = hashlib.sha256(sql.encode("utf-8")).hexdigest()
        migrations.append(
            Migration(
                version=version,
                name=name,
                filename=entry.name,
                sql=sql,
                checksum=checksum,
            )
        )

    migrations.sort(key=lambda m: (int(m.version), m.filename))
    seen: set[str] = set()
    for mig in migrations:
        if mig.version in seen:
            raise MigrationError(f"Duplicate migration version {mig.version!r}")
        seen.add(mig.version)
    return migrations
