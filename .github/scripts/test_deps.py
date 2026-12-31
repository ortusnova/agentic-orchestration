#!/usr/bin/env python3
"""Unit tests for .github/scripts/deps.py (versions.yaml single source of truth)."""

from __future__ import annotations

import hashlib
import io
import os
import shutil
import tarfile
import tempfile
import unittest
from pathlib import Path

import deps


class DepsScriptTest(unittest.TestCase):
    def test_repo_manifest_is_valid(self) -> None:
        versions = deps.parse_versions_yaml()
        self.assertEqual(deps.validate_manifest(versions), [])
        self.assertIn("smolvm", versions["binaries"])
        self.assertIn("nono", versions["oci_images"])
        self.assertIn("pgvector", versions["oci_images"])

    def test_rejects_legacy_version_scripts_and_unpinned_images(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            shutil.copy2(deps.VERSIONS_PATH, root / "versions.yaml")
            (root / "deploy").mkdir(parents=True)
            (root / "deploy" / "foo-version.sh").write_text("# legacy\n", encoding="utf-8")
            (root / ".github" / "workflows").mkdir(parents=True)
            (root / ".github" / "workflows" / "ci.yml").write_text(
                "jobs:\n  t:\n    services:\n      pg:\n        image: pgvector/pgvector:pg17\n",
                encoding="utf-8",
            )
            (root / "control-plane" / "images").mkdir(parents=True)
            (root / "control-plane" / "images" / "test.Dockerfile").write_text(
                "FROM debian:trixie-slim\n", encoding="utf-8"
            )

            versions = deps.parse_versions_yaml(root / "versions.yaml")
            errs = deps.scan_unpinned_or_legacy(root, versions)
            joined = "\n".join(errs)
            self.assertIn("forbidden per-tool version script", joined)
            self.assertIn("unpinned external FROM image", joined)
            self.assertIn("unpinned external image", joined)

    def test_install_verifies_sha256_and_refuses_tampered_archive(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            releases = root / "releases" / "v0.84.0"
            releases.mkdir(parents=True)
            buf = io.BytesIO()
            with tarfile.open(fileobj=buf, mode="w:gz") as tf:
                payload = b"#!/bin/sh\necho nono-ok\n"
                info = tarfile.TarInfo("nono")
                info.size = len(payload)
                info.mode = 0o755
                tf.addfile(info, io.BytesIO(payload))
            tar_bytes = buf.getvalue()
            good_sha = hashlib.sha256(tar_bytes).hexdigest()
            archive = releases / "nono-v0.84.0-x86_64-unknown-linux-gnu.tar.gz"
            archive.write_bytes(tar_bytes)

            (root / "versions.yaml").write_text(
                "oci_images:\n"
                "  nono:\n"
                "    image: ghcr.io/nolabs-ai/nono\n"
                "    tag: 0.84.0\n"
                f"    digest: sha256:{'a'*64}\n"
                "binaries:\n"
                "  nono:\n"
                "    repo: nolabs-ai/nono\n"
                "    version: 0.84.0\n"
                f"    sha256_amd64: {good_sha}\n"
                "packages:\n"
                "  actionlint:\n"
                "    version: v1.7.7\n",
                encoding="utf-8",
            )
            dest = root / "bin"
            old = os.environ.get("NONO_RELEASES")
            os.environ["NONO_RELEASES"] = (root / "releases").as_uri()
            try:
                rc = deps.cmd_install(root, "nono", dest, arch_override="amd64")
                self.assertEqual(rc, 0)
                self.assertTrue((dest / "nono").is_file())
                self.assertTrue(os.access(dest / "nono", os.X_OK))

                # Tamper with archive and install into fresh dest -> must fail closed.
                archive.write_bytes(b"tampered")
                rc_bad = deps.cmd_install(root, "nono", root / "bin2", arch_override="amd64")
                self.assertNotEqual(rc_bad, 0)
                self.assertFalse((root / "bin2" / "nono").exists())
            finally:
                if old is None:
                    os.environ.pop("NONO_RELEASES", None)
                else:
                    os.environ["NONO_RELEASES"] = old


if __name__ == "__main__":
    unittest.main()
