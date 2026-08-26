#!/usr/bin/env python3
"""Validate local source-workspace identity secrets without printing them."""

import argparse
import os
import re
import stat
import tempfile
import unittest
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_PATH = ROOT / ".env.local"
TENANT_NAMESPACE = uuid.UUID(bytes=b"tickr-tenant-oid")
TOKEN = re.compile(r"^[A-Za-z0-9_-]{43}$")
KEY = re.compile(r"^[A-Z][A-Z0-9_]*$")
REQUIRED = (
    "TICKR_TENANT_SLUG",
    "TICKR_TENANT_ID",
    "TICKR_CONTROL_PLANE_BEARER_TOKEN",
)


def findings(path: Path) -> list[str]:
    if not path.exists():
        return []
    if path.is_symlink() or not path.is_file():
        return [".env.local must be one regular file"]

    problems: list[str] = []
    if stat.S_IMODE(path.stat().st_mode) != 0o600:
        problems.append(".env.local permissions must be 0600")

    values: dict[str, str] = {}
    for number, raw_line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if "=" not in line:
            problems.append(f".env.local line {number} is malformed")
            continue
        name, value = line.split("=", 1)
        if not KEY.fullmatch(name):
            problems.append(f".env.local line {number} has an invalid setting name")
            continue
        if name in values:
            problems.append(f".env.local repeats {name}")
            continue
        values[name] = value

    for name in REQUIRED:
        if not values.get(name, "").strip():
            problems.append(f".env.local requires one nonblank {name}")

    slug = values.get("TICKR_TENANT_SLUG", "")
    tenant_id = values.get("TICKR_TENANT_ID", "")
    if slug and tenant_id:
        try:
            parsed = uuid.UUID(tenant_id)
        except ValueError:
            problems.append(".env.local TICKR_TENANT_ID must be a UUID")
        else:
            if parsed != uuid.uuid5(TENANT_NAMESPACE, slug):
                problems.append(".env.local Tenant slug and TenantId are inconsistent")

    token = values.get("TICKR_CONTROL_PLANE_BEARER_TOKEN", "")
    if token and not TOKEN.fullmatch(token):
        problems.append(".env.local bearer token has an invalid shape")
    return problems


class Tests(unittest.TestCase):
    def write_fixture(self, root: str, body: str, mode: int = 0o600) -> Path:
        path = Path(root) / ".env.local"
        path.write_text(body, encoding="utf-8")
        os.chmod(path, mode)
        return path

    def valid_body(self) -> str:
        slug = "local-dev"
        tenant_id = uuid.uuid5(TENANT_NAMESPACE, slug)
        return (
            f"TICKR_TENANT_SLUG={slug}\n"
            f"TICKR_TENANT_ID={tenant_id}\n"
            f"TICKR_CONTROL_PLANE_BEARER_TOKEN={'A' * 43}\n"
        )

    def test_accepts_complete_private_local_environment(self):
        with tempfile.TemporaryDirectory() as temporary:
            self.assertEqual(findings(self.write_fixture(temporary, self.valid_body())), [])

    def test_rejects_permissions_missing_identity_and_invalid_secret_shape(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = self.write_fixture(
                temporary,
                "TICKR_TENANT_SLUG=local-dev\n"
                "TICKR_CONTROL_PLANE_BEARER_TOKEN=short\n",
                0o644,
            )
            result = findings(path)
            self.assertIn(".env.local permissions must be 0600", result)
            self.assertIn(".env.local requires one nonblank TICKR_TENANT_ID", result)
            self.assertIn(".env.local bearer token has an invalid shape", result)

    def test_rejects_duplicate_and_inconsistent_tenant_identity(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = self.write_fixture(
                temporary,
                "TICKR_TENANT_SLUG=local-dev\n"
                "TICKR_TENANT_SLUG=duplicate\n"
                f"TICKR_TENANT_ID={uuid.uuid4()}\n"
                f"TICKR_CONTROL_PLANE_BEARER_TOKEN={'A' * 43}\n",
            )
            result = findings(path)
            self.assertIn(".env.local repeats TICKR_TENANT_SLUG", result)
            self.assertIn(".env.local Tenant slug and TenantId are inconsistent", result)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--self-test", action="store_true")
    args = parser.parse_args()
    if args.self_test:
        suite = unittest.defaultTestLoader.loadTestsFromTestCase(Tests)
        return 0 if unittest.TextTestRunner(verbosity=2).run(suite).wasSuccessful() else 1

    if not DEFAULT_PATH.exists():
        print("local secret file gate: .env.local absent (skipped)")
        return 0
    problems = findings(DEFAULT_PATH)
    for problem in problems:
        print(problem)
    if problems:
        print(f"local secret file gate: FAILED ({len(problems)} findings)")
        return 1
    print("local secret file gate: ok")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
