#!/usr/bin/env python3
"""Prove nextest selects the serial Cargo gate's executable tests."""

from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]


def run(command: list[str]) -> subprocess.CompletedProcess[str]:
    environment = os.environ.copy()
    environment["CARGO_TERM_COLOR"] = "never"
    try:
        result = subprocess.run(
            command,
            cwd=ROOT,
            env=environment,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            check=False,
        )
    except FileNotFoundError as error:
        print(f"inventory parity: required executable is unavailable: {error.filename}", file=sys.stderr)
        raise SystemExit(2) from error
    if result.stderr:
        print(result.stderr, file=sys.stderr, end="")
    if result.returncode != 0:
        if result.stdout:
            print(result.stdout, file=sys.stderr, end="")
        raise SystemExit(result.returncode)
    return result


def parse_libtest_list(output: str) -> set[str]:
    tests: set[str] = set()
    for line in output.splitlines():
        name, separator, kind = line.rpartition(": ")
        if separator and kind in {"test", "benchmark"}:
            tests.add(name)
    return tests


def cargo_inventory() -> set[tuple[str, str]]:
    build = run(
        [
            "cargo",
            "test",
            "--locked",
            "--workspace",
            "--no-run",
            "--message-format=json",
        ]
    )
    executables: set[Path] = set()
    for line in build.stdout.splitlines():
        try:
            message = json.loads(line)
        except json.JSONDecodeError:
            continue
        executable = message.get("executable")
        profile = message.get("profile")
        if (
            message.get("reason") == "compiler-artifact"
            and isinstance(profile, dict)
            and profile.get("test") is True
            and isinstance(executable, str)
        ):
            executables.add(Path(executable).resolve())

    inventory: set[tuple[str, str]] = set()
    for executable in sorted(executables):
        listed = run([str(executable), "--list", "--format", "terse"])
        ignored = run(
            [str(executable), "--list", "--format", "terse", "--ignored"]
        )
        active = parse_libtest_list(listed.stdout) - parse_libtest_list(ignored.stdout)
        inventory.update((str(executable), name) for name in active)
    return inventory


def nextest_inventory() -> set[tuple[str, str]]:
    listed = run(
        [
            "cargo",
            "nextest",
            "list",
            "--locked",
            "--workspace",
            "--profile",
            "bounded",
            "--user-config-file",
            "none",
            "--message-format",
            "json",
        ]
    )
    document = json.loads(listed.stdout)
    suites = document.get("rust-suites")
    if not isinstance(suites, dict):
        print("inventory parity: nextest returned no rust-suites object", file=sys.stderr)
        raise SystemExit(2)

    inventory: set[tuple[str, str]] = set()
    for suite in suites.values():
        if not isinstance(suite, dict):
            continue
        binary_path = suite.get("binary-path")
        testcases = suite.get("testcases")
        if not isinstance(binary_path, str) or not isinstance(testcases, dict):
            continue
        resolved = str(Path(binary_path).resolve())
        for name, details in testcases.items():
            if not isinstance(name, str) or not isinstance(details, dict):
                continue
            filter_match = details.get("filter-match")
            selected = (
                isinstance(filter_match, dict)
                and filter_match.get("status") == "matches"
            )
            if details.get("ignored") is False and selected:
                inventory.add((resolved, name))
    return inventory


def display(entry: tuple[str, str]) -> str:
    binary, test = entry
    try:
        binary = str(Path(binary).relative_to(ROOT))
    except ValueError:
        pass
    return f"{binary}::{test}"


def main() -> int:
    cargo_tests = cargo_inventory()
    nextest_tests = nextest_inventory()
    cargo_only = sorted(cargo_tests - nextest_tests)
    nextest_only = sorted(nextest_tests - cargo_tests)
    if cargo_only or nextest_only:
        print("inventory parity: FAILED", file=sys.stderr)
        for label, entries in (
            ("selected only by Cargo", cargo_only),
            ("selected only by nextest", nextest_only),
        ):
            if entries:
                print(f"{label} ({len(entries)}):", file=sys.stderr)
                for entry in entries:
                    print(f"  {display(entry)}", file=sys.stderr)
        return 1
    binaries = {binary for binary, _ in cargo_tests}
    print(
        f"inventory parity: ok ({len(cargo_tests)} non-ignored tests, "
        f"{len(binaries)} executables)"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
