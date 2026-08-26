#!/usr/bin/env python3
"""Scan current non-ignored Git content without mutating the real index."""

import os
import shutil
import subprocess
import tempfile
from pathlib import Path


def run(command: list[str], *, cwd: Path, env: dict[str, str] | None = None) -> None:
    subprocess.run(command, cwd=cwd, env=env, check=True)


def main() -> int:
    root = Path(
        subprocess.check_output(
            ["git", "rev-parse", "--show-toplevel"], text=True
        ).strip()
    )
    index = Path(
        subprocess.check_output(
            ["git", "rev-parse", "--git-path", "index"], cwd=root, text=True
        ).strip()
    )
    if not index.is_absolute():
        index = root / index

    with tempfile.TemporaryDirectory(prefix="tickr-gitleaks-index-") as temporary:
        temporary_index = Path(temporary) / "index"
        shutil.copyfile(index, temporary_index)
        environment = os.environ.copy()
        environment["GIT_INDEX_FILE"] = str(temporary_index)

        # Populate only tracked and non-ignored untracked content. Expected local
        # secret files remain excluded by the repository's Git ignore policy.
        run(["git", "add", "-A", "--", "."], cwd=root, env=environment)
        run(
            [
                "gitleaks",
                "git",
                "--staged",
                "--no-banner",
                "--redact",
                "--exit-code",
                "1",
            ],
            cwd=root,
            env=environment,
        )

    print("current tracked/non-ignored secret scan: ok")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
