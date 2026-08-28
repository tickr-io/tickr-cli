#!/usr/bin/env python3
"""Build one test archive, run isolated verification lanes, and join results."""

from __future__ import annotations

import argparse
from dataclasses import dataclass
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
COMPOSE_FILE = ROOT / "docker-compose-test.yml"
PROFILE = "bounded"


@dataclass(frozen=True)
class Lane:
    name: str
    filter_expression: str | None
    threads: int | None
    postgres: bool = False
    doctest: bool = False
    deferred: bool = False


ALL_NATS_FORMATION = "binary_id(=tickr_conductor::all_nats_formation_test)"
FORMATION = ALL_NATS_FORMATION
NIX_DSL = "binary_id(=tickr_conductor::dsl_workflows_via_nickel_eval)"
COMPACTION_CRASH = (
    "package(tickr_conductor) & "
    "test(=system_tasks::compaction_drain::tests::real_process_crashes_at_every_compaction_boundary_converge)"
)
API_COMMAND_BUS = "binary_id(=tickr_api::api_command_bus_failure_modes_test)"
ROOT_INTEGRATION = "package(tickr) & kind(test)"
API_INTEGRATION = f"package(tickr_api) & kind(test) & not ({API_COMMAND_BUS})"
CONDUCTOR_INTEGRATION = (
    "((package(tickr_conductor) | package(tickr_migrations)) & kind(test)) "
    f"& not ({NIX_DSL}) & not ({ALL_NATS_FORMATION})"
)
PURE_AND_ISOLATED = (
    "(not ((package(tickr) | package(tickr_api) | package(tickr_conductor) | "
    "package(tickr_migrations)) & kind(test))) "
    f"& not ({COMPACTION_CRASH})"
)

LANES = (
    Lane("formation", FORMATION, 1, deferred=True),
    Lane("compaction-crash", COMPACTION_CRASH, 1),
    Lane("root-process", ROOT_INTEGRATION, 2, postgres=True),
    Lane("api-postgres", API_INTEGRATION, 4, postgres=True),
    Lane("api-command-bus", API_COMMAND_BUS, 1, deferred=True),
    Lane("conductor-postgres", CONDUCTOR_INTEGRATION, 2, postgres=True, deferred=True),
    Lane("nickel-nix", NIX_DSL, 2),
    Lane("pure-and-isolated", PURE_AND_ISOLATED, 4, postgres=True),
    Lane("doctest", None, None, doctest=True),
)


def run(
    command: list[str],
    *,
    environment: dict[str, str] | None = None,
    stdout: int | object = subprocess.PIPE,
    stderr: int | object = subprocess.PIPE,
) -> subprocess.CompletedProcess[str]:
    try:
        result = subprocess.run(
            command,
            cwd=ROOT,
            env=environment,
            text=True,
            stdout=stdout,
            stderr=stderr,
            check=False,
        )
    except FileNotFoundError as error:
        print(f"verification lanes: required executable unavailable: {error.filename}", file=sys.stderr)
        raise SystemExit(2) from error
    return result


def checked(command: list[str], *, environment: dict[str, str]) -> str:
    result = run(command, environment=environment)
    if result.stderr:
        print(result.stderr, file=sys.stderr, end="")
    if result.returncode != 0:
        if result.stdout:
            print(result.stdout, file=sys.stderr, end="")
        raise SystemExit(result.returncode)
    return result.stdout


def selected_tests(document: dict[str, object]) -> set[tuple[str, str]]:
    suites = document.get("rust-suites")
    if not isinstance(suites, dict):
        raise ValueError("nextest inventory has no rust-suites object")
    selected: set[tuple[str, str]] = set()
    for binary_id, suite in suites.items():
        if not isinstance(binary_id, str) or not isinstance(suite, dict):
            continue
        testcases = suite.get("testcases")
        if not isinstance(testcases, dict):
            continue
        for test_name, details in testcases.items():
            if not isinstance(test_name, str) or not isinstance(details, dict):
                continue
            match = details.get("filter-match")
            if (
                details.get("ignored") is False
                and isinstance(match, dict)
                and match.get("status") == "matches"
            ):
                selected.add((binary_id, test_name))
    return selected


def repository_inventory(
    environment: dict[str, str],
    filter_expression: str | None = None,
) -> set[tuple[str, str]]:
    command = [
        "cargo",
        "nextest",
        "list",
        "--locked",
        "--workspace",
        "--profile",
        PROFILE,
        "--user-config-file",
        "none",
        "--message-format",
        "json",
    ]
    if filter_expression is not None:
        command.extend(["-E", filter_expression])
    return selected_tests(json.loads(checked(command, environment=environment)))


def prove_lane_partition(environment: dict[str, str]) -> None:
    complete = repository_inventory(environment)
    owners: dict[tuple[str, str], list[str]] = {}
    for lane in LANES:
        if lane.doctest:
            continue
        for test in repository_inventory(environment, lane.filter_expression):
            owners.setdefault(test, []).append(lane.name)
    missing = sorted(complete - owners.keys())
    duplicate = sorted((test, names) for test, names in owners.items() if len(names) != 1)
    extra = sorted(owners.keys() - complete)
    if missing or duplicate or extra:
        print("verification lane partition: FAILED", file=sys.stderr)
        for test in missing:
            print(f"  unowned: {test[0]}::{test[1]}", file=sys.stderr)
        for test, names in duplicate:
            print(f"  multiply owned by {names}: {test[0]}::{test[1]}", file=sys.stderr)
        for test in extra:
            print(f"  outside complete inventory: {test[0]}::{test[1]}", file=sys.stderr)
        raise SystemExit(1)
    print(f"verification lane partition: ok ({len(complete)} tests across {len(LANES) - 1} lanes)")


def compose(project: str, *arguments: str, environment: dict[str, str]) -> subprocess.CompletedProcess[str]:
    return run(
        [
            "docker",
            "compose",
            "--project-name",
            project,
            "--file",
            str(COMPOSE_FILE),
            *arguments,
        ],
        environment=environment,
    )


def start_postgres(project: str, environment: dict[str, str]) -> str:
    started = compose(project, "up", "--detach", "--wait", environment=environment)
    if started.returncode != 0:
        print(started.stderr, file=sys.stderr, end="")
        raise SystemExit(started.returncode)
    port = compose(project, "port", "db", "5432", environment=environment)
    if port.returncode != 0:
        print(port.stderr, file=sys.stderr, end="")
        raise SystemExit(port.returncode)
    endpoint = port.stdout.strip()
    if not endpoint.startswith("127.0.0.1:"):
        raise SystemExit(f"verification lanes: unusable PostgreSQL endpoint {endpoint!r}")
    return f"postgres://postgres:postgres@{endpoint}"


def stop_postgres(project: str, environment: dict[str, str]) -> None:
    compose(project, "down", "--volumes", "--remove-orphans", environment=environment)


def tail(path: Path, lines: int = 80) -> str:
    content = path.read_text(errors="replace").splitlines()
    return "\n".join(content[-lines:])


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--lane", choices=[lane.name for lane in LANES])
    mode.add_argument("--verify-partition", action="store_true")
    mode.add_argument("--list-lanes", action="store_true")
    args = parser.parse_args()
    if args.list_lanes:
        print(json.dumps([lane.name for lane in LANES]))
        return 0

    environment = os.environ.copy()
    environment["CARGO_TERM_COLOR"] = "never"
    environment.pop("TICKR_TEST_PG_URL", None)
    workspace_hash = hashlib.sha256(str(ROOT).encode()).hexdigest()[:10]
    started_at = time.monotonic()

    with tempfile.TemporaryDirectory(prefix="tickr-nextest-lanes-") as temporary:
        temporary_path = Path(temporary)
        logs = temporary_path / "logs"
        logs.mkdir()

        checked(
            ["cargo", "build", "--locked", "-p", "tickr_ctx", "--bin", "tickr-ctx"],
            environment=environment,
        )
        if args.verify_partition or args.lane is None:
            prove_lane_partition(environment)
        if args.verify_partition:
            return 0

        projects: dict[str, str] = {}
        processes: list[tuple[Lane, subprocess.Popen[str], Path, float, object]] = []

        def launch_lane(
            lane: Lane,
        ) -> tuple[Lane, subprocess.Popen[str], Path, float, object]:
            lane_environment = environment.copy()
            if lane.postgres:
                project = f"tickr-nextest-{lane.name}-{workspace_hash}-{os.getpid()}"
                projects[lane.name] = project
                lane_environment["TICKR_TEST_PG_URL"] = start_postgres(
                    project, environment
                )
            else:
                lane_environment.pop("TICKR_TEST_PG_URL", None)

            if lane.doctest:
                command = ["cargo", "test", "--locked", "--workspace", "--doc"]
            else:
                command = [
                    "cargo",
                    "nextest",
                    "run",
                    "--locked",
                    "--workspace",
                    "--profile",
                    PROFILE,
                    "--user-config-file",
                    "none",
                    "--test-threads",
                    str(lane.threads),
                    "-E",
                    lane.filter_expression or "all()",
                ]
            log_path = logs / f"{lane.name}.log"
            print(
                f"START lane={lane.name} log={log_path}",
                flush=True,
            )
            handle = log_path.open("w")
            process = subprocess.Popen(
                command,
                cwd=ROOT,
                env=lane_environment,
                text=True,
                stdout=handle,
                stderr=subprocess.STDOUT,
            )
            return lane, process, log_path, time.monotonic(), handle

        def wait_for_lane(record):
            lane, process, log_path, lane_started, handle = record
            returncode = process.wait()
            handle.close()
            duration = time.monotonic() - lane_started
            print(
                f"DONE lane={lane.name} duration={duration:.3f}s returncode={returncode}",
                flush=True,
            )
            return lane, returncode, duration, log_path

        if args.lane is not None:
            lane = next(candidate for candidate in LANES if candidate.name == args.lane)
            try:
                result = wait_for_lane(launch_lane(lane))
            finally:
                for lane_name, project in projects.items():
                    stop_postgres(project, environment)
            _, returncode, duration, log_path = result
            if returncode != 0:
                print(tail(log_path), file=sys.stderr)
            else:
                print(f"PASS lane={lane.name} duration={duration:.3f}s log={log_path}")
            return returncode

        try:
            processes.extend(launch_lane(lane) for lane in LANES if not lane.deferred)
            with ThreadPoolExecutor(max_workers=len(processes)) as executor:
                results = list(executor.map(wait_for_lane, processes))
            for lane in (candidate for candidate in LANES if candidate.deferred):
                results.append(wait_for_lane(launch_lane(lane)))
        finally:
            for lane_name, project in projects.items():
                stop_postgres(project, environment)

        failed = False
        for lane, returncode, duration, log_path in results:
            outcome = "PASS" if returncode == 0 else "FAIL"
            print(
                f"{outcome} lane={lane.name} duration={duration:.3f}s "
                f"log={log_path}"
            )
            if returncode != 0:
                failed = True
                print(tail(log_path), file=sys.stderr)
        print(f"verification lanes total={time.monotonic() - started_at:.3f}s")
        return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
