default:
    @just --list

compose := "docker compose --project-name tickr-cli-dev --file docker-compose-infra.yml"

install-hooks:
    git config core.hooksPath .githooks

build:
    cargo build --workspace

check:
    cargo fmt --check
    cargo check --locked --workspace --all-targets
    python3 scripts/dependency_policy_gate.py
    python3 scripts/public_contract_gate.py
    python3 scripts/repository_hygiene_gate.py
    python3 scripts/control_plane_terminology_gate.py
    python3 scripts/security_source_gate.py
    python3 scripts/license_gate.py --check

# Non-destructive repository security and licensing policy checks.
security-static:
    python3 scripts/dependency_policy_gate.py --self-test
    python3 scripts/dependency_policy_gate.py
    python3 scripts/public_contract_gate.py --self-test
    python3 scripts/public_contract_gate.py
    python3 scripts/repository_hygiene_gate.py --self-test
    python3 scripts/repository_hygiene_gate.py
    python3 scripts/control_plane_terminology_gate.py --self-test
    python3 scripts/control_plane_terminology_gate.py
    python3 scripts/security_source_gate.py --self-test
    python3 scripts/security_source_gate.py
    python3 scripts/license_gate.py --self-test
    python3 scripts/npm_audit_gate.py --self-test
    python3 scripts/npm_audit_gate.py
    python3 scripts/license_gate.py --check
    bash -c 'source .envrc; exec docker compose --file docker-compose-infra.yml config -q'

# Full repository/dependency audit. Git history and the current non-ignored tree
# are scanned separately; expected ignored local credentials are validated by
# permissions, required-key, identity-consistency, and secret-shape checks
# without printing their values.
# Each RustSec exception is narrow and documented in deny.toml and the
# production-hardening guide; no advisory class is skipped wholesale.
security:
    just security-static
    cargo audit --file Cargo.lock --ignore RUSTSEC-2026-0194 --ignore RUSTSEC-2026-0195 --ignore RUSTSEC-2025-0111 --ignore RUSTSEC-2023-0071
    cargo deny check advisories licenses bans sources
    gitleaks git . --no-banner --redact --exit-code 1
    python3 scripts/gitleaks_current_tree_gate.py
    python3 scripts/local_env_security_gate.py --self-test
    python3 scripts/local_env_security_gate.py

licenses:
    python3 scripts/license_gate.py

# Networked maintenance command: refresh locked npm license/notice evidence.
refresh-npm-attribution:
    python3 scripts/refresh_npm_attribution.py
    python3 scripts/license_gate.py

check-licenses:
    python3 scripts/license_gate.py --check

migrate:
    bash -c 'source .envrc; exec cargo run --bin tickr-cli -- migrate'

# Start PostgreSQL, NATS/JetStream, MinIO, and the idempotent bucket provisioner.
infra-up:
    mkdir -p logs
    bash -c 'source .envrc; exec docker compose --project-name tickr-cli-dev --file docker-compose-infra.yml up -d'

infra-down:
    bash -c 'source .envrc; exec docker compose --project-name tickr-cli-dev --file docker-compose-infra.yml down'

# Start the complete local runtime formation in the foreground.
up:
    just infra-up
    just _wait-migrate
    bash -c 'source .envrc; exec overmind start'

# Start the complete data-plane formation detached.
up-bg:
    just infra-up
    just _wait-migrate
    bash -c 'source .envrc; exec overmind start -D'

# Stop processes and containers without deleting local state.
down:
    -overmind quit
    bash -c 'source .envrc; exec docker compose --project-name tickr-cli-dev --file docker-compose-infra.yml down'

# Destructive greenfield reset of this repository's development state.
fresh:
    -overmind quit
    bash -c 'source .envrc; exec docker compose --project-name tickr-cli-dev --file docker-compose-infra.yml down --volumes'
    rm -rf infra logs
    mkdir -p logs
    just infra-up
    just _wait-migrate
    bash -c 'source .envrc; exec overmind start -D'
    @echo "Formation is compiling/starting; run 'just verify' to wait for readiness."

# Restart one application process, or bounce the complete data-plane formation
# (applications plus PostgreSQL, NATS/JetStream, and MinIO) without deleting state.
restart service:
    #!/usr/bin/env bash
    set -euo pipefail
    if [[ "{{service}}" == "all" ]]; then
        just down
        just up-bg
    else
        overmind restart "{{service}}"
    fi

logs service:
    overmind connect {{service}}

ps:
    overmind ps

# Retry the real idempotent migration so first-time image startup is handled.
_wait-migrate:
    #!/usr/bin/env bash
    set -uo pipefail
    for attempt in $(seq 1 30); do
        if just migrate; then
            exit 0
        fi
        if [[ "$attempt" -eq 30 ]]; then
            echo "Postgres did not become migration-ready after 30 attempts" >&2
            exit 1
        fi
        echo "Postgres not migration-ready (attempt $attempt/30); retrying in 2s..."
        sleep 2
    done

# Wait until the shared development/test Postgres accepts connections.
_wait-db:
    #!/usr/bin/env bash
    set -euo pipefail
    source .envrc
    for attempt in $(seq 1 30); do
        if {{compose}} exec -T db pg_isready -U "$TICKR_DEV_POSTGRES_USER" -d postgres >/dev/null 2>&1; then
            exit 0
        fi
        sleep 2
    done
    echo "shared test Postgres did not become ready" >&2
    exit 1

# Verify only the four data-plane processes, their infrastructure, and ports.
verify:
    #!/usr/bin/env bash
    set -uo pipefail
    source .envrc
    fail=0

    retry_url() {
        local label=$1 url=$2
        for attempt in $(seq 1 90); do
            if curl -fsS --max-time 2 "$url" >/dev/null 2>&1; then
                echo "  ok    $label"
                return 0
            fi
            sleep 2
        done
        echo "  FAIL  $label ($url)" >&2
        return 1
    }

    echo "== Overmind (exact data-plane formation) =="
    overmind_ps=$(overmind ps 2>/dev/null || true)
    normalized_ps=$(awk '
        toupper($1) == "PROCESS" { next }
        NF {
            if (index($0, "|") > 0) {
                split($0, fields, "|")
                name=fields[1]; state=tolower(fields[2])
                gsub(/^[[:space:]]+|[[:space:]]+$/, "", name)
                gsub(/^[[:space:]]+|[[:space:]]+$/, "", state)
            } else {
                name=$1; state=tolower($NF)
            }
            sub(/:$/, "", name)
            print name, state
        }
    ' <<<"$overmind_ps")
    process_names=$(awk 'NF {print $1}' <<<"$normalized_ps" | sort | tr '\n' ' ' | sed 's/ $//')
    expected_names="api conductor console executor"
    if [[ "$process_names" != "$expected_names" ]]; then
        echo "  FAIL  expected exactly: $expected_names" >&2
        echo "        found: ${process_names:-none}" >&2
        fail=1
    fi
    for service in api conductor console executor; do
        if ! awk -v service="$service" '$1 == service && $2 == "running" { found=1 } END { exit !found }' <<<"$normalized_ps"; then
            echo "  FAIL  $service is not running" >&2
            fail=1
        else
            echo "  ok    $service"
        fi
    done

    echo "== PostgreSQL =="
    if {{compose}} exec -T db pg_isready -U "$TICKR_DEV_POSTGRES_USER" -d tickr >/dev/null 2>&1; then
        echo "  ok    tickr database"
        applied=$({{compose}} exec -T -e PGPASSWORD="$TICKR_DEV_POSTGRES_PASSWORD" db psql -U "$TICKR_DEV_POSTGRES_USER" -d tickr -Atqc \
            'SELECT count(*) FROM _sqlx_migrations WHERE success = TRUE' 2>/dev/null || true)
        expected=$(find src/conductor/migrations -maxdepth 1 -type f -name '*.sql' | wc -l | tr -d ' ')
        if [[ "$applied" == "$expected" ]]; then
            echo "  ok    conductor schema ($applied migrations)"
        else
            echo "  FAIL  conductor schema is not current: ${applied:-0}/$expected migrations applied" >&2
            fail=1
        fi
    else
        echo "  FAIL  tickr database is not ready" >&2
        fail=1
    fi

    echo "== NATS/JetStream =="
    if curl -fsS --max-time 2 http://127.0.0.1:8222/healthz >/dev/null 2>&1 && \
       curl -fsS --max-time 2 http://127.0.0.1:8222/jsz >/dev/null 2>&1; then
        echo "  ok    NATS with JetStream"
    else
        echo "  FAIL  NATS/JetStream monitoring endpoints" >&2
        fail=1
    fi

    echo "== MinIO =="
    if curl -fsS --max-time 2 http://127.0.0.1:9000/minio/health/live >/dev/null 2>&1; then
        echo "  ok    MinIO"
    else
        echo "  FAIL  MinIO health endpoint" >&2
        fail=1
    fi
    if {{compose}} run --rm --no-deps \
        -e MC_USER="$TICKR_DEV_MINIO_ROOT_USER" -e MC_PASSWORD="$TICKR_DEV_MINIO_ROOT_PASSWORD" \
        --entrypoint /bin/sh createbuckets -c \
        'mc alias set local http://minio:9000 "$MC_USER" "$MC_PASSWORD" >/dev/null && mc stat local/tickr-logs >/dev/null' \
        >/dev/null 2>&1; then
        echo "  ok    tickr-logs bucket"
    else
        echo "  FAIL  tickr-logs bucket" >&2
        fail=1
    fi

    echo "== HTTP =="
    retry_url "API :6000" http://127.0.0.1:6000/health || fail=1
    retry_url "Console :3000" http://127.0.0.1:3000/ || fail=1

    if [[ "$fail" -ne 0 ]]; then
        echo "verify: FAILED" >&2
        exit 1
    fi
    echo "verify: ok"

test *args:
    #!/usr/bin/env bash
    set -euo pipefail
    docker info >/dev/null
    if [[ -n "{{args}}" ]]; then
        exec scripts/test_with_isolated_postgres.sh {{args}}
    fi
    source .envrc
    exec python3 scripts/run_nextest_lanes.py

# Explicit live Tickr Lite MCP acceptance; routine test lanes use fake API only.
mcp-live-lite:
    cargo test --locked -p tickr --test mcp_stdio_test tickr_lite_mcp_tracer_proves_operational_read_and_targeted_control_core -- --ignored --exact --test-threads=1

# Explicit live all-NATS MCP acceptance; unavailable prerequisites fail the recipe.
mcp-live-all-nats:
    docker info >/dev/null
    cargo test --locked -p tickr --test mcp_stdio_test all_nats_mcp_tracer_matches_tickr_lite_protocol_and_fresh_state -- --ignored --exact --test-threads=1

# Mandatory all-Redis MCP parity acceptance; unavailable prerequisites fail closed.
mcp-live-all-redis:
    #!/usr/bin/env bash
    set -euo pipefail
    docker info >/dev/null
    cargo test --locked -p tickr --test mcp_stdio_test curated_tool_protocol_maps_each_call_once_and_rejects_pre_http_failures -- --exact
    cargo test --locked -p tickr --test mcp_stdio_test operational_tools_map_each_call_once_over_stdio -- --exact
    cargo test --locked -p tickr --test mcp_stdio_test live_tracer_complete_recipe_cannot_reset_overall_deadline -- --exact
    output="$(cargo test --locked -p tickr --test mcp_stdio_test all_redis_mcp_tracer_proves_native_restart_recovery_and_protocol_parity -- --ignored --exact --test-threads=1 2>&1)" || {
        status=$?
        printf '%s\n' "$output" >&2
        exit "$status"
    }
    printf '%s\n' "$output"
    [[ "$output" == *"1 passed; 0 failed; 0 ignored;"* ]] || {
        echo "all-Redis MCP parity scenario did not execute exactly once" >&2
        exit 1
    }

# Mandatory all-Redis API-to-Conductor no-NATS sentinel; zero executed tests is failure.
all-redis-no-nats-sentinel:
    #!/usr/bin/env bash
    set -euo pipefail
    docker info >/dev/null
    cargo test --locked -p tickr_conductor --lib app::tests::selected_role_composition_is_complete_or_fails_before_startup -- --exact
    cargo test --locked -p tickr_conductor --lib api_commands_consumer::tests::selected_api_command_state_dispatches_without_a_nats_handle -- --exact
    cargo test --locked -p tickr --lib redis_acl_admission::tests::conductor_readiness_requires_reconstruction_binding_and_all_fourteen_roles -- --exact
    output="$(cargo test --locked -p tickr --test mcp_stdio_test all_redis_api_to_conductor_sentinel_proves_zero_nats_connections -- --ignored --exact --test-threads=1 2>&1)" || {
        status=$?
        printf '%s\n' "$output" >&2
        exit "$status"
    }
    printf '%s\n' "$output"
    [[ "$output" == *"1 passed; 0 failed; 0 ignored;"* ]] || {
        echo "all-Redis no-NATS sentinel scenario did not execute exactly once" >&2
        exit 1
    }

# Release-confidence fallback and compatibility path for focused Cargo filters.
test-serial *args:
    docker info >/dev/null
    scripts/test_with_isolated_postgres.sh {{args}}

# Real cross-repository authenticated lifecycle path. The explicit Control-plane
# root keeps product worktree selection in the caller's authority.
authenticated-lifecycle-smoke ctrl_root:
    docker info >/dev/null
    CARGO_TARGET_DIR="{{ctrl_root}}/target" cargo build --locked --manifest-path "{{ctrl_root}}/Cargo.toml" -p tickr_frontend --features smoke-test-harness --example authenticated_lifecycle_smoke_harness
    TICKR_AUTHENTICATED_LIFECYCLE_HARNESS="{{ctrl_root}}/target/debug/examples/authenticated_lifecycle_smoke_harness" cargo test --locked -p tickr --test authenticated_lifecycle_smoke_test authenticated_lifecycle_smoke -- --ignored --exact --test-threads=1

# Real cross-repository authentication-disabled Tickr Lite lifecycle.
disabled-lite-smoke ctrl_root:
    docker info >/dev/null
    CARGO_TARGET_DIR="{{ctrl_root}}/target" cargo build --locked --manifest-path "{{ctrl_root}}/Cargo.toml" -p tickr_frontend --features smoke-test-harness --example disabled_lite_smoke_harness
    TICKR_DISABLED_LITE_SMOKE_HARNESS="{{ctrl_root}}/target/debug/examples/disabled_lite_smoke_harness" cargo test --locked -p tickr --test disabled_lite_smoke_test disabled_lite_smoke -- --ignored --exact --test-threads=1

# Complete Guest Onboarding release proof over both product repositories.
# Production threshold selection remains an external deployed-path GA staging gate.
guest-onboarding-release ctrl_root:
    #!/usr/bin/env bash
    set -euo pipefail
    docker info >/dev/null
    CARGO_TARGET_DIR="{{ctrl_root}}/target" cargo build --locked --manifest-path "{{ctrl_root}}/Cargo.toml" -p tickr_frontend --features smoke-test-harness --example guest_onboarding_smoke_harness
    TICKR_GUEST_ONBOARDING_SMOKE_HARNESS="{{ctrl_root}}/target/debug/examples/guest_onboarding_smoke_harness" cargo test --locked -p tickr --test guest_onboarding_release_smoke_test guest_onboarding_release_smoke -- --ignored --exact --test-threads=1
    export TICKR_TENANT_SLUG=guest-release-regression
    cargo test --locked -p tickr --lib
    cargo test --locked -p tickr_conductor --lib -- --test-threads=1
    cargo test --locked -p tickr_migrations --lib -- --test-threads=1
    cargo test --locked -p tickr_api --lib
    cargo test --locked --manifest-path "{{ctrl_root}}/Cargo.toml" -p tickr_frontend --lib -- --test-threads=1
    cargo test --locked --manifest-path "{{ctrl_root}}/Cargo.toml" -p tickr_server --lib -- --test-threads=1
    python3 "{{ctrl_root}}/deploy/lightsail/test_measure_guest_admission.py"
    npm --prefix console ci
    npm --prefix console test -- GuestLifecycleBanner.test.tsx
    printf '%s\n' 'Guest Onboarding release proof: build-and-green complete.'
    printf '%s\n' 'External GA staging gate remains open: select Guest source-admission and relay keepalive values from the deployed-path measurements in docs/production-hardening.md.'

# Expensive selection audit; the canonical gate checks lane ownership from the
# same complete nextest inventory without rebuilding Cargo's serial inventory.
test-inventory:
    python3 scripts/verify_nextest_inventory.py

# Run the complete supportability evidence against disposable external services.
all-redis-release-gate:
    scripts/all_redis_release_gate.sh

dsl-check file:
    nickel export {{file}} --format json -I dsl

console-install:
    cd console && npm ci

console-test:
    cd console && npm test

console-build:
    cd console && npm run build

docs-install:
    cd docs-site && npm ci

docs-start:
    cd docs-site && npm run start

docs-typecheck:
    cd docs-site && npm run typecheck

docs-build:
    cd docs-site && npm run build

docs-check: docs-install
    cd docs-site && npm run typecheck
    cd docs-site && npm run build

# Regenerate the code-first OpenAPI contract and Console TypeScript bindings.
generate-openapi:
    cargo run -p tickr_api --bin generate_openapi
    cd console && npm run generate-api

# Fail when either committed generated artifact differs from its source.
check-openapi:
    cargo run -p tickr_api --bin generate_openapi -- --check
    cd console && npm run check-api
