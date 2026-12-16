#!/usr/bin/env bash
# Run against disposable primaries only. No existing DATABASE_URL is used.
set -euo pipefail
tests=(cargo test --locked -p moonlink_connectors --features physical-integration)
if [[ "${1:-}" == "--service" ]]; then
    shift
    tests=(cargo test --locked -p moonlink_service --lib --features postgres-integration)
    args=(test::postgres::physical:: -- --ignored --nocapture)
    if (( $# == 0 )); then set -- 18; fi
elif [[ "${1:-}" == "--stress" || "${1:-}" == "--freshness" || "${1:-}" == "--history" ]]; then
    case "$1" in
        --stress) test_name=crash_replay_and_verify_iceberg ;;
        --freshness) test_name=commit_to_buffered_read ;;
        --history) test_name=history::committed_prefixes ;;
    esac
    shift
    tests+=(--test physical_stress)
    if [[ "${PHYSICAL_STRESS_DEBUG:-0}" != 1 ]]; then tests+=(--release); fi
    args=("$test_name" -- --ignored --nocapture --exact)
    export MOONLINK_DISPOSABLE_STRESS=1
    if (( $# == 0 )); then set -- 17; fi
else
    tests+=(--lib)
    args=(physical_test::)
fi
if (( $# == 0 )); then
    set -- 14 15 16 17 18 19
fi

test_version() (
    local version="$1" id attempt address
    export POSTGRES_PASSWORD
    POSTGRES_PASSWORD="$(openssl rand -hex 16)"
    id="$(docker run -d --rm -p 127.0.0.1::5432 -e POSTGRES_PASSWORD \
        "postgres:$version" -c wal_level=replica -c max_prepared_transactions=10)"
    trap 'docker stop -t 3 "$id" >/dev/null' EXIT
    for attempt in {1..60}; do
        if docker exec "$id" pg_isready -h 127.0.0.1 -U postgres >/dev/null; then
            break
        fi
        sleep 1
    done
    docker exec -u postgres "$id" sh -c \
        'echo "host replication postgres samenet scram-sha-256" >> "$PGDATA/pg_hba.conf" && pg_ctl reload'
    docker exec -u postgres "$id" psql -c "CREATE EXTENSION pageinspect; SELECT version(), current_setting('wal_level')"
    address="$(docker port "$id" 5432/tcp)"
    export DATABASE_URL="postgresql://postgres:$POSTGRES_PASSWORD@$address/postgres?sslmode=disable"
    export MOONLINK_BOOTSTRAP_TEST_URI="postgresql://postgres:$POSTGRES_PASSWORD@$address/ml_bootstrap?sslmode=disable"
    "${tests[@]}" "${args[@]}"
)

"${tests[@]}" --no-run
for version in "$@"; do
    echo "Running physical replication tests on PostgreSQL $version"
    test_version "$version"
done
