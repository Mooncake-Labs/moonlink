#!/usr/bin/env bash
# Run against disposable primaries only. No existing DATABASE_URL is used.
set -euo pipefail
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
    cargo test --locked -p moonlink_connectors --lib --features physical-integration physical_test::
)

cargo test --locked -p moonlink_connectors --lib --features physical-integration --no-run
for version in "$@"; do
    echo "Running physical replication tests on PostgreSQL $version"
    test_version "$version"
done
