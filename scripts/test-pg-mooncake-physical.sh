#!/usr/bin/env bash
# Exercise the real extension's embedded worker in an isolated, disposable primary.
# The argument is pg_mooncake's Linux shared library built against this checkout.
set -euo pipefail
library=${1:?pass the path to libpg_mooncake.so}
image=${PG_MOONCAKE_IMAGE:-mooncakelabs/pg_mooncake:18-v0.3}
export POSTGRES_PASSWORD
POSTGRES_PASSWORD=$(openssl rand -hex 24)
id=$(docker create -e POSTGRES_PASSWORD "$image" -c wal_level=replica)
cleanup() {
    if (( $? )); then docker logs --tail 40 "$id" >&2 || true; fi
    docker rm -fv "$id" >/dev/null
}
trap cleanup EXIT
docker cp "$library" "$id:/usr/lib/postgresql/18/lib/pg_mooncake.so"

pgmc_sql() {
    docker exec -iu postgres "$id" psql -XqAt -v ON_ERROR_STOP=1 "$@"
}
wait_for_database() {
    for attempt in {1..60}; do
        if docker exec "$id" pg_isready -U postgres -h 127.0.0.1 >/dev/null 2>&1; then return; fi
        sleep 1
    done
    return 1
}
expect_sql() {
    local actual
    actual=$(pgmc_sql <<<"$1")
    if [[ "$actual" != "$2" ]]; then
        echo "Expected '$2' for '$1', got '$actual'" >&2
        return 1
    fi
}
wait_for_slot() {
    for attempt in {1..60}; do
        if [[ "$(pgmc_sql -c "SELECT active FROM pg_replication_slots WHERE slot_name='$slot'")" == t ]]; then return; fi
        sleep 0.5
    done
    echo "Physical slot $slot did not resume" >&2
    return 1
}

docker start "$id" >/dev/null
wait_for_database
expect_sql 'SHOW wal_level' replica
pgmc_sql <<'SQL'
CREATE EXTENSION pg_mooncake CASCADE;
CREATE EXTENSION pageinspect;
CREATE TABLE events(id int PRIMARY KEY, v text);
ALTER TABLE events ALTER COLUMN v SET STORAGE EXTERNAL;
INSERT INTO events VALUES (1,'seed'), (2,'delete');
CALL mooncake.create_table('events_mirror','events');
SQL
slot=$(pgmc_sql -c 'SELECT slot_name FROM pg_replication_slots')
[[ "$slot" =~ ^moonlink_physical_[0-9a-f]{32}$ ]]
expect_sql 'SELECT slot_type,plugin IS NULL,active FROM pg_replication_slots' 'physical|t|t'
expect_sql 'SELECT count(*) FROM pg_publication' 0
expect_sql "SELECT relreplident FROM pg_class WHERE oid='events'::regclass" d
expect_sql 'SELECT id,v FROM events_mirror ORDER BY id' $'1|seed\n2|delete'
echo 'PASS automatic physical slot and seed with no publication or identity change'

# A same-session read must cover the COMMIT even before a periodic checkpoint.
changes=$(pgmc_sql <<'SQL'
BEGIN;
UPDATE events SET v=repeat('a',90000) WHERE id=1;
DELETE FROM events WHERE id=2;
SAVEPOINT skip;
INSERT INTO events VALUES(3,'abort');
ROLLBACK TO skip;
INSERT INTO events VALUES(4,'keep');
COMMIT;
SELECT id,length(v) FROM events_mirror ORDER BY id;
CALL mooncake.create_snapshot('events_mirror');
SQL
)
[[ "$changes" == $'1|90000\n4|4' ]]
expect_sql 'SELECT commit_lsn=flush_lsn FROM mooncake.list_tables()' t
echo 'PASS committed TOAST, delete, rollback to savepoint and explicit snapshot'

# Kill only the walsender belonging to this disposable mirror.
expect_sql "SELECT pg_terminate_backend(active_pid,5000) FROM pg_replication_slots WHERE slot_name='$slot'" t
pgmc_sql -c "INSERT INTO events VALUES(5,'reconnect')"
wait_for_slot
expect_sql "INSERT INTO events VALUES (6,'fence');
SELECT id FROM events_mirror ORDER BY id" $'1\n4\n5\n6'
echo 'PASS walsender loss and reconnect'

# Another mirror can be dropped without disturbing the original one.
pgmc_sql <<'SQL'
CREATE TABLE other_source(id int);
CALL mooncake.create_table('other_mirror','other_source',NULL,'{"replication":"physical"}');
SQL
expect_sql "SELECT count(*) FROM pg_replication_slots WHERE slot_type='physical' AND active" 2
expect_sql 'INSERT INTO other_source VALUES(42);
SELECT id FROM other_mirror' 42
pgmc_sql -c 'DROP TABLE other_mirror'
expect_sql 'SELECT slot_name FROM pg_replication_slots' "$slot"
pgmc_sql -c 'CREATE UNLOGGED TABLE invalid_source(id int)'
if failure=$(pgmc_sql -c "CALL mooncake.create_table('invalid_mirror','invalid_source')" 2>&1); then
    echo 'Unexpectedly accepted unlogged source' >&2
    exit 1
fi
[[ "$failure" == *"permanent heap"* ]]
expect_sql 'SELECT slot_name FROM pg_replication_slots' "$slot"
expect_sql 'SELECT count(*) FROM mooncake.list_tables()' 1
echo 'PASS independent slot ownership and failed bootstrap cleanup'

# Force a real server crash. The restart must reopen the same slot and replay
# committed changes even if the process died before the next checkpoint.
pgmc_sql -c "INSERT INTO events VALUES (7,'crash')"
docker kill "$id" >/dev/null
docker start "$id" >/dev/null
wait_for_database
wait_for_slot
expect_sql "INSERT INTO events VALUES (8,'restart');
SELECT id FROM events_mirror ORDER BY id" $'1\n4\n5\n6\n7\n8'
expect_sql 'SELECT slot_name FROM pg_replication_slots' "$slot"
expect_sql 'SELECT count(*) FROM pg_publication' 0
pgmc_sql -c 'DROP TABLE events_mirror'
expect_sql 'SELECT count(*) FROM pg_replication_slots' 0
expect_sql 'SELECT count(*) FROM mooncake.list_tables()' 0
docker exec -u postgres "$id" test ! -e "/var/lib/postgresql/18/mooncake/physical/$slot"
pgmc_sql -c "CALL mooncake.create_table('events_mirror','events')"
expect_sql 'SELECT count(*) FROM events_mirror' 6
pgmc_sql -c 'DROP TABLE events_mirror'
expect_sql 'SELECT count(*) FROM pg_replication_slots' 0
echo 'PASS server crash, slot reuse, DROP and recreation'
