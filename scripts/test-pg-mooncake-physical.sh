#!/usr/bin/env bash
# Exercise the real extension's embedded worker in an isolated, disposable primary.
# The argument is pg_mooncake's Linux shared library built against this checkout.
set -euo pipefail
library=${1:?pass the path to libpg_mooncake.so}
image=${PG_MOONCAKE_IMAGE:-mooncakelabs/pg_mooncake:18-v0.3}
export POSTGRES_PASSWORD
POSTGRES_PASSWORD=$(openssl rand -hex 24)
settings=(-c max_prepared_transactions=10)
case "${2:-}" in
    "") settings+=(-c wal_level=replica -c max_wal_senders=1 -c max_replication_slots=1) ;;
    --migration) ;; # ALTER SYSTEM must be able to change wal_level.
    *) echo "Usage: $0 libpg_mooncake.so [--migration]" >&2; exit 2 ;;
esac
id=$(docker create -e POSTGRES_PASSWORD "$image" "${settings[@]}")
work=$(mktemp -d)
cleanup() {
    if (( $? )); then docker logs --tail 40 "$id" >&2 || true; fi
    rm -f "$work/source" "$work/live" "$work/iceberg"
    rmdir "$work"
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

# The generated text contains no field/record delimiters or NULL sentinel.
# Keep duplicate rows and compare full bytes, including out-of-line values.
compare_rows() {
    local table=$1
    local path="/var/lib/postgresql/18/mooncake/postgres/public.$1_mirror"
    pgmc_sql -P null='__NULL__' -c "SELECT id,v FROM $table" | LC_ALL=C sort >"$work/source"
    pgmc_sql -P null='__NULL__' -c "SELECT id,v FROM $1_mirror" | LC_ALL=C sort >"$work/live"
    cmp "$work/source" "$work/live"
    pgmc_sql -P null='__NULL__' -c "SELECT * FROM duckdb.query(\$\$SELECT id,v FROM iceberg_scan('$path')\$\$)" |
        LC_ALL=C sort >"$work/iceberg"
    if ! cmp "$work/source" "$work/iceberg"; then
        wc -lc "$work/source" "$work/iceberg"
        LC_ALL=C comm -3 "$work/source" "$work/iceberg" | cut -c 1-50 | sed -n '1,20p'
        pgmc_sql -c 'SELECT commit_lsn,flush_lsn FROM mooncake.list_tables()'
        return 1
    fi
    echo "PASS $table full PostgreSQL, live mirror and Iceberg comparison ($(grep -c '^' "$work/source") rows)"
}

docker start "$id" >/dev/null
wait_for_database
if [[ "${2:-}" == --migration ]]; then
    pgmc_sql -c "ALTER SYSTEM SET wal_level='logical'"
    docker restart "$id" >/dev/null
    wait_for_database
    expect_sql 'SHOW wal_level' logical
    pgmc_sql <<'SQL'
CREATE EXTENSION pg_mooncake CASCADE;
CREATE EXTENSION pageinspect;
CREATE TABLE src(id int PRIMARY KEY);
INSERT INTO src VALUES (1);
SQL
    # An uncommitted loopback CREATE can block logical slot creation forever.
    pgmc_sql -c "CALL mooncake.create_table('legacy','src')" &
    creating=$!
    for attempt in {1..60}; do
        if ! kill -0 "$creating" 2>/dev/null; then break; fi
        sleep 0.5
    done
    if kill -0 "$creating" 2>/dev/null; then
        echo 'Timed out waiting for the logical mirror' >&2
        exit 1
    fi
    wait "$creating"
    expect_sql 'SELECT slot_type FROM pg_replication_slots' logical
    pgmc_sql <<'SQL'
CALL mooncake.create_table('replacement','src',NULL,'{"replication":"physical"}');
INSERT INTO src VALUES (2);
CALL mooncake.create_snapshot('legacy');
CALL mooncake.create_snapshot('replacement');
SQL
    expect_sql 'SELECT id FROM legacy ORDER BY id' $'1\n2'
    expect_sql 'SELECT id FROM replacement ORDER BY id' $'1\n2'
    pgmc_sql -c 'DROP TABLE legacy'
    expect_sql 'SELECT slot_type FROM pg_replication_slots' physical
    expect_sql 'SELECT count(*) FROM pg_publication' 0
    pgmc_sql -c "ALTER SYSTEM SET wal_level='replica'"
    docker restart "$id" >/dev/null
    wait_for_database
    expect_sql 'SHOW wal_level' replica
    slot=$(pgmc_sql -c 'SELECT slot_name FROM pg_replication_slots')
    wait_for_slot
    expect_sql 'INSERT INTO src VALUES(3);
SELECT id FROM replacement ORDER BY id' $'1\n2\n3'
    pgmc_sql -c 'DROP TABLE replacement'
    expect_sql 'SELECT count(*) FROM pg_replication_slots' 0
    expect_sql 'SELECT count(*) FROM mooncake.list_tables()' 0
    echo 'PASS logical creation, migration, replica-only restart and cleanup'
    exit 0
fi
expect_sql 'SHOW wal_level' replica
expect_sql 'SHOW max_wal_senders' 1
expect_sql 'SHOW max_replication_slots' 1
pgmc_sql <<'SQL'
CREATE EXTENSION pg_mooncake CASCADE;
CREATE EXTENSION pageinspect;
SELECT duckdb.raw_query('INSTALL iceberg');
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

# A new member must join without replacing the walsender or slot.
sender=$(pgmc_sql -c 'SELECT active_pid FROM pg_replication_slots')
pgmc_sql <<'SQL'
CREATE TABLE other_source(id int);
CALL mooncake.create_table('other_mirror','other_source',NULL,'{"replication":"physical"}');
SQL
expect_sql "SELECT count(*) FROM pg_replication_slots WHERE slot_type='physical' AND active" 1
expect_sql 'SELECT active_pid FROM pg_replication_slots' "$sender"
expect_sql 'INSERT INTO other_source VALUES(42);
SELECT id FROM other_mirror' 42
pgmc_sql -c 'BEGIN; DROP TABLE other_mirror; ROLLBACK'
expect_sql 'SELECT id FROM other_mirror' 42
expect_sql "SELECT count(*) FROM pg_replication_slots WHERE active" 1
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
expect_sql 'SELECT active_pid FROM pg_replication_slots' "$sender"
echo 'PASS one slot, one walsender, join, rolled-back DROP, failed join and detach'
pgmc_sql -c "CALL mooncake.create_table('other_mirror','other_source')"

# Force a real server crash. The restart must reopen the same slot and replay
# committed changes even if the process died before the next checkpoint.
pgmc_sql -c "BEGIN; INSERT INTO events VALUES (7,'crash'); INSERT INTO other_source VALUES (43); COMMIT"
docker kill "$id" >/dev/null
docker start "$id" >/dev/null
wait_for_database
wait_for_slot
expect_sql "INSERT INTO events VALUES (8,'restart');
SELECT id FROM events_mirror ORDER BY id" $'1\n4\n5\n6\n7\n8'
expect_sql 'INSERT INTO other_source VALUES(44);
SELECT id FROM other_mirror ORDER BY id' $'42\n43\n44'
expect_sql 'SELECT count(*) FROM pg_stat_replication' 1
# A fresh session must also flush the commits already visible to readers.
pgmc_sql -c "CALL mooncake.create_snapshot('events_mirror')"
pgmc_sql -c "CALL mooncake.create_snapshot('other_mirror')"
expect_sql 'SELECT bool_and(commit_lsn=flush_lsn) FROM mooncake.list_tables()' t
expect_sql 'SELECT slot_name FROM pg_replication_slots' "$slot"
expect_sql 'SELECT count(*) FROM pg_publication' 0
compare_rows events
pgmc_sql -c 'DROP TABLE events_mirror'
expect_sql 'SELECT slot_name FROM pg_replication_slots WHERE active' "$slot"
expect_sql 'INSERT INTO other_source VALUES(45);
SELECT id FROM other_mirror ORDER BY id' $'42\n43\n44\n45'
pgmc_sql -c 'DROP TABLE other_mirror'
expect_sql 'SELECT count(*) FROM pg_replication_slots' 0
expect_sql 'SELECT count(*) FROM mooncake.list_tables()' 0
docker exec -u postgres "$id" test ! -e "/var/lib/postgresql/18/mooncake/physical/$slot"
pgmc_sql -c "CALL mooncake.create_table('events_mirror','events')"
expect_sql 'SELECT count(*) FROM events_mirror' 6
pgmc_sql -c 'DROP TABLE events_mirror'
expect_sql 'SELECT count(*) FROM pg_replication_slots' 0
echo 'PASS server crash, slot reuse, DROP and recreation'

# Force one worker to stop while its peer continues serving reads. The
# walsender must not advertise the healthy worker's checkpoint on its own.
pgmc_sql <<'SQL'
CREATE TABLE lagging_source(id int);
CALL mooncake.create_table('lagging','lagging_source');
CALL mooncake.create_table('healthy','other_source');
BEGIN;
LOCK TABLE lagging_source IN ACCESS EXCLUSIVE MODE;
COMMIT;
SQL
floor=$(pgmc_sql -c 'SELECT pg_current_wal_insert_lsn()')
expect_sql 'INSERT INTO other_source VALUES(46);
SELECT max(id) FROM healthy' 46
pgmc_sql -c "CALL mooncake.create_snapshot('healthy')"
# Let a periodic local checkpoint finish before inspecting actual feedback.
sleep 6
expect_sql "SELECT flush_lsn < '$floor'::pg_lsn FROM pg_stat_replication" t
pgmc_sql -c 'DROP TABLE lagging'
for attempt in {1..60}; do
    if [[ "$(pgmc_sql -c "SELECT flush_lsn >= '$floor'::pg_lsn FROM pg_stat_replication")" = t ]]; then break; fi
    sleep 0.25
done
expect_sql "SELECT flush_lsn >= '$floor'::pg_lsn FROM pg_stat_replication" t
pgmc_sql -c 'DROP TABLE healthy'
expect_sql 'SELECT count(*) FROM pg_replication_slots' 0
echo 'PASS stopped member pins feedback until explicitly removed, peer remains readable'

# Check duplicate identity without a primary key, NULLs, toasted seed and
# updates, rolled back changes, and two-phase visibility.
pgmc_sql <<'SQL'
CREATE TABLE bag(id int, v text);
ALTER TABLE bag ALTER COLUMN v SET STORAGE EXTERNAL;
INSERT INTO bag VALUES (NULL,NULL),(NULL,NULL),(1,''),(1,''),(2,repeat('s',80000));
CALL mooncake.create_table('bag_mirror','bag');
BEGIN;
INSERT INTO bag SELECT i,md5(i::text) FROM generate_series(3,4098) i;
UPDATE bag SET v=repeat('y',90000) WHERE id=2;
SAVEPOINT discard;
DELETE FROM bag;
ROLLBACK TO discard;
COMMIT;
BEGIN;
INSERT INTO bag VALUES(5000,'prepared');
PREPARE TRANSACTION 'visible_on_commit';
BEGIN;
UPDATE bag SET v='rolled back' WHERE id=2;
PREPARE TRANSACTION 'never_visible';
SQL
expect_sql "INSERT INTO bag VALUES (5001,'fence');
SELECT count(*) FROM bag_mirror WHERE id=5000 OR v='rolled back'" 0
pgmc_sql <<'SQL'
ROLLBACK PREPARED 'never_visible';
COMMIT PREPARED 'visible_on_commit';
DELETE FROM bag WHERE id%5=1 AND id>1;
VACUUM bag;
INSERT INTO bag SELECT i,repeat('z',2048) FROM generate_series(6000,6255) i;
SQL
expect_sql "INSERT INTO bag VALUES (9000,'fence');
SELECT count(*) FROM bag_mirror WHERE id=5000;
CALL mooncake.create_snapshot('bag_mirror')" 1
compare_rows bag
pgmc_sql -c 'DROP TABLE bag_mirror'
expect_sql 'SELECT count(*) FROM pg_replication_slots' 0

# Deny new SQL sessions only after the slot has been reserved. Cleanup must
# still work with the connection that reserved it. The lock and the database
# live only in this disposable container.
pgmc_sql -c 'CREATE TABLE bootstrap_source (id integer)'
wait_for_lock() {
    local mode=$1 granted=$2
    for attempt in {1..60}; do
        if [[ "$(pgmc_sql -c "SELECT count(*) FROM pg_locks WHERE relation='bootstrap_source'::regclass AND mode='$mode' AND granted=$granted")" == 1 ]]; then return; fi
        sleep 0.05
    done
    echo "Timed out waiting for $mode on bootstrap_source" >&2
    return 1
}
block_create() {
    pgmc_sql -c 'BEGIN; LOCK TABLE bootstrap_source IN ROW EXCLUSIVE MODE; SELECT pg_sleep(45)' >/dev/null 2>&1 &
    blocker=$!
    wait_for_lock RowExclusiveLock true
    pgmc_sql -c "CALL mooncake.create_table('blocked_mirror','bootstrap_source')" >/dev/null 2>&1 &
    creating=$!
    wait_for_lock ShareLock false
    expect_sql 'SELECT count(*) FROM pg_replication_slots' 1
    expect_sql "SELECT to_regclass('blocked_mirror') IS NULL" t
}

block_create
locker=$(pgmc_sql -c "SELECT pid FROM pg_locks WHERE relation='bootstrap_source'::regclass AND mode='RowExclusiveLock' AND granted")
pgmc_sql -d template1 -c 'ALTER DATABASE postgres ALLOW_CONNECTIONS false'
pgmc_sql -d template1 -c "SELECT pg_terminate_backend($locker,5000)" >/dev/null
wait "$blocker" || true
if wait "$creating"; then
    echo 'Bootstrap unexpectedly succeeded while new connections were disabled' >&2
    exit 1
fi
pgmc_sql -d template1 -c 'ALTER DATABASE postgres ALLOW_CONNECTIONS true'
expect_sql "SELECT to_regclass('blocked_mirror') IS NULL" t
expect_sql 'SELECT count(*) FROM pg_replication_slots' 0
expect_sql 'SELECT count(*) FROM mooncake.list_tables()' 0
echo 'PASS failed bootstrap released the slot even when new sessions were refused'

# Lose the whole process after the slot exists but before the seed starts.
# The worker must find the pending CREATE after restart without an RPC call.
block_create
pending=$(pgmc_sql -c 'SELECT slot_name FROM pg_replication_slots')
state=/var/lib/postgresql/18/mooncake/physical
docker exec -u postgres "$id" test -f "$state/$pending/bootstrap.pending"
docker kill "$id" >/dev/null
wait "$blocker" || true
wait "$creating" || true
docker start "$id" >/dev/null
wait_for_database
for attempt in {1..60}; do
    if docker exec -u postgres "$id" test ! -e "$state/$pending"; then break; fi
    sleep 0.5
done
expect_sql "SELECT to_regclass('blocked_mirror') IS NULL" t
expect_sql 'SELECT count(*) FROM pg_replication_slots' 0
expect_sql 'SELECT count(*) FROM mooncake.list_tables()' 0
pgmc_sql -c "CALL mooncake.create_table('blocked_mirror','bootstrap_source')"
pgmc_sql -c 'DROP TABLE blocked_mirror'
echo 'PASS interrupted CREATE across server crash and immediate name reuse'

expect_sql 'SELECT count(*) FROM pg_replication_slots' 0
expect_sql 'SELECT count(*) FROM pg_stat_replication' 0
expect_sql 'SELECT count(*) FROM pg_publication' 0
expect_sql 'SELECT count(*) FROM pg_prepared_xacts' 0
expect_sql 'SELECT count(*) FROM mooncake.list_tables()' 0
expect_sql "SELECT count(*) FROM pg_class WHERE relname IN ('events_mirror','bag_mirror','blocked_mirror','other_mirror','invalid_mirror')" 0
leftover=$(docker exec -u postgres "$id" find "$state" -mindepth 1 -print -quit)
[[ -z "$leftover" ]] || { echo "Unexpected state $leftover" >&2; exit 1; }
echo 'PASS no remaining slots, senders, publications, prepared transactions, mirrors or private state'
