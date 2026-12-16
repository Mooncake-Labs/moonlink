<div align="center">

# Moonlink 🥮
Postgres-to-Iceberg mirroring engine for pg_mooncake

[![License](https://img.shields.io/badge/License-BSL-blue)](https://github.com/Mooncake-Labs/moonlink/blob/main/LICENSE)
[![Slack](https://img.shields.io/badge/Mooncake%20Devs-purple?logo=slack)](https://join.slack.com/t/mooncake-devs/shared_invite/zt-2sepjh5hv-rb9jUtfYZ9bvbxTCUrsEEA)
[![Twitter](https://img.shields.io/twitter/url?url=https%3A%2F%2Fx.com%2Fmooncakelabs&label=%40mooncakelabs)](https://x.com/mooncakelabs)
[![Docs](https://img.shields.io/badge/docs-moonlink?style=flat&logo=readthedocs&logoColor=white)](https://docs.mooncake.dev/moonlink/intro)

</div>

## Overview

Moonlink powers [`pg_mooncake`](https://github.com/Mooncake-Labs/pg_mooncake). It mirrors PostgreSQL tables into Iceberg using physical WAL or logical replication and handles maintenance and compaction internally.

It runs inside a Postgres background worker started by pg_mooncake and is controlled over a unix socket (`moonlink_rpc`). Moonlink buffers, caches, and indexes data so Iceberg tables stay read-optimized.

```

             ┌──────────moonlink───────────┐                         
             │  ┌───────────────────────┐  │  ┌───────Iceberg───────┐
             │  │                       │  │  │      obj. store     │
             │  │┌ ─ ─ ─ ─ ┐ ┌ ─ ─ ─ ─ ┐│  │  │┌───────┐ ┌─────────┐│
             │  │                       │  │  ││       │ │         ││
Postgres ───►│  ││  index  │ │  cache  ││  ├──►│ index │ │ parquet ││
             │  │                       │  │  ││       │ │         ││
             │  │└ ─ ─ ─ ─ ┘ └ ─ ─ ─ ─ ┘│  │  │└───────┘ └─────────┘│
             │  │                  nvme │  │  │                     │
             │  └───────────────────────┘  │  └─────────────────────┘
             └─────────────────────────────┘                         
```

> **Note:** Moonlink is in preview. Expect changes. Join our [Community](https://join.slack.com/t/mooncakelabs/shared_invite/zt-2sepjh5hv-rb9jUtfYZ9bvbxTCUrsEEA) to stay updated!

## Why Moonlink?

Traditional ingestion tools write data and metadata files per update into Iceberg. That's fine for slow-changing data, but on real-time streams it causes:

- **Tiny data files** — frequent commits create thousands of small Parquet files  
- **Metadata explosion** — equality-deletes compound this problem

which leads to:
- **Slow read performance** — query planning overhead scales with file count
- **Manual maintenance** — periodic Spark jobs for compaction/cleanup

Moonlink minimizes write amplification and metadata churn by buffering incoming data, building indexes and caches on NVMe, and committing read-optimized files and deletion vectors to Iceberg.

**Inserts** are buffered and flushed as size-tuned Parquet

```
          ┌───moonlink───┐  ┌────iceberg───┐
          │┌─ ─ ─ ─ ─ ─ ┐│  │┌─ ─ ─ ─ ─ ─ ┐│
raw insert│              │  │              │
────────► ││   Arrow    │├─►││   Parquet  ││
          │              │  │              │
          │└─ ─ ─ ─ ─ ─ ┘│  │└─ ─ ─ ─ ─ ─ ┘│
          └──────────────┘  └──────────────┘
```

**Deletes** are mapped to deletion vectors using an index  built on row positions

```
           ┌───moonlink───┐   ┌────iceberg───┐
           │┌─ ─ ─── ─ ─ ┐│   │┌─ ─ ─ ─ ─ ─ ┐│
raw deletes│              │   │              │
  ────────►││   index    │├──►││  deletion  ││
           │              │   │   vectors    │
           │└─ ─ ─── ─ ─ ┘│   │└─ ─ ─ ─ ─ ─ ┘│
           └──────────────┘   └──────────────┘
```

## Write Path

### Using pg_mooncake with physical WAL

With `wal_level=replica`, a pg_mooncake worker built against this branch automatically uses physical replication for new mirrors. The usual SQL interface works without a publication, logical decoding or a replica identity change. A released pg_mooncake package may bundle an older Moonlink. See [how to build and test the embedded worker](TESTING.md#embedded-pg_mooncake).

On the source database, install `pageinspect` before seeding a nonempty heap. For a local source named `public.events`, run the following SQL.

```sql
CREATE EXTENSION IF NOT EXISTS pg_mooncake CASCADE;
CREATE EXTENSION IF NOT EXISTS pageinspect;
CALL mooncake.create_table('events_mirror', 'events');
SELECT * FROM events_mirror;
SELECT slot_name, slot_type, active, restart_lsn FROM pg_replication_slots;
```

The optional top-level `replication` field in the table configuration accepts `auto` (default), `physical` or `logical`. In auto mode the source setting chooses the engine. Sources with `wal_level=logical` keep the existing pgoutput behavior, including setting `REPLICA IDENTITY FULL`. To force physical replication on such a server, pass the option at creation.

```sql
CALL mooncake.create_table('events_physical', 'events', NULL, '{"replication":"physical"}');
```

- New physical mirrors in one Moonlink service share **one persistent slot and one WAL sender per source cluster**, including across databases. The service groups connections by PostgreSQL system identifier and server port. Give separately running services their own slots. Avoid routing a service to unrelated clones sharing both identifiers.
- One reader validates WAL and hands bounded batches to the table workers. Each mirror has its own transaction buffer, Iceberg destination and SQLite checkpoint under `<mooncake.data_directory>/physical/<member>/`. Keep the directory and sidecar files together. A large initial copy may require a rewind on the same slot. A slow worker can apply backpressure to its peers.
- PostgreSQL feedback is bounded by the oldest durable member. An unavailable or failed member can retain WAL even while healthy mirrors continue. Monitor `pg_replication_slots.restart_lsn`, fix the failing member or explicitly drop it. Dropping the last member releases the slot.
- SQL scans can see committed buffered changes before an Iceberg checkpoint. `CALL mooncake.create_snapshot('events_mirror')` waits for both the caller's WAL position and the table commits already observed by Moonlink when the call begins. A fresh session cannot fence a different writer's commit that Moonlink has yet to receive. Use the writing session for that guarantee.
- During initial copy, `bootstrap.pending` marks an unfinished registration. Leave it in place. If the first member fails, Moonlink tries to release the slot through its creating session. A failed join leaves the shared slot intact. Unfinished cleanup is retried after startup and periodically while running. A missing or empty checkpoint on an established mirror stops its recovery.
- `DROP TABLE events_mirror` removes the mirror state and Iceberg data. The [patched pg_mooncake build](TESTING.md#embedded-pg_mooncake) holds physical table creation in a transaction during initial copy so a server crash during that copy rolls it back.
- Physical mirrors created by `v0.4.0-rc.1` retain their recorded slots on upgrade. To consolidate multiple old slots, create and verify replacement mirrors on the shared stream, switch readers, then retire the old mirrors. Back up metadata before upgrading. Earlier workers cannot read the shared membership format.
- Existing logical mirrors stay logical on recovery. To migrate one, create a new physical mirror while the old one is still running, validate it, move readers, and retire the old mirror before lowering the source WAL level. A physical mirror never falls back to logical decoding.

### Standalone physical PostgreSQL to Iceberg replication (experimental)

The `moonlink-physical` executable mirrors one permanent PostgreSQL heap into a local Iceberg warehouse. Its operator provides the slot and directory. The source requirements and decoder limits below also apply to service-managed physical mirrors.

Use a dedicated physical slot and a private local directory for each mirror. The source needs physical replication access in `pg_hba.conf`, SQL catalog access including `pg_control_system()` and `pg_control_checkpoint()`, and permission to lock and read the source and its TOAST table. Seeding a nonempty table uses the `pageinspect` extension and its privileged `get_raw_page` function. Treat the connection as privileged. It receives WAL from **every database** in the cluster.

For a source table named `public.events`, set `DATABASE_URL` to the source database. Run the SQL once as an administrator.

```sql
CREATE EXTENSION IF NOT EXISTS pageinspect;
SELECT pg_create_physical_replication_slot('moonlink_events', true);
```

```sh
cargo run --release --locked -p moonlink_connectors --bin moonlink-physical -- \
    public.events moonlink_events ./events-mirror
```

The initial copy briefly blocks writers with a `SHARE` lock while a second connection captures a repeatable-read snapshot and the WAL boundary. Lock acquisition times out after five seconds. Writers can resume during the scan. The snapshot keeps the visible tuple versions available and an `ACCESS SHARE` lock prevents a rewrite. Allow room for WAL and dead tuples to accumulate during a large copy.

[PhysicalMirror](src/moonlink_connectors/src/pg_replicate/physical/mirror.rs) writes Iceberg v3 data under `events-mirror/warehouse/public/events`. Its [disk-backed reorder buffer](src/moonlink_connectors/src/pg_replicate/physical/mirror/worker.rs) collects heap and TOAST records by transaction ID. It discards aborted changes, merges committed savepoints in WAL order and uses saved tuple locations to reconstruct updates and deletes. Large commits go through Moonlink's streamed transaction writer. A failed decode stops the mirror before publication of that transaction.

#### Reading committed changes before Iceberg publication

Embedded callers can take a live reader with `let reader = mirror.reader();` before starting `mirror.run_until(...)`. While that mirror runs, `reader.try_read(None).await` returns the latest union read state. Use `reader.try_read(Some(lsn)).await` to wait for coverage of a PostgreSQL WAL position. Keep the returned state alive for the scan. When the writer stops or disconnects, new calls on that reader fail, including cached reads. Waiting scans receive an error. Reacquire the reader from the replacement mirror.

The physical mirror checks for buffered changes every 40 ms. A scan combines committed buffered rows with existing files and applies deletions. Pending transactions stay private until PostgreSQL commits them. The [freshness test](TESTING.md#buffered-read-freshness) targets 200 ms at p99 from PostgreSQL commit acknowledgement to a scan returning the row. WAL lag, large transactions, slow storage and query cost affect that latency.

The service exposes these reads to pg_mooncake through the existing Moonlink socket. The standalone CLI only publishes Iceberg files. Direct Iceberg readers see published snapshots.

#### Operation and recovery

- Use a private directory on persistent local storage with file locking. Keep the entire directory together, including `state/physical.sqlite` and its sidecar files. The writer holds an exclusive directory lock. Outstanding Iceberg writes keep it until they finish, even after a disconnect. A reconnecting CLI retries while the previous write finishes. An independent opener receives `PhysicalError::WriterBusy`. On first use it can import a previous `heap.v1` checkpoint. After migration that file becomes stale.
- Every five seconds when WAL has advanced, Moonlink requests an Iceberg checkpoint. While publication is in progress, it can process more WAL for live reads, up to an 8 MiB budget plus one decoder batch. Only the checkpoint boundary is saved to SQLite and acknowledged to PostgreSQL after the Iceberg flush. The mirror rebuilds newer working state without sending rows twice. An open transaction can survive an acknowledgement without becoming visible. After a source crash, PostgreSQL’s running-transaction WAL records let Moonlink discard abandoned transactions while retaining prepared and still-running transactions. If Iceberg is ahead after a crash, replay rebuilds local state and skips previously published commits.
- Ctrl-C and SIGTERM request a final checkpoint. The CLI retries transient PostgreSQL connection failures with exponential backoff from 1 to 30 seconds. Restart with the same source, slot and directory. Stop the process before taking a consistent copy. A backup older than the retained WAL requires a fresh bootstrap with a new slot and directory.
- Monitor free space on both systems. The CLI logs `restart_lsn`, `iceberg_lsn` and checkpoint duration. The two positions can differ during open transactions or unrelated cluster activity. Track `pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)` in `pg_replication_slots` for the dedicated slot. A stopped or lagging mirror can fill the primary's disk. Drop the slot when retiring the mirror.

#### Coverage and limits

- Physical replication targets PostgreSQL 17, 18 and 19 on little-endian servers with UTF-8, 8 KiB heap and WAL pages, and 8-byte alignment. Supports inserts, multi-row COPY, updates, deletes, speculative inserts, savepoints and ordinary prepared DML. Decodes uncompressed, PGLZ, LZ4 and Zstandard full-page images and inline or external TOAST with PGLZ or LZ4 compression.
- Scalars include boolean, int2/4/8, float4/8, numeric, oid, text, varchar, char, internal `"char"`, name, bytea, UUID, JSON, JSONB, date, time, timestamp and timestamptz. Enums, domains, composites and one-dimensional arrays of supported types with lower bound 1 are decoded. Decimal values must fit Decimal128 exactly. Unconstrained and nested numerics use decimal(38,10).
- Native Iceberg temporal fields are the default. A value outside the native decoder range, such as PostgreSQL’s end-of-day `24:00:00` or infinite dates and timestamps, fails the transaction without acknowledging it. For these sources, bootstrap with `moonlink-physical --temporal-text public.events moonlink_events ./events-mirror` or `PhysicalMirror::open_local_with_temporal_mode(..., TemporalMode::Text)`. This writes **all** supported date, time and timestamp fields, including nested fields, as ISO text. Zoned timestamps use UTC and the infinity markers are preserved. Keep that mode for every restart. A mode change requires a fresh slot and mirror directory.
- JSONB decoding uses an explicit stack for deeply nested containers. The one-byte internal type `"char"` stores ASCII as text, byte zero as an empty string and high bytes as octal escapes such as `\310`.
- Unsupported examples include interval, timetz, inet, ranges, multidimensional arrays, non-finite numerics, generated columns and dropped columns. Keep schema and type definitions fixed. DDL, TRUNCATE, rewrites, failover and timeline changes require a fresh mirror.
- TOAST reconstruction is limited to 64 MiB per value. Provide space for the live heap and TOAST, all outstanding WAL for the table, SQLite journal and temporary files, and the Iceberg warehouse. Compression depends on the data. Memory usage also includes Moonlink indexes, in-flight file writes, deletes and individual decoded rows. Test your row mix with the [stress harness](TESTING.md#physical-wal-integration) before sizing a deployment.

For raw WAL inspection, `cargo run -p moonlink_connectors --example physical_wal` uses a temporary slot and prints only record metadata. [PhysicalStream](src/moonlink_connectors/src/pg_replicate/physical.rs) also exposes individual verified records for diagnostics.

## Read Path

Moonlink commits data as **Iceberg v3 tables with deletion vectors** (filesystem catalog), which can be queried from any Iceberg-compatible engine.

For sub-second freshness, readers ask moonlink for the current table state over the unix socket:

1. **Postgres**: with the [`pg_mooncake`](https://github.com/Mooncake-Labs/pg_mooncake) extension.
2. **DuckDB**: with the [`duckdb_mooncake`](https://github.com/Mooncake-Labs/duckdb_mooncake) extension (also used by pg_mooncake).

## Embedding

pg_mooncake starts moonlink from its background worker:

```rust
moonlink_service::start_with_config(moonlink_service::ServiceConfig {
    base_path: "pg_mooncake".to_owned(),
})
.await
```

The service listens on `{base_path}/moonlink.sock` and stores tables, caches and its SQLite metadata under `base_path`. Logs go to stdout (the Postgres server log).

The RPC wire format (`src/moonlink_rpc`, and the `ScanTableBegin` payload in `src/moonlink_table_metadata`) is shared with prebuilt duckdb_mooncake binaries that pin `moonlink_rpc` by git, so it is append-only. `tests/wire_golden.rs` in both crates holds byte-level goldens; CI runs them in the `wire_format` job.

## Development

```bash
cargo build
cargo clippy --all-targets --all-features -- -D warnings
cargo nextest run --lib --workspace              # unit tests
# Wire-format goldens live under tests/ (not covered by --lib).
cargo test -p moonlink_rpc -p moonlink_table_metadata --tests
cargo test -p moonlink --test scan_payload_order

# The logical compatibility tests use wal_level=logical. The physical suite uses scripts/test-physical.sh.
# They share one replication slot, so run them with cargo test (one process), not nextest.
export DATABASE_URL=postgresql://<user>:<password>@localhost:5432/postgres
cargo test -p moonlink_connectors --lib --features connector-pg
cargo test -p moonlink_backend --test '*'
cargo test -p moonlink_service --lib --features postgres-integration
```

## Waiting for replication

A query at an LSN (and `mooncake.create_snapshot`) first waits until replication reaches that LSN. The Postgres backend cannot be cancelled while it waits, so the wait is bounded: after 30 seconds the query fails with a retryable error that names the requested and replicated LSNs. If your replication is often slower than that, raise the bound by setting `MOONLINK_LSN_WAIT_TIMEOUT_SECS` (whole seconds, at most one day) in the environment Postgres is started with.

## Durability and Recovery

> **Before upgrading from pg_mooncake 0.2 (Moonlink with its own WAL), snapshot every mirror, or re-create every mirror after the upgrade.** That version acknowledged changes to Postgres once they were in its `_wal` directory. The new version does not read that directory, and Postgres does not send those changes again, so a mirror silently misses every change that had not reached Iceberg yet. Before upgrading:
> 1. Stop writes to the mirrored tables.
> 2. Still on the old version, run `CALL mooncake.create_snapshot('<mirror>');` for every mirror.
> 3. Upgrade.
>
> If you upgraded without these steps, drop and re-create every mirror. Until the old WAL directory, `$PGDATA/pg_mooncake/_wal`, is deleted, Moonlink logs a warning at startup naming the mirrors that have files in it. Delete it once every mirror is snapshotted or re-created; dropping a mirror no longer removes its part of it.

For logical replication, Moonlink acknowledges the shared Postgres replication slot only up to changes that every mirror has persisted in Iceberg. After a restart or a dropped replication connection, Postgres re-sends everything after that point, and Moonlink skips what it had already applied.

**WAL retention for logical mirrors.** Postgres keeps WAL until every mirror has persisted the changes in it.
- A mirror that is being written persists at least every 5 minutes or so (a forced snapshot every 300 s), sooner when enough rows accumulate.
- A mirror with no new changes, including an empty one, does not hold WAL back.
- A mirror in the errored state does not hold WAL back either, even when it is the only mirror of its database. It no longer follows its source; drop and re-create it, which copies the table afresh. Moonlink logs a warning naming the errored mirrors about once a minute until then.
- After a restart, a mirror that cannot be restored yet (for example, its source is unreachable) holds its database's slot, so that it can replay what it missed; meanwhile the slots of databases whose mirrors are all errored do not advance either. Moonlink retries it and logs a warning naming it about once a minute. After an hour it is errored and its slot is released.

Watch the retained WAL with:
```sql
SELECT slot_name, pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn))
FROM pg_replication_slots WHERE slot_name LIKE 'moonlink_slot%';
```
To cap it, set `max_slot_wal_keep_size` on the source. If Moonlink then falls that far behind, Postgres invalidates the slot and every mirror has to be re-created.

**After a crash**, if a mirror looks wrong, drop it and re-create it (`CALL mooncake.create_table(...)` again).

Data files are made durable before the Iceberg commit that references them, but deletion vector and index puffin files are not fsynced into their directory, so a power loss right after a commit can leave a mirror that fails to load and must be re-created.

On the first start after upgrading, every existing mirror rebuilds its lookup indices from its data files (earlier versions hashed rows with a seed that changed on every restart, so updates and deletes of already-flushed rows could fail after a restart). This is a one-time read of each table's key columns, logged as a warning per table. If a table's indices cannot be rebuilt, that mirror is marked out of sync and must be dropped and re-created; other mirrors are not affected.

This version also deletes Iceberg files that neither the current version nor the one before it references (old snapshots, metadata files, manifests, deletion vectors, files replaced by compaction), which earlier versions kept forever. A replaced data or deletion-vector file is kept until no running scan can still read it. On the first start after upgrading, each table's leftover files are removed when the table loads. Set `MOONLINK_ICEBERG_GC=dry-run` to only log what would be deleted (each file once, as a count and size per commit; paths at debug level), or `MOONLINK_ICEBERG_GC=off` to keep every file. Dry-run is meant for a short look: it keeps listing and remembering every superseded file, so its cost grows the longer it runs; use `off` to keep files for good.

If the disk fills up, mirrors stop advancing instead of failing: flushes and Iceberg commits are retried (at most every minute) until space is available, and files of failed attempts are removed. Changes that wait for disk space are held in memory, so a mirror is marked out of sync once a flush cannot be written for 30 minutes, or sooner, once more than 512 MiB of changes are waiting, counted over all mirrors together (busy mirrors on a full disk would otherwise grow the Postgres background worker until it is killed for memory); then the mirror holding the most of them is marked out of sync, and the others keep waiting. A mirror that is marked out of sync or dropped releases its waiting changes at once. Postgres keeps the unconfirmed changes in `pg_wal` meanwhile.

## Logical replication limits

A mirror that can no longer follow its source table enters the errored state: queries on it fail with a message that names the reason, every other mirror keeps replicating, and the remedy is always to drop the mirror and then create it again (`CALL mooncake.create_table(...)`); creating a new mirror of the same table while the errored one still exists is refused. An errored mirror stays errored across restarts.

- **Schema changes.** Any change to the source table's columns (add, drop, rename, change type, drop and re-add, add a generated column) or setting its replica identity to anything but `FULL` errors the mirror, also when made while moonlink is stopped.
- **Not detected:** `ALTER TABLE ... ALTER COLUMN ... TYPE <same type> USING <expression>` rewrites every row without replicating the change, and switching a partition to `UNLOGGED` and back to `LOGGED` within one transaction or within about 5 seconds (for example to load it faster) loses the rows written while it was unlogged. Re-create the mirror after either.
- **`TRUNCATE`** of the source table errors the mirror.
- **Inheritance.** A table that gains an inheritance child (`CREATE TABLE ... INHERITS`) errors its mirror: the child's rows are part of the parent in Postgres queries but are not replicated with it.
- **Rolled-back savepoints in large transactions.** In a transaction large enough for Postgres to stream it before it commits (more changes than `logical_decoding_work_mem`, 64MB by default), `ROLLBACK TO SAVEPOINT` (or a PL/pgSQL exception handler that catches an error after changes) errors the mirrors of the tables the rolled-back part changed, once the transaction commits. Released savepoints, and savepoints in smaller transactions, replicate normally.
- **Partitioned tables** need a primary key. A new partition is followed if it is still empty when moonlink first sees it, so create partitions ahead of use. A partition that already holds rows when it is added (attached, or created and filled at once), and detaching (even to attach it again) or dropping any partition (including routine retention), error the mirror. An `UPDATE` or `DELETE` in a new partition within about 5 seconds of its creation can error the mirror too. Restoring the source from a dump or upgrading it with `pg_upgrade` rewrites the partition catalog and errors these mirrors; re-create them afterwards. Postgres does not replicate changes of unlogged partitions: creating one, or setting a partition `UNLOGGED`, errors the mirror once moonlink sees it (it checks about every 5 seconds), and a table with one is refused. A partitioned table and one of its partitions cannot both be mirrored, since Postgres then publishes the partition's changes only as the partitioned table's: the second `create_table` is refused, and a mirrored table attached as a partition of a mirrored table errors its own mirror (not detected: attaching it and detaching it again within about 5 seconds, or while moonlink is stopped, loses the changes made while it was attached). A mirror whose table leaves the publication `moonlink_pub` (for example through `ALTER PUBLICATION ... DROP TABLE`) is errored too.
- **Refused at `create_table`:** tables with generated columns, inheritance parents, partitioned tables without a primary key or with an unlogged partition, and column types moonlink cannot store exactly (for example `interval`, `timetz`, multi-dimensional arrays, `numeric` with a precision above 38 or a scale outside 0..precision, and domains over such types); the error names the column and its type. Domains over other types are stored as their base type. Enums are stored as their labels, so in the mirror they sort and compare as text, not in the enum's declared order; renaming an enum value (`ALTER TYPE ... RENAME VALUE`) errors the mirror once moonlink sees it (it checks about every 5 seconds), adding one does not. A value renamed and renamed back between two checks is not detected.
- **Values a mirror cannot store** (for example `numeric` `NaN` or `Infinity`, more fractional digits than an unconstrained `numeric` keeps, `infinity` and `-infinity` dates and timestamps, years beyond 262142) error the mirror instead of being stored differently.
- **After upgrading to this version,** mirrors of tables without a primary key that have `json`, `jsonb`, `char(n)`, `"char"`, unconstrained `numeric`, array or composite columns are errored at the first start, because they were stored differently before. Re-create them.

A source that cannot be reached when moonlink starts (restarting, refusing connections) is not an error: its mirrors report that they are not available yet and are restored automatically once it is back. Postgres retains WAL for that database meanwhile. If it is still unreachable an hour after moonlink started, its mirrors enter the errored state (drop and re-create them), and the slot is no longer held for them.

## Contributing

We’re grateful for our contributors. If you'd like to help improve Moonlink, join our [community](https://join.slack.com/t/mooncake-devs/shared_invite/zt-2sepjh5hv-rb9jUtfYZ9bvbxTCUrsEEA).

🥮
