#![cfg(feature = "physical-integration")]

use super::test_utils::{create_replication_client, database_url, setup_connection, TestResources};
use crate::pg_replicate::{
    clients::postgres::ReplicationClientError,
    conversions::{table_row::TableRowConverter, Cell},
    physical::{HeapChange, HeapSchema, PhysicalMirror, PhysicalStream, WalRecord},
    table::TableName,
};
use futures::{SinkExt, StreamExt};
use serial_test::serial;
use std::{path::Path, time::Duration};
use tokio::time::timeout;
use tokio_postgres::types::PgLsn;

async fn read_heap(stream: &mut PhysicalStream, node: u32) -> WalRecord {
    timeout(Duration::from_secs(20), async {
        loop {
            let record = stream.next_record().await.unwrap();
            if record.rmid == 10 && record.blocks.iter().any(|b| b.relation.relfilenode == node) {
                return record;
            }
        }
    })
    .await
    .expect("no heap WAL for the test table")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn physical_wal_replay() {
    let uri = database_url();
    let mut resources = TestResources::new(setup_connection().await);
    let name = format!("ml_physical_{}", uuid::Uuid::new_v4().simple());
    resources
        .client()
        .batch_execute(&format!(
            "CREATE TABLE {name}(i int, v text);
         SELECT pg_create_physical_replication_slot('{name}', true);"
        ))
        .await
        .unwrap();
    resources.add_table(&name);
    resources.add_slot(&name);
    let client = resources.client();
    let node: u32 = client
        .query_one(&format!("SELECT pg_relation_filenode('{name}')"), &[])
        .await
        .unwrap()
        .get(0);
    let mut logical = create_replication_client().await;
    assert!(matches!(
        logical.get_or_create_slot(&name).await,
        Err(ReplicationClientError::SlotConflict(_))
    ));

    let mut live = PhysicalStream::tail(&uri).await.unwrap();
    client
        .batch_execute(&format!("INSERT INTO {name} VALUES (1, 'moonlink');"))
        .await
        .unwrap();
    let insert = read_heap(&mut live, node).await;
    assert_eq!(insert.info & 0x70, 0);
    assert!(insert.blocks[0].data.windows(8).any(|b| b == b"moonlink"));
    let checkpoint = live.position();
    assert_eq!(checkpoint.lsn, insert.end_lsn);
    let mut wrong = checkpoint;
    wrong.system_id ^= 1;
    assert!(PhysicalStream::resume(&uri, &name, wrong).await.is_err());

    client
        .batch_execute(&format!(
            "INSERT INTO {name} SELECT i, repeat(md5(i::text), 30) FROM generate_series(2,500) i;"
        ))
        .await
        .unwrap();
    let expected = live.next_record().await.unwrap();
    drop(live);
    let mut resumed = PhysicalStream::resume(&uri, &name, checkpoint)
        .await
        .unwrap();
    let replay = resumed.next_record().await.unwrap();
    assert_eq!(replay.start_lsn, expected.start_lsn);
    assert_eq!(replay.raw, expected.raw);

    // Force a segment boundary, including XLOG_SWITCH padding and a long header.
    client
        .batch_execute("SELECT pg_switch_wal()")
        .await
        .unwrap();
    client
        .batch_execute(&format!("DELETE FROM {name} WHERE i=1"))
        .await
        .unwrap();
    let deletion = timeout(Duration::from_secs(30), async {
        loop {
            let record = read_heap(&mut resumed, node).await;
            if record.info & 0x70 == 0x10 {
                break record;
            }
        }
    })
    .await
    .unwrap();
    let slot_lsn = || async {
        client
            .query_one(
                &format!("SELECT restart_lsn FROM pg_replication_slots WHERE slot_name='{name}'"),
                &[],
            )
            .await
            .unwrap()
            .get::<_, PgLsn>(0)
    };
    assert!(u64::from(slot_lsn().await) <= checkpoint.lsn);
    resumed.acknowledge().await.unwrap();
    timeout(Duration::from_secs(5), async {
        while u64::from(slot_lsn().await) != deletion.end_lsn {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("slot should advance to exactly the acknowledged record");
}

fn table(name: &str) -> TableName {
    TableName {
        schema: "public".into(),
        name: name.into(),
    }
}

async fn next_change(stream: &mut PhysicalStream, schema: &HeapSchema) -> HeapChange {
    timeout(Duration::from_secs(10), async {
        loop {
            let record = stream.next_record().await.unwrap();
            if let Some(change) = schema.decode(&record).unwrap() {
                return change;
            }
        }
    })
    .await
    .expect("no heap change")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn physical_values_match_postgres_copy() {
    let mut resources = TestResources::new(setup_connection().await);
    let name = format!("ml_types_{}", uuid::Uuid::new_v4().simple());
    resources.add_table(&name);
    for suffix in ["pair", "mood", "price"] {
        resources.add_type(format!("{name}_{suffix}"));
    }
    let client = resources.client();
    client
        .batch_execute(&format!(
            "
        SET TimeZone = 'UTC';
        SET DateStyle = ISO;
        CREATE TYPE {name}_mood AS ENUM ('ready', 'done');
        CREATE DOMAIN {name}_price AS numeric(12,3);
        CREATE TYPE {name}_pair AS (x int, t text, nums int[]);"
        ))
        .await
        .unwrap();

    // Generate the actual DDL from the same SELECT so every expression keeps its type.
    let sample = format!(
        r#"SELECT
        true AS flag, -8::smallint AS s, 42::int AS i, -9223372036854775807::bigint AS big,
        4.5::real AS f, -2.25::float8 AS d, 4000000000::oid AS obj,
        'é'::text AS txt, 'padded'::char(10) AS padded, 'z'::"char" AS c, 'tag'::name AS n,
        repeat('word',40)::varchar AS long_value, NULL::int AS missing,
        decode('00ff1122','hex') AS bytes, '00112233-4455-6677-8899-aabbccddeeff'::uuid AS uid,
        '1999-12-31'::date AS day, '22:11:00.123456'::time AS tm,
        '1980-01-02 03:04:05.123456'::timestamp AS ts,
        '2026-04-05 12:00:00.345+07'::timestamptz AS tz,
        -0.0000012300::numeric AS num, 1234.500::{name}_price AS price,
        '{{"a":1, "a":2}}'::json AS j,
        '{{"key":[false,true,null,-1.2500,{{"x":"世界"}}],"b":12345678901234567890.123}}'::jsonb AS jb,
        'ready'::{name}_mood AS mood,
        ROW(1,'a,b',ARRAY[1,NULL])::{name}_pair AS pair,
        ARRAY[ROW(2,NULL,ARRAY[3])::{name}_pair,NULL] AS pairs,
        ARRAY['done',NULL]::{name}_mood[] AS moods,
        ARRAY[1.25,NULL,-3]::{name}_price[] AS prices,
        ARRAY[true,false,NULL] AS flags, ARRAY[-1,0]::smallint[] AS shorts,
        ARRAY[1,2,3]::bigint[] AS longs, ARRAY[1.5,2.5]::real[] AS reals,
        ARRAY[NULL,1]::float8[] AS doubles, ARRAY[1,2]::oid[] AS objs,
        ARRAY['NULL',NULL,'a,b','é',''] AS words, ARRAY[]::int[] AS empty,
        ARRAY[decode('ffff','hex'),NULL] AS blobs,
        ARRAY['2001-10-20']::date[] AS days, ARRAY['11:22:33']::time[] AS times,
        ARRAY['2020-01-01']::timestamp[] AS stamps, ARRAY['2021-01-01']::timestamptz[] AS zones,
        ARRAY['00000000-1111-2222-3333-444444444444']::uuid[] AS uuids,
        ARRAY['1','true','"foo"','null']::jsonb[] AS jsons"#
    );
    client
        .batch_execute(&format!(
            "CREATE TABLE {name} WITH (toast_tuple_target=7900) AS {sample} WITH NO DATA"
        ))
        .await
        .unwrap();
    let mut live = PhysicalStream::tail(&database_url()).await.unwrap();
    let schema = live.heap_schema(&table(&name)).await.unwrap();
    client
        .batch_execute(&format!("INSERT INTO {name} {sample}"))
        .await
        .unwrap();
    let HeapChange::Insert(actual) = next_change(&mut live, &schema).await else {
        panic!("expected insert")
    };
    let copy = client
        .copy_out(&format!("COPY {name} TO STDOUT")[..])
        .await
        .unwrap();
    tokio::pin!(copy);
    let text = copy.next().await.unwrap().unwrap();
    let expected = TableRowConverter::try_from(&text, schema.columns()).unwrap();
    assert_eq!(actual.values.len(), expected.values.len());
    for ((a, e), col) in actual
        .values
        .iter()
        .zip(&expected.values)
        .zip(schema.columns())
    {
        assert_eq!(a, e, "column {}", col.name);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn physical_heap_operations() {
    let mut resources = TestResources::new(setup_connection().await);
    let name = format!("ml_ops_{}", uuid::Uuid::new_v4().simple());
    resources.add_table(&name);
    let client = resources.client();
    client
        .batch_execute(&format!(
            "CREATE TABLE {name}(n int, txt text); ALTER TABLE {name} REPLICA IDENTITY FULL"
        ))
        .await
        .unwrap();
    let mut live = PhysicalStream::tail(&database_url()).await.unwrap();
    let schema = live.heap_schema(&table(&name)).await.unwrap();
    let copy = client
        .copy_in(&format!("COPY {name} FROM STDIN")[..])
        .await
        .unwrap();
    tokio::pin!(copy);
    copy.as_mut()
        .send(bytes::Bytes::from_static(b"1\tone\n2\tix\n3\tthree\n"))
        .await
        .unwrap();
    copy.as_mut().finish().await.unwrap();
    let HeapChange::MultiInsert(rows) = next_change(&mut live, &schema).await else {
        panic!("expected multi-insert")
    };
    assert_eq!(rows.len(), 3);
    for (i, s) in ["one", "ix", "three"].iter().enumerate() {
        assert_eq!(
            rows[i].values,
            vec![Cell::I32(i as i32 + 1), Cell::String(s.to_string())]
        );
    }
    client
        .batch_execute(&format!("UPDATE {name} SET n=8,txt='eight' WHERE n=2"))
        .await
        .unwrap();
    let HeapChange::Update { old, new } = next_change(&mut live, &schema).await else {
        panic!("expected update")
    };
    assert_eq!(new.values, vec![Cell::I32(8), Cell::String("eight".into())]);
    let logical: bool = client
        .query_one("SELECT current_setting('wal_level')='logical'", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(old.is_some(), logical);
    if let Some(row) = old {
        assert_eq!(row.values, rows[1].values);
    }
    client
        .batch_execute(&format!("DELETE FROM {name} WHERE n=8"))
        .await
        .unwrap();
    let HeapChange::Delete { old } = next_change(&mut live, &schema).await else {
        panic!("expected delete")
    };
    assert_eq!(old.is_some(), logical);
    if let Some(row) = old {
        assert_eq!(row.values, new.values);
    }

    // With wal_level=replica the first write after a checkpoint can have
    // only an image and a tuple offset, without any heap block payload.
    client.batch_execute("CHECKPOINT").await.unwrap();
    client
        .batch_execute(&format!("INSERT INTO {name} VALUES (9, NULL)"))
        .await
        .unwrap();
    let record = read_heap(&mut live, schema.relation().relfilenode).await;
    assert!(!record.blocks[0].image.is_empty());
    let Some(HeapChange::Insert(row)) = schema.decode(&record).unwrap() else {
        panic!("expected insert")
    };
    assert_eq!(row.values, vec![Cell::I32(9), Cell::Null]);
    // PG14 uses a boolean. On newer builds exercise each compiled-in codec.
    let codecs: Option<Vec<String>> = client
        .query_one(
            "SELECT enumvals FROM pg_settings WHERE name='wal_compression'",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    for codec in codecs.unwrap_or_else(|| vec!["on".to_owned()]) {
        if !matches!(codec.as_str(), "on" | "pglz" | "lz4" | "zstd") {
            continue;
        }
        client
            .batch_execute(&format!(
                "SET wal_compression='{codec}'; CHECKPOINT;
            INSERT INTO {name} VALUES (11,repeat('abc',300))"
            ))
            .await
            .unwrap();
        let record = read_heap(&mut live, schema.relation().relfilenode).await;
        assert!(!record.blocks[0].image.is_empty());
        assert!(
            record.blocks[0].image_hole.is_none(),
            "expected {codec} page image"
        );
        let Some(HeapChange::Insert(row)) = schema.decode(&record).unwrap() else {
            panic!("expected {codec} insert")
        };
        assert_eq!(
            row.values,
            vec![Cell::I32(11), Cell::String("abc".repeat(300))]
        );
    }
    client.batch_execute(&format!("ALTER TABLE {name} ALTER COLUMN txt SET STORAGE EXTERNAL; INSERT INTO {name} VALUES (10, repeat('a',10000))")).await.unwrap();
    let record = read_heap(&mut live, schema.relation().relfilenode).await;
    assert!(schema
        .decode(&record)
        .unwrap_err()
        .to_string()
        .contains("external TOAST"));
}

async fn open_mirror(name: &str, root: &Path) -> PhysicalMirror {
    // A walsender releases its slot asynchronously on disconnect.
    let client = setup_connection().await;
    timeout(Duration::from_secs(5), async {
        while client
            .query_one(
                "SELECT active FROM pg_replication_slots WHERE slot_name=$1",
                &[&name],
            )
            .await
            .unwrap()
            .get::<_, bool>(0)
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    PhysicalMirror::open_local(&database_url(), name, table(name), root)
        .await
        .unwrap()
}

async fn next_commit(mirror: &mut PhysicalMirror) -> u64 {
    timeout(Duration::from_secs(15), async {
        loop {
            if let Some(lsn) = mirror.step().await.unwrap() {
                return lsn;
            }
        }
    })
    .await
    .expect("missing committed transaction")
}

#[path = "../../../tests/common/mod.rs"]
mod common;

async fn persisted_rows(mirror: &PhysicalMirror) -> Vec<(i32, String)> {
    let mut rows = Vec::new();
    common::visit_rows(mirror, |id, value| rows.push((id, value.to_owned()))).await;
    rows.sort();
    rows
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn physical_union_reads_cover_commits_before_iceberg() {
    let dir = tempfile::tempdir().unwrap();
    let mut resources = TestResources::new(setup_connection().await);
    let name = format!("ml_live_{}", uuid::Uuid::new_v4().simple());
    let other = format!("{name}_other");
    resources.add_table(&name);
    resources.add_table(&other);
    resources.add_slot(&name);
    let client = resources.client();
    client
        .batch_execute(&format!(
            "CREATE TABLE {name}(id int PRIMARY KEY, v text);
         CREATE TABLE {other}(id int);
         SELECT pg_create_physical_replication_slot('{name}', true)"
        ))
        .await
        .unwrap();
    let mut mirror = open_mirror(&name, dir.path()).await;
    let reader = mirror.reader();
    let flush = mirror.resources().table_event_manager.subscribe_flush_lsn();
    let start = mirror.restart_position();
    assert!(reader.lsn_reached(Some(start.lsn)));

    // The WAL marker is past a staged row and an unrelated commit. Readers
    // should be able to reach it without waiting for the source to write again.
    let slow = setup_connection().await;
    slow.batch_execute(&format!("BEGIN; INSERT INTO {name} VALUES(1,'open')"))
        .await
        .unwrap();
    client
        .batch_execute(&format!("INSERT INTO {other} VALUES(1)"))
        .await
        .unwrap();
    let marker: PgLsn = client
        .query_one("SELECT pg_current_wal_flush_lsn()", &[])
        .await
        .unwrap()
        .get(0);
    let marker = u64::from(marker);
    assert!(marker > start.lsn);
    timeout(Duration::from_secs(10), async {
        while !reader.lsn_reached(Some(marker)) {
            assert!(mirror.step().await.unwrap().is_none());
        }
    })
    .await
    .expect("unrelated WAL stalled the reader");
    let scan = async |lsn| {
        let read = timeout(Duration::from_secs(5), reader.try_read(Some(lsn)))
            .await
            .unwrap()
            .unwrap();
        let mut rows = vec![];
        common::visit_read(&read, |id, value| rows.push((id, value.to_owned())));
        rows.sort();
        rows
    };
    assert!(scan(marker).await.is_empty());
    client
        .batch_execute(&format!(
            "INSERT INTO {name} VALUES(2,'before'),(3,'deleted')"
        ))
        .await
        .unwrap();
    let first = next_commit(&mut mirror).await;
    assert_eq!(
        scan(first).await,
        vec![(2, "before".into()), (3, "deleted".into())]
    );
    slow.batch_execute("ROLLBACK").await.unwrap();
    client
        .batch_execute(&format!(
            "BEGIN; UPDATE {name} SET v='after' WHERE id=2; DELETE FROM {name} WHERE id=3; COMMIT"
        ))
        .await
        .unwrap();
    let second = next_commit(&mut mirror).await;
    assert_eq!(scan(second).await, vec![(2, "after".into())]);
    assert_eq!(*flush.borrow(), 0);
    assert_eq!(mirror.restart_position(), start);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn physical_iceberg_commit_order_and_recovery() {
    let dir = tempfile::tempdir().unwrap();
    let mut resources = TestResources::new(setup_connection().await);
    let name = format!("ml_mirror_{}", uuid::Uuid::new_v4().simple());
    resources.add_table(&name);
    resources.add_slot(&name);
    let client = resources.client();
    client
        .batch_execute(&format!(
            "CREATE TABLE {name}(id int PRIMARY KEY, v text);
        INSERT INTO {name} VALUES (1,'long common prefix abc and a long common suffix'),(2,'two');
        SELECT pg_create_physical_replication_slot('{name}', true)"
        ))
        .await
        .unwrap();
    let mut mirror = open_mirror(&name, dir.path()).await;
    let seed = mirror.durable_lsn();
    assert!(seed > 0);
    let slow = setup_connection().await;
    slow.batch_execute(&format!("BEGIN; INSERT INTO {name} VALUES (3,'late')"))
        .await
        .unwrap();
    client
        .batch_execute(&format!(
            "BEGIN; INSERT INTO {name} VALUES (41,repeat('a',10000)); ROLLBACK;
        BEGIN;
        UPDATE {name} SET v='long common prefix xyz and a long common suffix' WHERE id=1;
        SAVEPOINT ignored; DELETE FROM {name}; ROLLBACK TO ignored;
        SAVEPOINT kept; INSERT INTO {name} VALUES (4,'first') ON CONFLICT DO NOTHING;
        RELEASE kept; UPDATE {name} SET v='second' WHERE id=4;
        DELETE FROM {name} WHERE id=2; COMMIT"
        ))
        .await
        .unwrap();

    let fast = next_commit(&mut mirror).await;
    assert!(fast > seed);
    // Open-XID records must survive in the checkpoint after the slot advances.
    assert_eq!(mirror.checkpoint().await.unwrap().lsn, fast);
    let writer = mirror.resources().event_sender.clone();
    drop(mirror);
    timeout(Duration::from_secs(5), writer.closed())
        .await
        .expect("previous writer still running");
    let mut mirror = open_mirror(&name, dir.path()).await;
    assert_eq!(mirror.durable_lsn(), fast);
    let edited = "long common prefix xyz and a long common suffix".to_owned();
    assert_eq!(
        persisted_rows(&mirror).await,
        vec![(1, edited.clone()), (4, "second".into())]
    );
    slow.batch_execute("COMMIT").await.unwrap();
    let late = next_commit(&mut mirror).await;
    assert!(late > fast);
    assert_eq!(mirror.checkpoint().await.unwrap().lsn, late);
    drop(mirror);

    // Replay a commit that happened while disconnected, with the saved CTIDs.
    client
        .batch_execute(&format!(
            "BEGIN; DELETE FROM {name} WHERE id=4;
        INSERT INTO {name} VALUES (5, 'five'); COMMIT"
        ))
        .await
        .unwrap();
    let mut mirror = open_mirror(&name, dir.path()).await;
    let final_lsn = next_commit(&mut mirror).await;
    assert!(final_lsn > late);
    assert_eq!(mirror.checkpoint().await.unwrap().lsn, final_lsn);
    drop(mirror);
    let mut mirror = open_mirror(&name, dir.path()).await;
    assert_eq!(mirror.durable_lsn(), final_lsn);
    assert_eq!(
        persisted_rows(&mirror).await,
        vec![(1, edited), (3, "late".into()), (5, "five".into())]
    );
    client
        .batch_execute(&format!("TRUNCATE {name}"))
        .await
        .unwrap();
    let error = timeout(Duration::from_secs(10), async {
        loop {
            match mirror.step().await {
                Ok(None) => {}
                Ok(Some(_)) => panic!("truncate should invalidate the physical mirror"),
                Err(e) => break e,
            }
        }
    })
    .await
    .unwrap();
    assert!(
        error.to_string().contains("exclusive source lock")
            || error.to_string().contains("truncated"),
        "{error}"
    );
    assert!(mirror.checkpoint().await.is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn physical_replay_between_iceberg_flush_and_state_commit() {
    let dir = tempfile::tempdir().unwrap();
    let mut resources = TestResources::new(setup_connection().await);
    let name = format!("ml_gap_{}", uuid::Uuid::new_v4().simple());
    resources.add_table(&name);
    resources.add_slot(&name);
    let client = resources.client();
    client
        .batch_execute(&format!(
            "CREATE TABLE {name}(id int PRIMARY KEY, v text);
         SELECT pg_create_physical_replication_slot('{name}',true)"
        ))
        .await
        .unwrap();
    let mut mirror = open_mirror(&name, dir.path()).await;
    let initial = mirror.restart_position();
    client
        .batch_execute(&format!(
            "INSERT INTO {name} VALUES (1,'before'), (2,'unchanged')"
        ))
        .await
        .unwrap();
    let first = next_commit(&mut mirror).await;
    // Stop precisely after Iceberg publication and before the local state
    // transaction can commit or the physical slot can be advanced.
    let mut flushed = mirror.resources().table_event_manager.subscribe_flush_lsn();
    mirror
        .resources()
        .event_sender
        .send(moonlink::TableEvent::ForceSnapshot { lsn: Some(first) })
        .await
        .unwrap();
    timeout(
        Duration::from_secs(15),
        flushed.wait_for(|lsn| *lsn >= first),
    )
    .await
    .unwrap()
    .unwrap();
    drop(mirror);
    client
        .batch_execute(&format!("UPDATE {name} SET v='after' WHERE id=1"))
        .await
        .unwrap();
    let mut mirror = open_mirror(&name, dir.path()).await;
    assert_eq!(mirror.restart_position(), initial);
    assert_eq!(mirror.durable_lsn(), first);
    let update = next_commit(&mut mirror).await;
    assert!(update > first);
    // Now force the opposite ordering. The reader sees a new commit while
    // checkpoint confirmation is pending. Only the earlier cut can be saved.
    client.batch_execute(&format!(
        "BEGIN; INSERT INTO {name} VALUES(3,'buffered'); UPDATE {name} SET v='live' WHERE id=1; COMMIT"
    )).await.unwrap();
    let marker: PgLsn = client
        .query_one("SELECT pg_current_wal_flush_lsn()", &[])
        .await
        .unwrap()
        .get(0);
    let marker = u64::from(marker);
    assert!(marker > update);
    let saved = timeout(
        Duration::from_secs(10),
        mirror.delay_confirmation_until_read(marker),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(saved.lsn, update);
    assert_eq!(mirror.durable_lsn(), update);
    let live = mirror.reader().try_read(Some(marker)).await.unwrap();
    let mut actual = Vec::new();
    common::visit_read(&live, |id, v| actual.push((id, v.to_owned())));
    actual.sort();
    let expected = vec![
        (1, "live".into()),
        (2, "unchanged".into()),
        (3, "buffered".into()),
    ];
    assert_eq!(actual, expected);
    drop(live);
    drop(mirror);
    // The newer transaction must come back from WAL exactly once.
    let mut mirror = open_mirror(&name, dir.path()).await;
    assert_eq!(mirror.restart_position(), saved);
    assert_eq!(mirror.durable_lsn(), update);
    assert!(next_commit(&mut mirror).await > update);
    mirror.checkpoint().await.unwrap();
    drop(mirror);
    let mirror = open_mirror(&name, dir.path()).await;
    assert_eq!(persisted_rows(&mirror).await, expected);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn physical_iceberg_toast_and_multi_insert() {
    let dir = tempfile::tempdir().unwrap();
    let mut resources = TestResources::new(setup_connection().await);
    let name = format!("ml_toast_{}", uuid::Uuid::new_v4().simple());
    resources.add_table(&name);
    resources.add_slot(&name);
    let client = resources.client();
    client
        .batch_execute(&format!(
            "CREATE TABLE {name}(id int, v text COMPRESSION pglz);
        INSERT INTO {name} SELECT 1,string_agg(md5(i::text),'') FROM generate_series(1,500) i;
        SELECT pg_create_physical_replication_slot('{name}', true)"
        ))
        .await
        .unwrap();
    let mut mirror = open_mirror(&name, dir.path()).await;
    // One transaction includes both externally stored chunks and a compressed
    // inline datum. The initial row's TOAST chunks are deleted on update.
    client
        .batch_execute(&format!(
            "BEGIN;
        UPDATE {name} SET v=repeat('xyz', 3000);
        INSERT INTO {name} SELECT 2,string_agg(md5(i::text),'') FROM generate_series(1,750) i;
        INSERT INTO {name} VALUES (3, repeat('abcd',100000)); COMMIT"
        ))
        .await
        .unwrap();
    next_commit(&mut mirror).await;
    let copy = client
        .copy_in(&format!("COPY {name} FROM STDIN")[..])
        .await
        .unwrap();
    tokio::pin!(copy);
    copy.as_mut()
        .send(bytes::Bytes::from_static(b"4\tfour\n5\tfive\n"))
        .await
        .unwrap();
    copy.as_mut().finish().await.unwrap();
    next_commit(&mut mirror).await;
    mirror.checkpoint().await.unwrap();
    drop(mirror);
    let mut mirror = open_mirror(&name, dir.path()).await;
    let expected = || async {
        client
            .query(&format!("SELECT id,v FROM {name} ORDER BY id"), &[])
            .await
            .unwrap()
            .into_iter()
            .map(|r| (r.get::<_, i32>(0), r.get::<_, String>(1)))
            .collect::<Vec<_>>()
    };
    let rows = persisted_rows(&mirror).await;
    assert!(rows == expected().await, "TOAST readback mismatch");
    client
        .batch_execute(&format!(
            "BEGIN; DELETE FROM {name} WHERE id=2;
        UPDATE {name} SET id=6 WHERE id=3; COMMIT"
        ))
        .await
        .unwrap();
    next_commit(&mut mirror).await;
    mirror.checkpoint().await.unwrap();
    drop(mirror);
    let mirror = open_mirror(&name, dir.path()).await;
    assert!(
        persisted_rows(&mirror).await == expected().await,
        "TOAST replay mismatch"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn physical_rejects_unsupported_layouts() {
    let mut resources = TestResources::new(setup_connection().await);
    let name = format!("ml_types_{}", uuid::Uuid::new_v4().simple());
    resources.add_table(&name);
    let client = resources.client();
    let mut stream = PhysicalStream::tail(&database_url()).await.unwrap();
    for typ in ["interval", "numeric(39,2)", "inet"] {
        client
            .batch_execute(&format!("CREATE TABLE {name}(v {typ})"))
            .await
            .unwrap();
        assert!(stream.heap_schema(&table(&name)).await.is_err(), "{typ}");
        client
            .batch_execute(&format!("DROP TABLE {name}"))
            .await
            .unwrap();
    }
    client
        .batch_execute(&format!("CREATE TABLE {name}(v int[])"))
        .await
        .unwrap();
    let schema = stream.heap_schema(&table(&name)).await.unwrap();
    for value in ["ARRAY[[1],[2]]", "'[0:1]={1,2}'::int[]"] {
        client
            .batch_execute(&format!("INSERT INTO {name} VALUES ({value})"))
            .await
            .unwrap();
        let record = read_heap(&mut stream, schema.relation().relfilenode).await;
        assert!(schema
            .decode(&record)
            .unwrap_err()
            .to_string()
            .contains("one-dimensional"));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn physical_iceberg_atomic_failure_and_restart() {
    let dir = tempfile::tempdir().unwrap();
    let mut resources = TestResources::new(setup_connection().await);
    let name = format!("ml_atomic_{}", uuid::Uuid::new_v4().simple());
    resources.add_table(&name);
    resources.add_slot(&name);
    let client = resources.client();
    client
        .batch_execute(&format!(
            "CREATE TABLE {name}(id int, v text, a int[]);
        SELECT pg_create_physical_replication_slot('{name}', true)"
        ))
        .await
        .unwrap();
    // Some developer installations lack LZ4 or disable prepared transactions.
    // CI starts the stock Linux builds with max_prepared_transactions=10.
    let settings = client
        .query_one(
            "SELECT current_setting('max_prepared_transactions')::int,
        EXISTS(SELECT FROM pg_config WHERE name='CONFIGURE' AND setting LIKE '%--with-lz4%')",
            &[],
        )
        .await
        .unwrap();
    let prepared = settings.get::<_, i32>(0) > 0;
    if settings.get::<_, bool>(1) {
        client
            .batch_execute(&format!(
                "ALTER TABLE {name} ALTER COLUMN v SET COMPRESSION lz4"
            ))
            .await
            .unwrap();
    }
    let mut mirror = open_mirror(&name, dir.path()).await;
    if prepared {
        client
            .batch_execute(&format!(
                "BEGIN; INSERT INTO {name} VALUES (0,'aborted',NULL);
            PREPARE TRANSACTION '{name}'"
            ))
            .await
            .unwrap();
        client
            .batch_execute(&format!("ROLLBACK PREPARED '{name}'"))
            .await
            .unwrap();
    }
    client
        .batch_execute(&format!(
            "BEGIN;
        INSERT INTO {name} VALUES (1,repeat('a',10000),NULL);
        SAVEPOINT child; INSERT INTO {name} VALUES (2,'sub',ARRAY[1]);
        RELEASE child; {}",
            if prepared {
                format!("PREPARE TRANSACTION '{name}'")
            } else {
                "COMMIT".into()
            }
        ))
        .await
        .unwrap();
    if prepared {
        client
            .batch_execute(&format!("COMMIT PREPARED '{name}'"))
            .await
            .unwrap();
    }
    let good = next_commit(&mut mirror).await;
    assert_eq!(mirror.checkpoint().await.unwrap().lsn, good);
    client
        .batch_execute(&format!(
            "BEGIN;
        INSERT INTO {name} SELECT i,repeat('x',10000),NULL FROM generate_series(10,300) i;
        INSERT INTO {name} VALUES(3,'first',NULL);
        INSERT INTO {name} VALUES(4,'unsupported',ARRAY[[1],[2]]); COMMIT"
        ))
        .await
        .unwrap();
    let err = timeout(Duration::from_secs(10), async {
        loop {
            match mirror.step().await {
                Err(e) => break e,
                Ok(Some(_)) => panic!("part of a bad transaction escaped"),
                Ok(None) => {}
            }
        }
    })
    .await
    .unwrap();
    assert!(err.to_string().contains("one-dimensional"), "{err}");
    assert!(mirror.checkpoint().await.is_err());
    drop(mirror);
    let mirror = open_mirror(&name, dir.path()).await;
    assert_eq!(mirror.durable_lsn(), good);
    assert_eq!(
        persisted_rows(&mirror).await,
        vec![(1, "a".repeat(10000)), (2, "sub".into())]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn physical_disconnect_during_iceberg_write_keeps_directory_locked() {
    let dir = tempfile::tempdir().unwrap();
    let mut resources = TestResources::new(setup_connection().await);
    let name = format!("ml_fence_{}", uuid::Uuid::new_v4().simple());
    resources.add_table(&name);
    resources.add_slot(&name);
    let client = resources.client();
    client
        .batch_execute(&format!(
            "CREATE TABLE {name}(id int, v text);
         SELECT pg_create_physical_replication_slot('{name}', true)"
        ))
        .await
        .unwrap();
    let mut mirror = open_mirror(&name, dir.path()).await;
    let handler = mirror.resources().event_sender.clone();
    let (started, release) = moonlink::test_hooks::pause_next_persistence(&name);
    client
        .batch_execute(&format!("INSERT INTO {name} VALUES (1,'first')"))
        .await
        .unwrap();
    let first = next_commit(&mut mirror).await;
    let writer = tokio::spawn(mirror.run_until(std::future::pending()));
    timeout(Duration::from_secs(15), started)
        .await
        .unwrap()
        .unwrap();
    client
        .batch_execute(&format!(
        "SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots WHERE slot_name='{name}'"
    ))
        .await
        .unwrap();
    let result = timeout(Duration::from_secs(10), writer)
        .await
        .unwrap()
        .unwrap();
    assert!(result.is_err());
    timeout(Duration::from_secs(5), handler.closed())
        .await
        .unwrap();
    // The event loop is gone. Only the detached persistence task owns the lock.
    assert!(matches!(
        PhysicalMirror::open_local(&database_url(), &name, table(&name), dir.path()).await,
        Err(crate::pg_replicate::physical::PhysicalError::WriterBusy)
    ));
    client
        .batch_execute(&format!("INSERT INTO {name} VALUES (2,'next')"))
        .await
        .unwrap();
    release.send(()).unwrap();
    let mut recovered = timeout(Duration::from_secs(10), async {
        loop {
            match PhysicalMirror::open_local(&database_url(), &name, table(&name), dir.path()).await
            {
                Ok(m) => break m,
                Err(crate::pg_replicate::physical::PhysicalError::WriterBusy) => {
                    tokio::time::sleep(Duration::from_millis(20)).await
                }
                Err(e) => panic!("reopen failed: {e}"),
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(recovered.durable_lsn(), first);
    assert!(next_commit(&mut recovered).await > first);
    recovered.checkpoint().await.unwrap();
    drop(recovered);
    let final_mirror = open_mirror(&name, dir.path()).await;
    assert_eq!(
        persisted_rows(&final_mirror).await,
        [(1, "first".into()), (2, "next".into())]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn physical_disconnected_reader_rejects_cached_and_waiting_reads() {
    let dir = tempfile::tempdir().unwrap();
    let mut resources = TestResources::new(setup_connection().await);
    let name = format!("ml_reader_{}", uuid::Uuid::new_v4().simple());
    resources.add_table(&name);
    resources.add_slot(&name);
    let client = resources.client();
    client
        .batch_execute(&format!(
            "CREATE TABLE {name}(id int, v text); INSERT INTO {name} VALUES (1,'one');
         SELECT pg_create_physical_replication_slot('{name}', true)"
        ))
        .await
        .unwrap();
    let mirror = open_mirror(&name, dir.path()).await;
    let reader = mirror.reader();
    let cached = reader.try_read(None).await.unwrap();
    assert!(std::sync::Arc::ptr_eq(
        &cached,
        &reader.try_read(None).await.unwrap()
    ));
    let waiting = reader.clone();
    let blocked = tokio::spawn(async move { waiting.try_read(Some(u64::MAX - 1)).await });
    let writer = tokio::spawn(mirror.run_until(std::future::pending()));
    client
        .batch_execute(&format!(
        "SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots WHERE slot_name='{name}'"
    ))
        .await
        .unwrap();
    assert!(timeout(Duration::from_secs(10), writer)
        .await
        .unwrap()
        .unwrap()
        .is_err());
    assert!(timeout(Duration::from_secs(2), blocked)
        .await
        .unwrap()
        .unwrap()
        .is_err());
    for lsn in [None, Some(1)] {
        assert!(reader.try_read(lsn).await.is_err());
    }
    let fresh = open_mirror(&name, dir.path()).await;
    assert!(fresh.reader().try_read(None).await.is_ok());
    assert!(reader.try_read(None).await.is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn physical_running_xacts_reaps_orphans_and_preserves_prepared_writes() {
    let dir = tempfile::tempdir().unwrap();
    let mut resources = TestResources::new(setup_connection().await);
    let name = format!("ml_orphan_{}", uuid::Uuid::new_v4().simple());
    resources.add_table(&name);
    resources.add_slot(&name);
    let client = resources.client();
    client
        .batch_execute(&format!(
            "CREATE TABLE {name}(id int, v text);
         SELECT pg_create_physical_replication_slot('{name}', true)"
        ))
        .await
        .unwrap();
    let mirror = open_mirror(&name, dir.path()).await;
    drop(mirror);
    let path = dir.path().join("state/physical.sqlite");
    // Model the persisted residue of a source crash with no corresponding
    // ABORT. The real running-xacts WAL must prune it, not a reconnect alone.
    let db = rusqlite::Connection::open(&path).unwrap();
    db.execute("INSERT INTO pending VALUES(3,1,2,0,x'12',1)", [])
        .unwrap();
    drop(db);
    let mut mirror = open_mirror(&name, dir.path()).await;
    client
        .batch_execute(&format!(
            "BEGIN; INSERT INTO {name} VALUES(1,'prepared'); PREPARE TRANSACTION '{name}'"
        ))
        .await
        .unwrap();
    client.batch_execute("CHECKPOINT").await.unwrap();
    client
        .batch_execute(&format!("COMMIT PREPARED '{name}'"))
        .await
        .unwrap();
    next_commit(&mut mirror).await;
    mirror.checkpoint().await.unwrap();
    drop(mirror);
    let db = rusqlite::Connection::open(&path).unwrap();
    assert_eq!(
        db.query_row("SELECT COUNT(*) FROM pending", [], |r| r.get::<_, usize>(0))
            .unwrap(),
        0
    );
    let reopened = open_mirror(&name, dir.path()).await;
    assert_eq!(persisted_rows(&reopened).await, [(1, "prepared".into())]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn physical_edge_values_roundtrip_through_iceberg() {
    use crate::pg_replicate::physical::TemporalMode;
    use arrow_array::{Array, ListArray, StringArray};
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    let dir = tempfile::tempdir().unwrap();
    let mut resources = TestResources::new(setup_connection().await);
    let name = format!("ml_edge_{}", uuid::Uuid::new_v4().simple());
    resources.add_table(&name);
    resources.add_slot(&name);
    let client = resources.client();
    client
        .batch_execute(&format!(
            r#"CREATE TABLE {name}(t time, d date, ts timestamp, tz timestamptz,
            c "char", j jsonb, dates date[], clocks time[]);
            SELECT pg_create_physical_replication_slot('{name}', true)"#
        ))
        .await
        .unwrap();
    let uri = database_url();
    let open = || {
        PhysicalMirror::open_local_with_temporal_mode(
            &uri,
            &name,
            table(&name),
            dir.path(),
            TemporalMode::Text,
        )
    };
    let mut mirror = open().await.unwrap();
    client.batch_execute(&format!(
        r#"INSERT INTO {name} VALUES ('24:00:00','infinity','-infinity','2000-01-01 00:00:00+03',
        (-56)::"char", (repeat('[', 100) || '1.2300' || repeat(']', 100))::jsonb,
        ARRAY['-infinity',NULL,'2000-02-29']::date[], ARRAY['24:00:00','00:00:00.000001']::time[])"#
    )).await.unwrap();
    let end = next_commit(&mut mirror).await;
    mirror.checkpoint().await.unwrap();
    drop(mirror);
    timeout(Duration::from_secs(5), async {
        while client
            .query_one(
                "SELECT active FROM pg_replication_slots WHERE slot_name=$1",
                &[&name],
            )
            .await
            .unwrap()
            .get::<_, bool>(0)
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert!(matches!(
        PhysicalMirror::open_local(&uri, &name, table(&name), dir.path()).await,
        Err(crate::pg_replicate::physical::PhysicalError::Invalid(
            "source schema or temporal mode changed"
        ))
    ));
    let reopened = open().await.unwrap();
    assert_eq!(reopened.durable_lsn(), end);
    let read = reopened.reader().try_read(Some(end)).await.unwrap();
    let (files, ..) = moonlink::decode_read_state_for_testing(&read);
    assert_eq!(files.len(), 1);
    let mut rows =
        ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(&files[0]).unwrap())
            .unwrap()
            .build()
            .unwrap();
    let batch = rows.next().unwrap().unwrap();
    assert_eq!(batch.num_rows(), 1);
    assert!(rows.next().is_none());
    let value = |i| {
        batch
            .column(i)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0)
    };
    assert_eq!(value(0), "24:00:00");
    assert_eq!(value(1), "infinity");
    assert_eq!(value(2), "-infinity");
    assert_eq!(value(3), "1999-12-31 21:00:00+00");
    assert_eq!(value(4), r"\310");
    assert_eq!(
        value(5),
        format!("{}1.2300{}", "[".repeat(100), "]".repeat(100))
    );
    let list = |i| {
        batch
            .column(i)
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap()
            .value(0)
    };
    let dates = list(6);
    assert_eq!(
        dates
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .iter()
            .collect::<Vec<_>>(),
        vec![Some("-infinity"), None, Some("2000-02-29")]
    );
    let clocks = list(7);
    assert_eq!(
        clocks
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .iter()
            .collect::<Vec<_>>(),
        vec![Some("24:00:00"), Some("00:00:00.000001")]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn physical_native_temporals_reject_lossy_coercion() {
    let mut resources = TestResources::new(setup_connection().await);
    let name = format!("ml_native_{}", uuid::Uuid::new_v4().simple());
    resources.add_table(&name);
    let client = resources.client();
    client
        .batch_execute(&format!(
            "CREATE TABLE {name}(t time, d date, ts timestamp)"
        ))
        .await
        .unwrap();
    let mut stream = PhysicalStream::tail(&database_url()).await.unwrap();
    let schema = stream.heap_schema(&table(&name)).await.unwrap();
    for row in [
        "'24:00:00',NULL,NULL",
        "NULL,'-infinity',NULL",
        "NULL,NULL,'infinity'",
    ] {
        client
            .batch_execute(&format!("INSERT INTO {name} VALUES ({row})"))
            .await
            .unwrap();
        let record = read_heap(&mut stream, schema.relation().relfilenode).await;
        assert!(schema
            .decode(&record)
            .unwrap_err()
            .to_string()
            .contains("--temporal-text"));
    }
}
