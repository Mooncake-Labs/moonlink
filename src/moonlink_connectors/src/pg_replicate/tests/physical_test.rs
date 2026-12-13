#![cfg(feature = "physical-integration")]

use super::test_utils::{create_replication_client, database_url, setup_connection, TestResources};
use crate::pg_replicate::{
    clients::postgres::ReplicationClientError,
    conversions::{table_row::TableRowConverter, Cell},
    physical::{HeapChange, HeapSchema, PhysicalMirror, PhysicalStream, WalRecord},
    table::TableName,
};
use arrow_array::{Int32Array, StringArray};
use futures::{SinkExt, StreamExt};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serial_test::serial;
use std::{collections::HashSet, fs::File, path::Path, time::Duration};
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

// Read the *reopened* table's Parquet files, applying position deletes and
// the Iceberg deletion vectors. No rows come from the physical TID index.
async fn persisted_rows(mirror: &PhysicalMirror) -> Vec<(i32, String)> {
    let read = mirror
        .resources()
        .read_state_manager
        .try_read(Some(mirror.durable_lsn()))
        .await
        .unwrap();
    let (paths, puffins, vectors, positions) = moonlink::decode_read_state_for_testing(&read);
    let mut deleted: HashSet<_> = positions
        .iter()
        .map(|d| (d.data_file_number, d.data_file_row_number))
        .collect();
    for vector in vectors {
        let bytes = std::fs::read(&puffins[vector.puffin_file_number as usize]).unwrap();
        let start = vector.offset as usize;
        let blob = &bytes[start..start + vector.size as usize];
        assert_eq!(&blob[4..8], &[0xd1, 0xd3, 0x39, 0x64]);
        for pos in roaring::RoaringTreemap::deserialize_from(&blob[8..blob.len() - 4]).unwrap() {
            deleted.insert((vector.data_file_number, pos as u32));
        }
    }
    let mut rows = Vec::new();
    for (i, path) in paths.iter().enumerate() {
        let mut index = 0;
        for batch in ParquetRecordBatchReaderBuilder::try_new(File::open(path).unwrap())
            .unwrap()
            .build()
            .unwrap()
        {
            let batch = batch.unwrap();
            let ids = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            let values = batch
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            for j in 0..batch.num_rows() {
                if !deleted.contains(&(i as u32, index)) {
                    rows.push((ids.value(j), values.value(j).to_owned()));
                }
                index += 1;
            }
        }
    }
    rows.sort();
    rows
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
    // Iceberg advances but the WAL needed for the earlier open XID is retained.
    assert_eq!(mirror.checkpoint().await.unwrap().lsn, seed);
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
