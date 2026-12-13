//! Run only via scripts/test-physical.sh --stress on a disposable primary.
#![cfg(all(feature = "physical-integration", unix))]
use futures::TryStreamExt;
use moonlink_connectors::pg_replicate::{physical::PhysicalMirror, table::TableName};
use std::{
    collections::HashMap,
    env,
    path::Path,
    process::{Child, Command},
    time::{Duration, Instant},
};
use tokio::time::sleep;
use tokio_postgres::{types::PgLsn, Client, NoTls};
mod common;

async fn connect() -> Client {
    let (client, connection) = tokio_postgres::connect(&env::var("DATABASE_URL").unwrap(), NoTls)
        .await
        .unwrap();
    tokio::spawn(async move { connection.await.unwrap() });
    client
}

struct Mirror(Child);
impl Drop for Mirror {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

impl Mirror {
    fn start(dir: &Path) -> Self {
        Self(
            Command::new(env!("CARGO_BIN_EXE_moonlink-physical"))
                .args(["public.stress", "stress_slot"])
                .arg(dir)
                .spawn()
                .unwrap(),
        )
    }

    // Sample the child only. The verifier and PostgreSQL are separate processes.
    fn sample(&mut self, peak: &mut u64) {
        assert!(self.0.try_wait().unwrap().is_none(), "mirror exited early");
        let ps = Command::new("ps")
            .args(["-o", "rss=", "-p", &self.0.id().to_string()])
            .output()
            .unwrap();
        *peak = (*peak).max(
            std::str::from_utf8(&ps.stdout)
                .unwrap()
                .trim()
                .parse()
                .unwrap(),
        );
    }

    async fn catch_up(&mut self, client: &Client, peak: &mut u64) {
        let target: PgLsn = client
            .query_one("SELECT pg_current_wal_insert_lsn()", &[])
            .await
            .unwrap()
            .get(0);
        let start = Instant::now();
        loop {
            self.sample(peak);
            let row = client.query_one("SELECT restart_lsn, active FROM pg_replication_slots WHERE slot_name='stress_slot'", &[]).await.unwrap();
            let pos: PgLsn = row.get(0);
            if row.get::<_, bool>(1) && pos >= target {
                return;
            }
            assert!(
                start.elapsed().as_secs() < 300,
                "stuck at {pos}, expected {target}"
            );
            sleep(Duration::from_millis(150)).await;
        }
    }

    async fn stop(mut self, client: &Client, crash: bool) {
        if crash {
            self.0.kill().unwrap();
        } else {
            assert!(Command::new("kill")
                .args(["-TERM", &self.0.id().to_string()])
                .status()
                .unwrap()
                .success());
        }
        let start = Instant::now();
        loop {
            if let Some(status) = self.0.try_wait().unwrap() {
                assert_eq!(status.success(), !crash);
                if !client
                    .query_one(
                        "SELECT active FROM pg_replication_slots WHERE slot_name='stress_slot'",
                        &[],
                    )
                    .await
                    .unwrap()
                    .get::<_, bool>(0)
                {
                    return;
                }
            }
            assert!(start.elapsed().as_secs() < 30, "shutdown stalled");
            sleep(Duration::from_millis(50)).await;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires a disposable PostgreSQL instance and several GiB of disk"]
async fn crash_replay_and_verify_iceberg() {
    assert_eq!(env::var("MOONLINK_DISPOSABLE_STRESS").as_deref(), Ok("1"));
    let count: i32 = env::var("PHYSICAL_STRESS_ROWS")
        .unwrap_or_else(|_| "270000".into())
        .parse()
        .unwrap();
    assert!(count >= 4096);
    let root = tempfile::tempdir().unwrap();
    let client = connect().await;
    client
        .batch_execute(
            "CREATE TABLE stress(i integer PRIMARY KEY, v text NOT NULL);
        ALTER TABLE stress ALTER COLUMN v SET STORAGE EXTERNAL;
        SELECT pg_create_physical_replication_slot('stress_slot',true);",
        )
        .await
        .unwrap();
    let mut peak = 0;
    let mut mirror = Mirror::start(root.path());
    mirror.catch_up(&client, &mut peak).await;
    let sql = if env::var("PHYSICAL_STRESS_DISTINCT").as_deref() == Ok("1") {
        "INSERT INTO stress SELECT i,
         (SELECT string_agg(md5(i::text || ':' || part::text),'') FROM generate_series(1,32) part)
         FROM generate_series(1,$1::int) i"
    } else {
        "INSERT INTO stress SELECT i,repeat(md5(i::text),32) FROM generate_series(1,$1::int) i"
    };
    let start = Instant::now();
    let params: &[&(dyn tokio_postgres::types::ToSql + Sync)] = &[&count];
    let mut insert = std::pin::pin!(client.execute(sql, params));
    let mut sample = tokio::time::interval(Duration::from_millis(150));
    loop {
        tokio::select! {
            r = &mut insert => {assert_eq!(r.unwrap(),count as u64); break;},
            _ = sample.tick() => mirror.sample(&mut peak),
        }
    }
    mirror.catch_up(&client, &mut peak).await;
    eprintln!("Bulk insert through durable slot feedback: {count} rows x 1024 bytes in {:.2}s, peak sampled RSS {} KiB", start.elapsed().as_secs_f64(),peak);
    eprintln!(
        "SQLite database after bulk commit: {} MiB",
        root.path()
            .join("state/physical.sqlite")
            .metadata()
            .unwrap()
            .len()
            >> 20
    );

    let slow = connect().await;
    slow.batch_execute(
        "BEGIN; INSERT INTO stress VALUES (-1,repeat('pending',5000)); SAVEPOINT inner_tx;
        INSERT INTO stress VALUES (-2,'must never appear'); ROLLBACK TO inner_tx;
        INSERT INTO stress VALUES (-3,'committed child'); RELEASE inner_tx;",
    )
    .await
    .unwrap();
    client
        .batch_execute("SET wal_compression=on; CHECKPOINT; INSERT INTO stress VALUES (-4,'fence')")
        .await
        .unwrap();
    mirror.catch_up(&client, &mut peak).await;
    mirror.stop(&client, true).await;
    slow.batch_execute("COMMIT").await.unwrap();
    let mut mirror = Mirror::start(root.path());
    mirror.catch_up(&client, &mut peak).await;
    eprintln!("Recovered an open transaction across SIGKILL and offline commit");

    client.batch_execute("SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots WHERE slot_name='stress_slot'; INSERT INTO stress VALUES (-5,'reconnected')").await.unwrap();
    mirror.catch_up(&client, &mut peak).await;
    let start = Instant::now();
    let mut writers = tokio::task::JoinSet::new();
    for writer in 0..8 {
        writers.spawn(async move {
            let c = connect().await;
            c.batch_execute("SET wal_compression=on").await.unwrap();
            for round in 0..100 {
                let first = 1 + writer * 512 + (round % 16) * 32;
                let last = first + 31;
                let end = if round % 7 == 0 { "ROLLBACK" } else { "COMMIT" };
                c.batch_execute(&format!(
                    "BEGIN;
                    INSERT INTO stress SELECT i,repeat(md5((i+{round})::text),36)
                        FROM generate_series({first},{last}) i
                        ON CONFLICT(i) DO UPDATE SET v=excluded.v;
                    SAVEPOINT s;
                    DELETE FROM stress WHERE i={first};
                    ROLLBACK TO s;
                    UPDATE stress SET v=repeat('toast-{round}',1200) WHERE i={first};
                    DELETE FROM stress WHERE i={last}; {end};"
                ))
                .await
                .unwrap();
            }
        });
    }
    while !writers.is_empty() {
        tokio::select! {
            result = writers.join_next() => result.unwrap().unwrap(),
            _ = sample.tick() => mirror.sample(&mut peak),
        }
    }
    mirror.catch_up(&client, &mut peak).await;
    eprintln!("Eight writers, 800 mixed transactions through durable feedback in {:.2}s, peak sampled RSS {} KiB", start.elapsed().as_secs_f64(),peak);
    mirror.stop(&client, false).await;

    // Reopen from disk and compare every live value byte-for-byte, including
    // any deleted/duplicated keys. Never use SQLite as the sink oracle.
    let table = TableName {
        schema: "public".into(),
        name: "stress".into(),
    };
    let mirror = PhysicalMirror::open_local(
        &env::var("DATABASE_URL").unwrap(),
        "stress_slot",
        table,
        root.path(),
    )
    .await
    .unwrap();
    let mut expected = HashMap::new();
    let rows = client
        .query_raw("SELECT i,v FROM stress", std::iter::empty::<&str>())
        .await
        .unwrap();
    tokio::pin!(rows);
    while let Some(row) = rows.try_next().await.unwrap() {
        expected.insert(row.get::<_, i32>(0), row.get::<_, String>(1));
    }
    let live = expected.len();
    common::visit_rows(&mirror, |id, value| {
        let postgres = expected
            .remove(&id)
            .unwrap_or_else(|| panic!("extra or duplicate key {id}"));
        assert!(postgres == value, "wrong value for {id}");
    })
    .await;
    assert!(expected.is_empty(), "{} rows missing", expected.len());
    eprintln!(
        "Verified all {live} live Iceberg rows against PostgreSQL, flush LSN {}",
        PgLsn::from(mirror.durable_lsn())
    );
}
