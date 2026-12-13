//! Run only via scripts/test-physical.sh on a disposable primary.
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
#[path = "physical_stress/history.rs"]
mod history;

fn setting(key: &str, default: usize, max: usize) -> usize {
    let value = match env::var(key) {
        Ok(s) => s.parse().unwrap_or_else(|_| panic!("invalid {key}")),
        Err(env::VarError::NotPresent) => default,
        Err(e) => panic!("{key}: {e}"),
    };
    assert!((1..=max).contains(&value), "{key} must be 1..={max}");
    value
}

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
    let clients = setting("PHYSICAL_STRESS_WRITERS", 8, 80);
    let rounds = setting("PHYSICAL_STRESS_ROUNDS", 100, 10_000);
    assert!(count >= 4096 && count >= (clients * 512) as i32);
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
    for writer in 0..clients {
        writers.spawn(async move {
            let c = connect().await;
            c.batch_execute("SET wal_compression=on").await.unwrap();
            for round in 0..rounds {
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
    eprintln!("{clients} writers, {} mixed transactions through durable feedback in {:.2}s, peak sampled RSS {} KiB", clients * rounds,start.elapsed().as_secs_f64(),peak);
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

/// Time the first successful union scan of each value while the ordinary
/// mirror loop is running, including its five-second persistence checkpoints.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires a disposable PostgreSQL instance"]
async fn commit_to_buffered_read() {
    use std::sync::Arc;
    use tokio::time::{interval, timeout, MissedTickBehavior};

    assert_eq!(env::var("MOONLINK_DISPOSABLE_STRESS").as_deref(), Ok("1"));
    let writers = setting("PHYSICAL_FRESHNESS_WRITERS", 1, 80);
    let writes = setting("PHYSICAL_FRESHNESS_WRITES", 200, 10_000);
    let interval_ms = setting("PHYSICAL_FRESHNESS_INTERVAL_MS", 100, 1000) as u64;
    let count = writes * writers;
    let budget = Duration::from_secs(40) + Duration::from_millis(interval_ms * writes as u64);
    eprintln!("Freshness: {writers} writers x {writes} inserts at {interval_ms} ms intervals");
    let root = tempfile::tempdir().unwrap();
    let client = connect().await;
    client
        .batch_execute(
            "CREATE TABLE fresh (id int PRIMARY KEY, v text NOT NULL);
         SELECT pg_create_physical_replication_slot('fresh_slot', true)",
        )
        .await
        .unwrap();
    let mirror = PhysicalMirror::open_local(
        &env::var("DATABASE_URL").unwrap(),
        "fresh_slot",
        TableName {
            schema: "public".into(),
            name: "fresh".into(),
        },
        root.path(),
    )
    .await
    .unwrap();
    let reader = mirror.reader();
    let flush = mirror.resources().table_event_manager.subscribe_flush_lsn();
    let (stop, done) = tokio::sync::oneshot::channel();
    // The synchronous Parquet verifier must not stop the WAL consumer every
    // time it scans. The full scan still counts against end-to-end freshness.
    let run = tokio::spawn(mirror.run_until(async {
        let _ = done.await;
    }));
    let exercise = async {
        let mut clients = Vec::new();
        for _ in 0..writers {
            clients.push(connect().await);
        }
        let mut jobs = tokio::task::JoinSet::new();
        let started = Instant::now();
        for (worker, client) in clients.into_iter().enumerate() {
            jobs.spawn(async move {
                let mut committed = Vec::with_capacity(writes);
                let mut pace = interval(Duration::from_millis(interval_ms));
                pace.set_missed_tick_behavior(MissedTickBehavior::Delay);
                for n in 0..writes {
                    pace.tick().await;
                    let id = (worker * writes + n) as i32;
                    client
                        .batch_execute(&format!(
                            "BEGIN; INSERT INTO fresh VALUES({id},'value-{id}'); COMMIT"
                        ))
                        .await
                        .unwrap();
                    committed.push((id as usize, Instant::now()));
                }
                committed
            });
        }
        let mut observed = vec![None; count];
        let mut previous = None;
        let mut before_first_flush = 0;
        let mut max_scan = Duration::ZERO;
        let mut scans = 0;
        loop {
            let read = reader.try_read(None).await.unwrap();
            let acquired = Instant::now();
            if previous.as_ref().is_none_or(|old| !Arc::ptr_eq(old, &read)) {
                let mut present = vec![false; count];
                common::visit_read(&read, |id, value| {
                    assert_eq!(value, format!("value-{id}"));
                    assert!(
                        !std::mem::replace(&mut present[id as usize], true),
                        "duplicate {id}"
                    );
                });
                let returned = Instant::now();
                scans += 1;
                max_scan = max_scan.max(returned.duration_since(acquired));
                let unflushed = *flush.borrow() == 0;
                for (first, found) in observed.iter_mut().zip(&present) {
                    if *found && first.is_none() {
                        *first = Some((acquired, returned));
                        before_first_flush += usize::from(unflushed);
                    }
                    assert!(first.is_none() || *found, "committed row disappeared");
                }
                if present.iter().all(|found| *found) {
                    break;
                }
                previous = Some(read);
            }
            sleep(Duration::from_millis(2)).await;
        }
        assert!(
            before_first_flush > 0,
            "no rows returned before the first Iceberg flush"
        );
        let mut latencies = Vec::with_capacity(count);
        let mut acquisitions = Vec::with_capacity(count);
        let mut last = started;
        while let Some(job) = jobs.join_next().await {
            for (id, commit) in job.unwrap() {
                last = last.max(commit);
                let (acquired, returned) = observed[id].unwrap();
                acquisitions.push(acquired.saturating_duration_since(commit));
                latencies.push(returned.saturating_duration_since(commit));
            }
        }
        assert_eq!(latencies.len(), count);
        latencies.sort_unstable();
        acquisitions.sort_unstable();
        eprintln!("{} verified states, longest scan {max_scan:?}, p99 to acquire a containing state {:?}, {:.0} acknowledged commits/s",
            scans, acquisitions[(count * 99).div_ceil(100)-1], count as f64 / last.duration_since(started).as_secs_f64());
        let percentile = |p: usize| latencies[(count * p).div_ceil(100) - 1];
        let within = latencies
            .iter()
            .filter(|&&t| t <= Duration::from_millis(200))
            .count();
        eprintln!("Commit to union read, {writers} writers, {count} commits, {within} within 200 ms, {before_first_flush} before first Iceberg flush. p50 {:?}, p95 {:?}, p99 {:?}, max {:?}", percentile(50),percentile(95),percentile(99),latencies.last().unwrap());
        stop.send(()).unwrap();
        percentile(99)
    };
    let (result, p99) = timeout(budget, async { tokio::join!(run, exercise) })
        .await
        .expect("timed out waiting for buffered reads");
    result.unwrap().unwrap();
    assert!(p99 <= Duration::from_millis(200), "p99 exceeded 200 ms");
}
