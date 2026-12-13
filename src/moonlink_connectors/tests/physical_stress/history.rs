//! Differential check for intermediate reads. A final scan alone cannot detect
//! an aborted row or half a transaction that disappeared before shutdown.
use super::{common, connect, setting, Client, PgLsn, PhysicalMirror, TableName};
use std::{collections::HashMap, env, sync::Arc, time::Duration};
use tokio::time::{sleep, timeout};

const WIDTH: usize = 8;

// Writers have disjoint key ranges. Each takes the same counter row lock LAST,
// after changing its own range. PostgreSQL holds it until commit or rollback.
// Consequently committed counter values are gap-free and in commit order.
// The separate SQL history records PostgreSQL's actual post-images, including
// NULL for a deleted key. No WAL decoder or mirror state produces the oracle.
fn log_range(first: usize, last: usize) -> String {
    format!(
        "UPDATE live SET v=(v::int+1)::text WHERE id=0;
         INSERT INTO history
           SELECT (SELECT v::int FROM live WHERE id=0), k, live.v
           FROM generate_series({first},{last}) AS keys(k)
           LEFT JOIN live ON live.id=k;"
    )
}

#[derive(Default)]
struct Oracle {
    version: i32,
    rows: HashMap<i32, String>,
    scans: usize,
    advances: usize,
}

impl Oracle {
    async fn check(&mut self, client: &Client, state: &moonlink::ReadState) {
        let mut actual = HashMap::new();
        common::visit_read(state, |id, v| {
            assert!(
                actual.insert(id, v.to_owned()).is_none(),
                "duplicate key {id}"
            );
        });
        let target = actual
            .remove(&0)
            .expect("missing commit counter")
            .parse::<i32>()
            .unwrap();
        assert!(
            target >= self.version,
            "read went backwards from {} to {target}",
            self.version
        );
        if target > self.version {
            let changes = client
                .query(
                    "SELECT n,id,v FROM history WHERE n>$1 AND n<=$2 ORDER BY n,id",
                    &[&self.version, &target],
                )
                .await
                .unwrap();
            for row in changes {
                let n: i32 = row.get(0);
                assert!(
                    n == self.version || n == self.version + 1,
                    "gap in source log at {n}"
                );
                self.version = n;
                let key = row.get(1);
                if let Some(value) = row.get::<_, Option<String>>(2) {
                    self.rows.insert(key, value);
                } else {
                    self.rows.remove(&key);
                }
            }
            assert_eq!(self.version, target, "counter visible before source commit");
            self.advances += 1;
        }
        assert_eq!(
            actual.len(),
            self.rows.len(),
            "wrong row count at commit {target}"
        );
        for (key, value) in actual {
            assert!(
                self.rows.get(&key) == Some(&value),
                "unexpected key or value {key} at commit {target}"
            );
        }
        self.scans += 1;
    }
}

fn transaction(lane: usize, step: usize, commit: bool) -> String {
    let first = lane * WIDTH + 1;
    let last = first + WIDTH - 1;
    let record = log_range(first, last);
    let end = if commit { "COMMIT" } else { "ROLLBACK" };
    let delete = first + step % WIDTH;
    format!(
        "BEGIN;
             INSERT INTO live SELECT i, '{lane}/{step}/'||i FROM generate_series({first},{last}) i
                  ON CONFLICT(id) DO UPDATE SET v=excluded.v;
             SAVEPOINT discarded;
             INSERT INTO live VALUES(-{first}, 'rolled back');
             DELETE FROM live WHERE id BETWEEN {first} AND {last};
             ROLLBACK TO discarded;
             SAVEPOINT kept;
             UPDATE live SET v=repeat(v,700) WHERE id={first};
             RELEASE kept;
             DELETE FROM live WHERE id={delete};
             {record} {end};"
    )
}

async fn writer(lane: usize, rounds: usize) {
    let client = connect().await;
    for step in 0..rounds {
        client
            .batch_execute(&transaction(lane, step, step % 7 != 0))
            .await
            .unwrap();
    }
}

async fn boundary(client: &Client) -> u64 {
    client
        .query_one("SELECT pg_current_wal_flush_lsn()", &[])
        .await
        .unwrap()
        .get::<_, PgLsn>(0)
        .into()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires a disposable PostgreSQL instance"]
async fn committed_prefixes() {
    assert_eq!(env::var("MOONLINK_DISPOSABLE_STRESS").as_deref(), Ok("1"));
    let writers = setting("PHYSICAL_HISTORY_WRITERS", 16, 80);
    let rounds = setting("PHYSICAL_HISTORY_ROUNDS", 300, 10_000);
    let commits = (writers * (rounds - rounds.div_ceil(7))) as i32;
    let root = tempfile::tempdir().unwrap();
    let client = connect().await;
    client
        .batch_execute(
            "CREATE TABLE live(id int PRIMARY KEY, v text NOT NULL);
         ALTER TABLE live ALTER COLUMN v SET STORAGE EXTERNAL;
         CREATE TABLE history(n int, id int, v text, PRIMARY KEY(n,id));
         CREATE TABLE barriers(id int);
         INSERT INTO live VALUES(0,'0');
         SELECT pg_create_physical_replication_slot('history_slot',true);",
        )
        .await
        .unwrap();
    let url = env::var("DATABASE_URL").unwrap();
    let open = || {
        PhysicalMirror::open_local(
            &url,
            "history_slot",
            TableName {
                schema: "public".into(),
                name: "live".into(),
            },
            root.path(),
        )
    };
    let mirror = open().await.unwrap();
    let reader = mirror.reader();
    let (stop, done) = tokio::sync::oneshot::channel();
    let run = tokio::spawn(mirror.run_until(async {
        let _ = done.await;
    }));
    let mut oracle = Oracle::default();
    let exercise = async {
        // Check every boundary in a short ordered run, including rollbacks.
        // A logged commit in another table forces the preceding WAL to disk.
        const STEPS: usize = 64;
        // These poison rows must never appear, even at a fence past their WAL.
        let slow = connect().await;
        slow.batch_execute(
            "BEGIN; INSERT INTO live SELECT -10000-i,repeat('poison',2048)
                            FROM generate_series(1,128) i;",
        )
        .await
        .unwrap();
        for step in 0..STEPS {
            let commit = step % 4 != 0;
            let expected = oracle.version + i32::from(commit);
            client
                .batch_execute(&transaction(writers, step, commit))
                .await
                .unwrap();
            client
                .batch_execute("INSERT INTO barriers VALUES(1)")
                .await
                .unwrap();
            let at = boundary(&client).await;
            oracle
                .check(&client, &reader.try_read(Some(at)).await.unwrap())
                .await;
            assert_eq!(oracle.version, expected, "wrong version at step {step}");
        }
        eprintln!(
            "Verified all {STEPS} fenced transactions through version {}",
            oracle.version
        );
        let base = oracle.version;
        let scanned = oracle.scans;
        let advanced = oracle.advances;
        let mut jobs = tokio::task::JoinSet::new();
        for lane in 0..writers {
            jobs.spawn(writer(lane, rounds));
        }
        let mut previous = None;
        while !jobs.is_empty() {
            tokio::select! {
                result = jobs.join_next() => result.unwrap().unwrap(),
                _ = sleep(Duration::from_millis(2)) => {
                    let state = reader.try_read(None).await.unwrap();
                    if previous.as_ref().is_none_or(|old| !Arc::ptr_eq(old, &state)) {
                        oracle.check(&client, &state).await;
                        previous = Some(state);
                    }
                }
            }
        }
        drop(previous);
        let at = boundary(&client).await;
        oracle
            .check(&client, &reader.try_read(Some(at)).await.unwrap())
            .await;
        assert_eq!(oracle.version, base + commits);
        slow.batch_execute("ROLLBACK").await.unwrap();
        eprintln!("Checked {} snapshots, {} distinct nonempty prefixes over {commits} commits and {} rollbacks by {writers} writers",
            oracle.scans - scanned, oracle.advances - advanced, writers * rounds - commits as usize);

        // Cross both the streamed transaction and backpressure thresholds.
        // Interleave live reads with this one transaction and require all
        // 1,024 x 12 KiB rows to appear with the counter or none of them.
        let big = connect().await;
        let sql = format!(
            "BEGIN; INSERT INTO live SELECT i,repeat('large-'||i,1024)
            FROM generate_series(100000,101023) i; {} COMMIT;",
            log_range(100000, 101023)
        );
        let write = big.batch_execute(&sql);
        tokio::pin!(write);
        let mut reads = 0;
        loop {
            tokio::select! {
                result = &mut write => { result.unwrap(); break; }
                _ = sleep(Duration::from_millis(5)) => {
                    oracle.check(&client, &reader.try_read(None).await.unwrap()).await;
                    reads += 1;
                }
            }
        }
        while oracle.version == base + commits {
            oracle
                .check(&client, &reader.try_read(None).await.unwrap())
                .await;
            reads += 1;
            sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(oracle.version, base + commits + 1);
        eprintln!(
            "Checked {reads} reads around 12 MiB commit through version {}",
            oracle.version
        );
        stop.send(()).unwrap();
    };
    let (result, ()) = timeout(Duration::from_secs(240), async {
        tokio::join!(run, exercise)
    })
    .await
    .expect("history test stalled");
    let durable = result.unwrap().unwrap();
    let reopened = open().await.unwrap();
    assert_eq!(reopened.durable_lsn(), durable);
    let read = reopened.reader().try_read(Some(durable)).await.unwrap();
    oracle.check(&client, &read).await;
    let rows = client
        .query("SELECT id,v FROM live WHERE id<>0", &[])
        .await
        .unwrap();
    assert_eq!(rows.len(), oracle.rows.len());
    for row in rows {
        assert_eq!(
            oracle.rows.get(&row.get::<_, i32>(0)).unwrap(),
            row.get::<_, &str>(1)
        );
    }
    eprintln!(
        "Reopened Iceberg matched PostgreSQL at version {} with {} rows including counter",
        oracle.version,
        oracle.rows.len() + 1
    );
}
