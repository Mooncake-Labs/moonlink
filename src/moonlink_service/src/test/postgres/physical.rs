//! Physical service regressions on an isolated PostgreSQL cluster.
use super::*;
use std::time::Duration;
use tokio::time::{sleep, timeout};
use tokio_postgres::Client;

const SENTINEL: &str = "moonlink_physical_00000000000000000000000000000001";

async fn create_blocked(
    stream: &mut tokio::net::UnixStream,
    uri: &str,
) -> moonlink_rpc::Result<()> {
    moonlink_rpc::create_table(
        stream,
        DATABASE.into(),
        "blocked".into(),
        "public.src".into(),
        uri.into(),
        "{}".into(),
    )
    .await
}

async fn deny_new_sessions(admin: &Client, source: &Client, kill_owner: bool) -> String {
    let waiting = "SELECT 1 FROM pg_locks WHERE relation='src'::regclass
                   AND mode='ShareLock' AND NOT granted";
    while source.query_opt(waiting, &[]).await.unwrap().is_none() {
        sleep(Duration::from_millis(10)).await;
    }
    let slot: String = admin
        .query_one(
            "SELECT slot_name FROM pg_replication_slots WHERE slot_name<>$1",
            &[&SENTINEL],
        )
        .await
        .unwrap()
        .get(0);
    assert!(slot.starts_with("moonlink_physical_"));
    admin
        .batch_execute("ALTER DATABASE ml_bootstrap ALLOW_CONNECTIONS false")
        .await
        .unwrap();
    if kill_owner {
        let killed: bool = admin
            .query_one(
                "SELECT pg_terminate_backend(pid, 5000) FROM pg_stat_activity
                 WHERE datname='ml_bootstrap' AND state='idle'
                   AND query LIKE '%pg_create_physical_replication_slot%'",
                &[],
            )
            .await
            .unwrap()
            .get(0);
        assert!(killed);
    }
    source.batch_execute("ROLLBACK").await.unwrap();
    slot
}

/// Deny fresh sessions between slot reservation and catalog discovery.
/// Only the database created here is taken offline. Run both with and
/// without the SQL connection that created the physical slot.
#[tokio::test]
#[serial]
#[ignore = "scripts/test-physical.sh --service"]
async fn interrupted_bootstrap_releases_only_its_slot() {
    let admin = pg::connect().await;
    let uri = std::env::var("MOONLINK_BOOTSTRAP_TEST_URI").unwrap();
    admin
        .batch_execute("CREATE DATABASE ml_bootstrap")
        .await
        .unwrap();
    let (source, connection) = tokio_postgres::connect(&uri, tokio_postgres::NoTls)
        .await
        .unwrap();
    tokio::spawn(connection);
    source
        .batch_execute(&format!(
            "CREATE EXTENSION pageinspect;
             CREATE TABLE src(id int);
             SELECT pg_create_physical_replication_slot('{SENTINEL}', true);"
        ))
        .await
        .unwrap();
    let service = TestService::start().await;
    let mut stream = service.connect().await;
    for kill_owner in [false, true] {
        source
            .batch_execute("BEGIN; LOCK TABLE src IN ROW EXCLUSIVE MODE")
            .await
            .unwrap();
        let (result, slot) = timeout(Duration::from_secs(20), async {
            tokio::join!(
                create_blocked(&mut stream, &uri),
                deny_new_sessions(&admin, &source, kill_owner),
            )
        })
        .await
        .expect("bootstrap never reached its seed lock or failed to unwind");
        let err = result.unwrap_err().to_string();
        assert!(err.contains("not currently accepting connections"), "{err}");
        let retained = || async {
            admin
                .query_opt(
                    "SELECT 1 FROM pg_replication_slots WHERE slot_name=$1",
                    &[&slot],
                )
                .await
        };
        assert_eq!(retained().await.unwrap().is_some(), kill_owner);
        admin
            .batch_execute("ALTER DATABASE ml_bootstrap ALLOW_CONNECTIONS true")
            .await
            .unwrap();
        // Neither an explicit DROP nor a second CREATE should be
        // necessary to reclaim the failed attempt.
        let dir = service.socket_path().with_file_name("physical").join(&slot);
        timeout(Duration::from_secs(75), async {
            while retained().await.unwrap().is_some() || dir.exists() {
                sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .unwrap();
        // Reuse the same name to prove durable metadata was removed.
        create_blocked(&mut stream, &uri).await.unwrap();
        source
            .batch_execute("INSERT INTO src VALUES (1)")
            .await
            .unwrap();
        let lsn = pg::current_wal_lsn(&source).await;
        assert_eq!(scan_row_count(&mut stream, "blocked", lsn).await, 1);
        moonlink_rpc::drop_table(&mut stream, DATABASE.into(), "blocked".into())
            .await
            .unwrap();
        source.batch_execute("TRUNCATE src").await.unwrap();
        assert_eq!(
            admin
                .query_one("SELECT slot_name FROM pg_replication_slots", &[])
                .await
                .unwrap()
                .get::<_, String>(0),
            SENTINEL
        );
        assert!(moonlink_rpc::list_tables(&mut stream)
            .await
            .unwrap()
            .is_empty());
    }
    admin
        .execute("SELECT pg_drop_replication_slot($1)", &[&SENTINEL])
        .await
        .unwrap();
    drop(source);
    admin
        .batch_execute("DROP DATABASE ml_bootstrap WITH (FORCE)")
        .await
        .unwrap();
}

/// Run on a fresh cluster so every publication and slot is attributable to this call.
#[tokio::test]
#[serial]
#[ignore = "scripts/test-physical.sh --service"]
async fn service_without_logical_decoding() {
    let pg = pg::connect().await;
    let table = "service_physical_test";
    let level: String = pg.query_one("SHOW wal_level", &[]).await.unwrap().get(0);
    assert_eq!(level, "replica");
    pg::create_source_table(&pg, table, 2).await;
    let service = TestService::start().await;
    let mut stream = service.connect().await;
    create_mirror_table(&mut stream, table, "{}").await.unwrap();
    let row = pg
        .query_one(
            "SELECT slot_name FROM pg_replication_slots WHERE slot_type='physical'
            AND active AND NOT temporary AND plugin IS NULL",
            &[],
        )
        .await
        .unwrap();
    let slot: String = row.get(0);
    assert!(slot.starts_with("moonlink_physical_"));
    let publication = pg
        .query_opt("SELECT 1 FROM pg_publication LIMIT 1", &[])
        .await
        .unwrap();
    assert!(publication.is_none());
    pg.batch_execute(
        "BEGIN;
        INSERT INTO service_physical_test VALUES (3,'commit');
        SAVEPOINT discard;
        INSERT INTO service_physical_test VALUES (4,'abort');
        ROLLBACK TO discard;
        COMMIT;",
    )
    .await
    .unwrap();
    let lsn = pg::current_wal_lsn(&pg).await;
    assert_eq!(scan_row_count(&mut stream, table, lsn).await, 3);
    moonlink_rpc::create_snapshot(&mut stream, DATABASE.into(), table.into(), lsn)
        .await
        .unwrap();
    // A fresh SQL session sends LSN 0. A previous successful snapshot
    // must not satisfy this new request while visible changes are pending.
    pg.batch_execute("INSERT INTO service_physical_test VALUES (5,'new')")
        .await
        .unwrap();
    let lsn = pg::current_wal_lsn(&pg).await;
    assert_eq!(scan_row_count(&mut stream, table, lsn).await, 4);
    let mut fresh = service.connect().await;
    moonlink_rpc::create_snapshot(&mut fresh, DATABASE.into(), table.into(), 0)
        .await
        .unwrap();
    let tables = moonlink_rpc::list_tables(&mut fresh).await.unwrap();
    let status = &tables[0];
    assert_eq!(status.flush_lsn, Some(status.commit_lsn), "{status:?}");
    moonlink_rpc::drop_table(&mut stream, DATABASE.into(), table.into())
        .await
        .unwrap();
    assert!(pg
        .query_opt("SELECT 1 FROM pg_replication_slots LIMIT 1", &[])
        .await
        .unwrap()
        .is_none());
    assert!(moonlink_rpc::list_tables(&mut stream)
        .await
        .unwrap()
        .is_empty());
    pg::drop_source_table(&pg, table).await;
}

/// PostgreSQL WAL identifies a relation by database, tablespace and file.
/// A second database on the same server must use the same sender, even
/// when the source URI and the contents of identically named tables differ.
#[tokio::test]
#[serial]
#[ignore = "scripts/test-physical.sh --service"]
async fn one_slot_across_databases_survives_first_member_removal() {
    let first = pg::connect().await;
    first
        .batch_execute("CREATE DATABASE ml_bootstrap")
        .await
        .unwrap();
    let uri = std::env::var("MOONLINK_BOOTSTRAP_TEST_URI").unwrap();
    let (second, connection) = tokio_postgres::connect(&uri, tokio_postgres::NoTls)
        .await
        .unwrap();
    tokio::spawn(connection);
    second
        .batch_execute("CREATE EXTENSION pageinspect")
        .await
        .unwrap();
    pg::create_source_table(&first, "shared_src", 1).await;
    pg::create_source_table(&second, "shared_src", 5).await;
    let service = TestService::start().await;
    let mut stream = service.connect().await;
    create_mirror_table(&mut stream, "shared_src", "{}")
        .await
        .unwrap();
    let slot = || async {
        let row = first
            .query_one(
                "SELECT slot_name, active_pid FROM pg_replication_slots",
                &[],
            )
            .await
            .unwrap();
        (row.get::<_, String>(0), row.get::<_, i32>(1))
    };
    let original = slot().await;
    moonlink_rpc::create_table(
        &mut stream,
        DATABASE.into(),
        "second".into(),
        "public.shared_src".into(),
        uri,
        "{}".into(),
    )
    .await
    .unwrap();
    assert_eq!(slot().await, original);
    first
        .batch_execute("INSERT INTO shared_src VALUES(2,'a')")
        .await
        .unwrap();
    second
        .batch_execute("INSERT INTO shared_src VALUES(6,'b'), (7,'c')")
        .await
        .unwrap();
    let lsn = pg::current_wal_lsn(&second).await;
    assert_eq!(scan_row_count(&mut stream, "shared_src", lsn).await, 2);
    assert_eq!(scan_row_count(&mut stream, "second", lsn).await, 7);
    moonlink_rpc::drop_table(&mut stream, DATABASE.into(), "shared_src".into())
        .await
        .unwrap();
    assert_eq!(slot().await, original);
    second
        .batch_execute("INSERT INTO shared_src VALUES(8,'survivor')")
        .await
        .unwrap();
    assert_eq!(
        scan_row_count(&mut stream, "second", pg::current_wal_lsn(&second).await).await,
        8
    );
    moonlink_rpc::drop_table(&mut stream, DATABASE.into(), "second".into())
        .await
        .unwrap();
    assert!(first
        .query_opt("SELECT 1 FROM pg_replication_slots LIMIT 1", &[])
        .await
        .unwrap()
        .is_none());
    pg::drop_source_table(&first, "shared_src").await;
    drop(second);
    first
        .batch_execute("DROP DATABASE ml_bootstrap WITH (FORCE)")
        .await
        .unwrap();
}
