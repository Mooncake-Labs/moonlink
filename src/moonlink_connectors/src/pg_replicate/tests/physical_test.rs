#![cfg(feature = "physical-integration")]

use super::test_utils::{create_replication_client, database_url, setup_connection, TestResources};
use crate::pg_replicate::{
    clients::postgres::ReplicationClientError,
    physical::{PhysicalStream, WalRecord},
};
use serial_test::serial;
use std::time::Duration;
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
