//! All state needed to resume belongs to a single SQLite commit. The open
//! transaction spans many source commits. A crash before COMMIT rolls it back
//! to the previous WAL boundary, including the old pending transaction set.
use super::*;
use futures::TryStreamExt;
use rusqlite::{params, Connection, OptionalExtension};
use std::{
    borrow::Cow,
    fs::{self, File},
};
use tokio_postgres::Client;

#[derive(bincode::Encode, bincode::Decode, Clone, Debug)]
pub(super) struct Checkpoint {
    pub position: WalPosition,
    pub applied: u64,
    pub relation: Relation,
    pub source: String,
    pub destination: (String, Vec<String>, String),
    pub slot: String,
    pub major: u32,
    pub seed_pending: bool,
}

pub(super) struct Store {
    pub db: Connection,
    // Keep the lock through cancellation of a blocking worker.
    pub(super) writer_lock: Arc<File>,
}

impl Store {
    // A zero-byte SQLite file is created before the first transaction
    // commits. Its existence alone is not evidence of a durable seed.
    pub fn recover(dir: &Path) -> Result<(Self, Option<Checkpoint>)> {
        const MISSING: &str = "physical checkpoint missing; drop and re-create the mirror";
        if !dir.join("physical.sqlite").try_exists()? {
            return Err(Invalid(MISSING));
        }
        let (store, checkpoint) = Self::open(dir)?;
        Ok((store, Some(checkpoint.ok_or(Invalid(MISSING))?)))
    }

    pub fn open(dir: &Path) -> Result<(Self, Option<Checkpoint>)> {
        fs::create_dir_all(dir)?;
        let writer_lock = File::options()
            .write(true)
            .create(true)
            .truncate(false)
            .open(dir.join("writer.lock"))?;
        writer_lock.try_lock().map_err(|err| match err {
            std::fs::TryLockError::WouldBlock => super::super::PhysicalError::WriterBusy,
            std::fs::TryLockError::Error(err) => err.into(),
        })?;
        let path = dir.join("physical.sqlite");
        let db = Connection::open(&path)?;
        // Full-page WAL can exceed 8 KiB. Store blobs in leaf pages instead
        // of overflowing a small index page for almost every wide row. WAL
        // mode avoids a rollback-journal sync on every dirty cache eviction.
        db.execute_batch(
            "PRAGMA page_size=16384;
            PRAGMA journal_mode=WAL;
            PRAGMA synchronous=FULL;
            PRAGMA fullfsync=ON;
            PRAGMA journal_size_limit=67108864;
            PRAGMA cache_size=-32768;
            PRAGMA temp_store=FILE;
            PRAGMA trusted_schema=OFF;
            BEGIN IMMEDIATE;",
        )?;
        let version: u32 = db.query_row("PRAGMA user_version", [], |r| r.get(0))?;
        if version != 0 && version != 2 {
            return Err(Invalid("unknown physical state version"));
        }
        if version == 0 {
            db.execute_batch("CREATE TABLE checkpoint (k INTEGER PRIMARY KEY CHECK(k=1), data BLOB NOT NULL, crc INTEGER NOT NULL);
                CREATE TABLE heap(tid INTEGER PRIMARY KEY, bytes BLOB NOT NULL, crc INTEGER NOT NULL, size INTEGER NOT NULL);
                CREATE TABLE chunks(id INTEGER,seq INTEGER,tid INTEGER NOT NULL UNIQUE,bytes BLOB NOT NULL,crc INTEGER NOT NULL, PRIMARY KEY(id,seq)) WITHOUT ROWID;
                CREATE TABLE pending(xid INTEGER NOT NULL,lsn INTEGER PRIMARY KEY,finish INTEGER NOT NULL,toast INTEGER NOT NULL,raw BLOB NOT NULL,size INTEGER NOT NULL);
                CREATE INDEX pending_by_xid ON pending(xid,toast);
                PRAGMA user_version=2;")?;
        }
        db.execute_batch(
            "CREATE TEMP TABLE retired(tid INTEGER PRIMARY KEY);
            CREATE TEMP TABLE ordered(lsn INTEGER PRIMARY KEY, xid INTEGER NOT NULL);",
        )?;
        let store = Self {
            db,
            writer_lock: Arc::new(writer_lock),
        };
        let checkpoint = if version == 0 {
            store.import_legacy(dir)?
        } else {
            let (bytes, crc): (Vec<u8>, u32) =
                store
                    .db
                    .query_row("SELECT data,crc FROM checkpoint WHERE k=1", [], |row| {
                        Ok((row.get(0)?, row.get(1)?))
                    })?;
            if crc32c::crc32c(&bytes) != crc {
                return Err(Invalid("physical checkpoint checksum mismatch"));
            }
            Some(decode(&bytes)?)
        };
        Ok((store, checkpoint))
    }

    // Use the pending_by_xid index, including when the half-open range of
    // older normal XIDs straddles zero. This runs inside the WAL transaction
    // (and the read-ahead savepoint), together with the decoder position.
    pub fn discard_abandoned(&self, oldest: u32) -> Result<()> {
        let start = oldest.wrapping_sub(1 << 31);
        let sql = if start < oldest {
            "DELETE FROM pending WHERE xid >= ?1 AND xid < ?2"
        } else {
            "DELETE FROM pending WHERE xid >= ?1 OR xid < ?2"
        };
        self.db
            .prepare_cached(sql)?
            .execute(params![start, oldest])?;
        Ok(())
    }

    pub fn save(&self, checkpoint: &Checkpoint) -> Result<()> {
        let bytes = bincode::encode_to_vec(checkpoint, bincode::config::standard())
            .map_err(|_| Invalid("cannot encode physical checkpoint"))?;
        self.db.execute(
            "INSERT OR REPLACE INTO checkpoint VALUES(1,?1,?2)",
            params![&bytes, crc32c::crc32c(&bytes)],
        )?;
        self.db.execute_batch("COMMIT; BEGIN IMMEDIATE")?;
        Ok(())
    }

    pub fn insert(&self, tid: Tid, bytes: &[u8]) -> Result<()> {
        if tid.1 == 0 {
            return Err(Invalid("invalid heap offset"));
        }
        self.db
            .prepare_cached("INSERT INTO heap(tid,bytes,crc,size) VALUES(?1,?2,?3,?4)")?
            .execute(params![
                heap::tid_key(tid),
                pack(bytes).as_ref(),
                crc32c::crc32c(bytes),
                bytes.len()
            ])?;
        Ok(())
    }

    pub fn remove(&self, tid: Tid) -> Result<Vec<u8>> {
        let row = self
            .db
            .prepare_cached("DELETE FROM heap WHERE tid=?1 RETURNING bytes,crc,size")?
            .query_row([heap::tid_key(tid)], checked_tuple)
            .optional()?;
        row.ok_or(Invalid("missing heap predecessor"))
    }

    // The previous format stored fully assembled TOAST values and a map
    // from chunk TID to value ID. Chunk TIDs are only used for retirement.
    fn import_legacy(&self, dir: &Path) -> Result<Option<Checkpoint>> {
        #[derive(bincode::Decode)]
        struct Legacy {
            position: WalPosition,
            applied: u64,
            relation: Relation,
            source: String,
            destination: (String, Vec<String>, String),
            slot: String,
            tids: HashMap<Tid, u32>,
            values: HashMap<u32, (u32, Vec<u8>)>,
            rows: HashMap<Tid, Vec<u8>>,
        }
        let bytes = match fs::read(dir.join("heap.v1")) {
            Ok(bytes) => bytes,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        let (body, crc) = bytes.split_at(
            bytes
                .len()
                .checked_sub(4)
                .ok_or(Invalid("truncated physical checkpoint"))?,
        );
        if crc != crc32c::crc32c(body).to_le_bytes() {
            return Err(Invalid("physical checkpoint checksum mismatch"));
        }
        let old: Legacy = decode(body)?;
        let seed_pending = old.applied == 0 && !old.rows.is_empty();
        for (tid, tuple) in old.rows {
            self.insert(tid, &tuple)?;
        }
        let mut tids: HashMap<u32, Vec<Tid>> = HashMap::new();
        for (tid, id) in old.tids {
            tids.entry(id).or_default().push(tid);
        }
        for (id, (count, data)) in old.values {
            let indices = tids
                .remove(&id)
                .ok_or(Invalid("missing legacy TOAST TIDs"))?;
            if count == 0 || indices.len() != count as usize || data.len() < indices.len() {
                return Err(Invalid("inconsistent legacy TOAST count"));
            }
            for (i, tid) in indices.iter().enumerate() {
                let part =
                    &data[i * data.len() / indices.len()..(i + 1) * data.len() / indices.len()];
                heap::Toast(&self.db).append(*tid, id, i as u32, part)?;
            }
        }
        if !tids.is_empty() {
            return Err(Invalid("incomplete legacy TOAST data"));
        }
        Ok(Some(Checkpoint {
            position: old.position,
            applied: old.applied,
            relation: old.relation,
            source: old.source,
            destination: old.destination,
            slot: old.slot,
            major: 0,
            seed_pending,
        }))
    }
    /// A repeatable-read snapshot pins visible tuples against vacuum. SQL
    /// chooses only visible CTIDs. We need each tuple's actual storage bytes
    /// for subsequent WAL updates with prefix/suffix compression.
    pub async fn seed(&mut self, client: &Client, name: &str, schema: &HeapSchema) -> Result<()> {
        let exists: bool = client
            .query_one(&format!("SELECT EXISTS (SELECT FROM ONLY {name})"), &[])
            .await?
            .get(0);
        if !exists {
            return Ok(());
        }
        if let Some((oid, _)) = schema.toast {
            let relation: String = client
                .query_one(
                    "SELECT oid::regclass::text FROM pg_catalog.pg_class WHERE oid=$1",
                    &[&oid],
                )
                .await?
                .get(0);
            let sql = format!("SELECT split_part(trim(both '()' from ctid::text), ',', 1)::bigint,
                split_part(trim(both '()' from ctid::text), ',', 2)::int2, chunk_id, chunk_seq, chunk_data
                FROM {relation} ORDER BY chunk_id, chunk_seq");
            let chunks = client.query_raw(&sql, std::iter::empty::<&str>()).await?;
            tokio::pin!(chunks);
            while let Some(chunk) = chunks.try_next().await? {
                let tid = (chunk.get::<_, i64>(0) as u32, chunk.get::<_, i16>(1) as u16);
                heap::Toast(&self.db).append(
                    tid,
                    chunk.get(2),
                    chunk.get::<_, i32>(3) as u32,
                    chunk.get(4),
                )?;
            }
        }
        let namespace: String = client.query_opt(
            "SELECT n.nspname FROM pg_catalog.pg_extension e JOIN pg_catalog.pg_namespace n ON n.oid=e.extnamespace WHERE e.extname='pageinspect'",
            &[]).await?.ok_or(Invalid("install pageinspect to seed a nonempty physical mirror"))?.get(0);
        let sql = format!("SELECT blk, offsets, {}.get_raw_page($1, blk)
            FROM (SELECT split_part(trim(both '()' from ctid::text), ',', 1)::bigint AS blk,
                         array_agg(split_part(trim(both '()' from ctid::text), ',', 2)::int2) AS offsets
                  FROM ONLY {name} GROUP BY 1) visible", pg_escape::quote_identifier(&namespace));
        let pages = client.query_raw(&sql, [&name]).await?;
        tokio::pin!(pages);
        while let Some(page) = pages.try_next().await? {
            let block = page.get::<_, i64>(0) as u32;
            let data: &[u8] = page.get(2);
            for off in page.get::<_, Vec<i16>>(1) {
                let tuple = heap::image_tuple(data, Some(0), off as u16)?;
                self.insert((block, off as u16), tuple)?;
            }
        }
        Ok(())
    }
}

fn decode<T: bincode::Decode<()>>(body: &[u8]) -> Result<T> {
    let (value, consumed) = bincode::decode_from_slice(body, bincode::config::standard())
        .map_err(|_| Invalid("invalid physical checkpoint"))?;
    if consumed != body.len() {
        return Err(Invalid("trailing physical checkpoint data"));
    }
    Ok(value)
}

// Compress only when it saves space. Size equality identifies verbatim bytes.
// The original tuple checksum or PostgreSQL record CRC is verified after
// unpacking. Bound the allocation even if a stored length is corrupted.
const PACK_LIMIT: usize = 64 << 10;

pub(super) fn pack(bytes: &[u8]) -> Cow<'_, [u8]> {
    if (512..=PACK_LIMIT).contains(&bytes.len()) {
        let packed = lz4_flex::block::compress(bytes);
        if packed.len() + 64 < bytes.len() {
            return Cow::Owned(packed);
        }
    }
    Cow::Borrowed(bytes)
}

pub(super) fn unpack(bytes: &[u8], size: usize) -> rusqlite::Result<Vec<u8>> {
    if bytes.len() == size {
        return Ok(bytes.to_vec());
    }
    if bytes.len() < size && size <= PACK_LIMIT {
        if let Ok(raw) = lz4_flex::block::decompress(bytes, size) {
            if raw.len() == size {
                return Ok(raw);
            }
        }
    }
    Err(corrupt("invalid compressed physical state"))
}

fn corrupt(reason: &'static str) -> rusqlite::Error {
    rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Blob, reason.into())
}

pub(super) fn checked_tuple(row: &rusqlite::Row<'_>) -> rusqlite::Result<Vec<u8>> {
    let bytes = unpack(row.get_ref(0)?.as_blob()?, row.get(2)?)?;
    if crc32c::crc32c(&bytes) != row.get::<_, u32>(1)? {
        return Err(corrupt("physical tuple checksum mismatch"));
    }
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn state_compression_is_bounded_and_lossless() {
        let wide = vec![9; 8192];
        let packed = pack(&wide);
        assert!(packed.len() < wide.len());
        assert_eq!(unpack(&packed, wide.len()).unwrap(), wide);
        assert!(unpack(&packed, usize::MAX).is_err());
        assert!(unpack(&packed, wide.len() - 1).is_err());
        assert!(matches!(pack(b"short"), Cow::Borrowed(_)));
    }

    fn checkpoint() -> Checkpoint {
        Checkpoint {
            position: WalPosition {
                system_id: 123,
                timeline: 1,
                lsn: 1024,
            },
            applied: 512,
            relation: Relation {
                tablespace: 1,
                database: 2,
                relfilenode: 3,
            },
            slot: "mirror".into(),
            source: "source".into(),
            destination: ("warehouse".into(), vec!["public".into()], "events".into()),
            major: 17,
            seed_pending: false,
        }
    }

    #[test]
    fn abandoned_heap_and_toast_are_gone_before_xid_reuse() {
        let dir = tempfile::tempdir().unwrap();
        let (store, _) = Store::open(dir.path()).unwrap();
        for (lsn, xid) in [7, 7, 8, 10, u32::MAX].into_iter().enumerate() {
            store
                .db
                .execute(
                    "INSERT INTO pending VALUES(?1,?2,800,?3,x'12',1)",
                    params![xid, lsn, lsn == 1],
                )
                .unwrap();
        }
        store.save(&checkpoint()).unwrap();
        store.discard_abandoned(8).unwrap();
        store.save(&checkpoint()).unwrap();
        drop(store);
        let (store, _) = Store::open(dir.path()).unwrap();
        store
            .db
            .execute("INSERT INTO pending VALUES(7,55,900,0,x'55',1)", [])
            .unwrap();
        let remaining = store
            .db
            .prepare("SELECT xid,lsn FROM pending ORDER BY xid")
            .unwrap()
            .query_map([], |row| Ok((row.get::<_, u32>(0)?, row.get::<_, u32>(1)?)))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        assert_eq!(remaining, [(7, 55), (8, 2), (10, 3)]);
        // The opposite half of the circular ordering must retain post-wrap IDs.
        store.discard_abandoned(u32::MAX).unwrap();
        assert_eq!(
            store
                .db
                .query_row("SELECT COUNT(*) FROM pending", [], |r| r.get::<_, usize>(0))
                .unwrap(),
            3
        );
    }

    #[test]
    fn changes_and_pending_transactions_share_a_checkpoint() {
        let dir = tempfile::tempdir().unwrap();
        let (store, state) = Store::open(dir.path()).unwrap();
        assert!(state.is_none());
        assert!(Store::open(dir.path()).is_err());
        store.insert((42, 1), b"committed").unwrap();
        store
            .db
            .execute("INSERT INTO pending VALUES(7,768,800,0,x'12',1)", [])
            .unwrap();
        store.save(&checkpoint()).unwrap();
        store.db.execute("DELETE FROM pending", []).unwrap();
        store.remove((42, 1)).unwrap();
        store.insert((42, 2), b"unsynced").unwrap();
        drop(store);

        let (store, state) = Store::open(dir.path()).unwrap();
        assert_eq!(state.unwrap().position, checkpoint().position);
        assert_eq!(
            store
                .db
                .query_row("SELECT xid FROM pending", [], |r| r.get::<_, u32>(0))
                .unwrap(),
            7
        );
        assert_eq!(store.remove((42, 1)).unwrap(), b"committed");
        assert!(store.remove((42, 2)).is_err());
    }

    #[test]
    fn managed_restart_requires_a_committed_checkpoint() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path();
        assert!(Store::recover(dir).is_err());
        assert!(!dir.join("physical.sqlite").exists());
        File::create(dir.join("physical.sqlite")).unwrap();
        assert!(Store::recover(dir).is_err());
        let (store, _) = Store::open(dir).unwrap();
        store.save(&checkpoint()).unwrap();
        drop(store);
        let (_, recovered) = Store::recover(dir).unwrap();
        assert_eq!(recovered.unwrap().position, checkpoint().position);
    }

    #[test]
    fn corrupt_sqlite_rows_and_checkpoints_are_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let (store, _) = Store::open(dir.path()).unwrap();
        store.insert((1, 1), b"original").unwrap();
        store.save(&checkpoint()).unwrap();
        store.db.execute("UPDATE heap SET bytes=x'11'", []).unwrap();
        assert!(store.remove((1, 1)).is_err());
        store
            .db
            .execute_batch("UPDATE checkpoint SET data=x'11'; COMMIT")
            .unwrap();
        drop(store);
        assert!(matches!(
            Store::open(dir.path()),
            Err(Invalid("physical checkpoint checksum mismatch"))
        ));
    }

    #[test]
    fn import_v1_once_and_keep_pending_seed() {
        let dir = tempfile::tempdir().unwrap();
        let c = checkpoint();
        let legacy = (
            c.position,
            0u64,
            c.relation,
            c.source,
            c.destination,
            c.slot,
            (
                HashMap::from([((8u32, 1u16), 9u32), ((8, 2), 9)]),
                HashMap::from([(9u32, (2u32, b"value".to_vec()))]),
            ),
            HashMap::from([((13u32, 1u16), b"row".to_vec())]),
        );
        let mut bytes = bincode::encode_to_vec(legacy, bincode::config::standard()).unwrap();
        bytes.extend_from_slice(&crc32c::crc32c(&bytes).to_le_bytes());
        let path = dir.path().join("heap.v1");
        fs::write(&path, bytes).unwrap();
        let (store, state) = Store::open(dir.path()).unwrap();
        let mut state = state.unwrap();
        assert!(state.seed_pending);
        assert_eq!(state.major, 0);
        state.major = 17;
        store.save(&state).unwrap();
        drop(store);
        fs::write(path, b"stale").unwrap();
        let (store, state) = Store::open(dir.path()).unwrap();
        assert_eq!(state.unwrap().major, 17);
        assert_eq!(store.remove((13, 1)).unwrap(), b"row");
        let actual: String = store
            .db
            .query_row(
                "SELECT group_concat(bytes,'' ORDER BY seq) FROM chunks WHERE id=9",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(actual, "value");
    }

    #[test]
    fn corrupt_checkpoint_is_never_treated_as_a_fresh_mirror() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("heap.v1");
        for bytes in [b"".as_slice(), b"123", b"bad-checksum"] {
            fs::write(&path, bytes).unwrap();
            assert!(Store::open(dir.path()).is_err());
        }
    }
}
