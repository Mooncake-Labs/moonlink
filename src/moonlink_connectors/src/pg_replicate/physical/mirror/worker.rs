//! Blocking side of the physical mirror. SQLite owns the heap, TOAST chunks
//! and per-XID WAL. A single worker processes a bounded batch at a time.
use super::super::{reorder, WalRecord};
use super::{
    heap,
    state::{checked_tuple, pack, unpack, Store},
    *,
};
use moonlink::{row::RowValue, CommitState, ReplicationState};
use rusqlite::params;
use tokio::sync::mpsc;

pub(super) struct Worker {
    pub store: Store,
    pub schema: HeapSchema,
    pub checkpoint: Checkpoint,
    pub sender: mpsc::Sender<TableEvent>,
    pub commits: Arc<CommitState>,
    pub replication: Arc<ReplicationState>,
    pub replay_through: u64,
    pub queued_bytes: usize,
}

impl Worker {
    pub fn bootstrap(&mut self) -> Result<()> {
        if !self.checkpoint.seed_pending {
            return Ok(());
        }
        let boundary = self.checkpoint.position.lsn;
        if self.replay_through == 0 {
            // Use the ordinary transaction stream for a large initial copy.
            let mut output = Output::new(self, 1, boundary, boundary);
            let mut stmt = self.store.db.prepare("SELECT bytes,crc,size FROM heap")?;
            let rows = stmt.query_map([], checked_tuple)?;
            for tuple in rows {
                output.change(false, &tuple?)?;
            }
            output.finish()?;
        }
        self.checkpoint.applied = boundary;
        self.checkpoint.seed_pending = false;
        Ok(())
    }

    pub fn process(&mut self, records: &[WalRecord]) -> Result<Option<u64>> {
        let mut delivered = None;
        for record in records {
            if self.schema.matches(record) {
                if record.xid < 3 {
                    return Err(Invalid("heap change without transaction ID"));
                }
                self.store
                    .db
                    .prepare_cached(
                        "INSERT INTO pending(xid,lsn,finish,toast,raw,size) VALUES(?1,?2,?3,?4,?5,?6)",
                    )?
                    .execute(params![
                        record.xid,
                        record.start_lsn as i64,
                        record.end_lsn as i64,
                        self.schema.is_toast(record),
                        pack(&record.raw).as_ref(),
                        record.raw.len()
                    ])?;
            } else if let Some(oldest) = reorder::oldest_running(record)? {
                self.store.discard_abandoned(oldest)?;
            } else if let Some(tx) = reorder::finish(record, &self.schema)? {
                if self.complete(tx, record)? {
                    self.checkpoint.applied = record.end_lsn;
                    if record.end_lsn > self.replay_through {
                        delivered = Some(record.end_lsn);
                    }
                }
            }
            self.checkpoint.position.lsn = record.end_lsn;
        }
        // An LSN-fenced read can target an unrelated commit or an open
        // transaction. Once we have processed the batch, all visible changes
        // through this boundary are queued. This never acknowledges the slot.
        self.replication.mark(self.checkpoint.position.lsn);
        Ok(delivered)
    }

    fn complete(&mut self, tx: reorder::Completion<'_>, record: &WalRecord) -> Result<bool> {
        let db = &self.store.db;
        let xids = || {
            std::iter::once(tx.xid).chain(
                tx.children
                    .chunks_exact(4)
                    .map(|b| u32::from_le_bytes(b.try_into().unwrap())),
            )
        };
        let multiple = !tx.children.is_empty();
        let mut changed = false;
        if tx.commit {
            if multiple {
                // Merge children by LSN using a short-lived index of keys
                // only. Do not sort or materialize the transaction payload.
                let mut add = db.prepare_cached(
                    "INSERT INTO ordered SELECT lsn,xid FROM pending WHERE xid=?1",
                )?;
                for xid in xids() {
                    add.execute([xid])?;
                }
            }
            let sql = if multiple {
                "SELECT p.lsn,p.finish,p.raw,p.xid,p.size FROM ordered AS o CROSS JOIN pending AS p
                 WHERE p.xid=o.xid AND p.lsn=o.lsn AND p.toast=?1 ORDER BY o.lsn"
            } else {
                "SELECT lsn,finish,raw,xid,size FROM pending WHERE toast=?1 AND xid=?2 ORDER BY lsn"
            };
            let mut stmt = db.prepare_cached(sql)?;
            let mut output = Output::new(self, tx.xid, record.start_lsn, record.end_lsn);
            let mut speculative = HashMap::new();
            let toast = heap::Toast(db);
            let mut touched_toast = false;
            // A TOAST deletion can precede the main row's old-value lookup.
            for is_toast in [true, false] {
                if is_toast && self.schema.toast.is_none() {
                    continue;
                }
                let mut rows = if multiple {
                    stmt.query([is_toast])?
                } else {
                    stmt.query(params![is_toast, tx.xid])?
                };
                while let Some(row) = rows.next()? {
                    let start = row.get::<_, i64>(0)? as u64;
                    let end = row.get::<_, i64>(1)? as u64;
                    let raw = unpack(
                        row.get_ref(2)?
                            .as_blob()
                            .map_err(|_| Invalid("invalid pending WAL"))?,
                        row.get(4)?,
                    )?;
                    let mut wal = WalRecord::parse(start, end, raw.into(), self.checkpoint.major)?;
                    if wal.xid != row.get::<_, u32>(3)?
                        || self.schema.is_toast(&wal) != is_toast
                        || start >= end
                        || end > record.start_lsn
                    {
                        return Err(Invalid("corrupt pending transaction"));
                    }
                    heap::inflate_image(&mut wal)?;
                    let change = self
                        .schema
                        .raw_change(&wal)?
                        .ok_or(Invalid("missing queued change"))?;
                    if is_toast {
                        touched_toast = true;
                        toast.collect(change)?;
                        continue;
                    }
                    match change {
                        RawChange::Insert(tid, tuple, false) => output.insert(tid, tuple)?,
                        RawChange::Insert(tid, tuple, true) => {
                            if speculative.insert(tid, tuple.to_vec()).is_some() {
                                return Err(Invalid("duplicate speculative insert"));
                            }
                        }
                        RawChange::MultiInsert(tuples) => {
                            for (tid, tuple) in tuples {
                                output.insert(tid, tuple)?;
                            }
                        }
                        RawChange::Confirm(tid) => {
                            let tuple = speculative
                                .remove(&tid)
                                .ok_or(Invalid("missing speculative insert"))?;
                            output.insert(tid, &tuple)?;
                        }
                        RawChange::Cancel(tid) => {
                            speculative
                                .remove(&tid)
                                .ok_or(Invalid("missing speculative insert"))?;
                        }
                        RawChange::Update { from, to, new, .. } => {
                            let old = output.remove(from)?;
                            output.insert(to, &new.restore(&old)?)?;
                        }
                        RawChange::Delete(tid, _) => {
                            output.remove(tid)?;
                        }
                    }
                }
            }
            if !speculative.is_empty() {
                return Err(Invalid("unresolved speculative insert"));
            }
            if touched_toast {
                toast.purge()?;
            }
            if multiple {
                db.execute("DELETE FROM ordered", [])?;
            }
            changed = output.changed;
            let queued = output.finish()?;
            self.queued_bytes = queued;
        }
        let mut remove = db.prepare_cached("DELETE FROM pending WHERE xid=?1")?;
        for xid in xids() {
            remove.execute([xid])?;
        }
        Ok(changed)
    }
}

/// Keep publishing commits while Iceberg writes an earlier snapshot.
/// A SQLite savepoint separates the corresponding local state from changes
/// after that boundary. Only one flush can be in progress at a time.
#[derive(Default)]
pub(super) struct ReadAhead {
    records: Vec<WalRecord>,
    bytes: usize,
}

impl ReadAhead {
    pub fn has_capacity(&self) -> bool {
        // Allow at most one additional decoder batch past this budget.
        self.bytes < 8 << 20
    }

    pub fn push(&mut self, worker: &mut Worker, batch: Vec<WalRecord>) -> Result<()> {
        if self.records.is_empty() {
            worker.store.db.execute_batch("SAVEPOINT live_reads")?;
        }
        worker.process(&batch)?;
        self.bytes += batch.iter().map(WalRecord::retained_bytes).sum::<usize>();
        self.records.extend(batch);
        Ok(())
    }

    pub fn save(self, worker: &mut Worker, boundary: WalPosition, applied: u64) -> Result<()> {
        if self.records.is_empty() {
            if worker.checkpoint.position != boundary || worker.checkpoint.applied != applied {
                return Err(Invalid("incomplete WAL batch"));
            }
            return worker.store.save(&worker.checkpoint);
        }

        let latest = worker.checkpoint.position;
        let last_commit = worker.checkpoint.applied;
        worker
            .store
            .db
            .execute_batch("ROLLBACK TO live_reads; RELEASE live_reads")?;
        worker.checkpoint.position = boundary;
        worker.checkpoint.applied = applied;
        worker.store.save(&worker.checkpoint)?;

        // Rebuild only the working index. These records have already been
        // delivered to the live table. If we crash, PostgreSQL still has them.
        let floor = worker.replay_through;
        worker.replay_through = floor.max(last_commit);
        let result = worker.process(&self.records);
        worker.replay_through = floor;
        if result?.is_some()
            || worker.checkpoint.position != latest
            || worker.checkpoint.applied != last_commit
        {
            return Err(Invalid("inconsistent physical read-ahead replay"));
        }
        Ok(())
    }
}

// Small transactions fit in a single memory batch. When a transaction crosses
// this budget, hand rows to Moonlink's streamed transaction writer. Nothing
// becomes visible until Commit and a failed decode discards the whole stream.
const STREAM_THRESHOLD: usize = 2 << 20;
const QUEUE_BYTES: usize = 8 << 20;
const WRITER_TIMEOUT: Duration = Duration::from_secs(120);

// The worker runs on a blocking thread. Enter the async runtime only for
// backpressure. A stalled writer must not hold a checkpoint open forever.
fn enqueue(sender: &mpsc::Sender<TableEvent>, event: TableEvent, timeout: Duration) -> Result<()> {
    use mpsc::error::{SendTimeoutError, TrySendError};
    match sender.try_send(event) {
        Ok(()) => Ok(()),
        Err(TrySendError::Closed(_)) => Err(Invalid("Iceberg writer stopped")),
        Err(TrySendError::Full(event)) => tokio::runtime::Handle::current()
            .block_on(sender.send_timeout(event, timeout))
            .map_err(|e| match e {
                SendTimeoutError::Closed(_) => Invalid("Iceberg writer stopped"),
                SendTimeoutError::Timeout(_) => Invalid("Iceberg writer stalled"),
            }),
    }
}

struct Output<'a> {
    worker: &'a Worker,
    xid: u32,
    start: u64,
    end: u64,
    buffered: Vec<(bool, MoonlinkRow)>,
    bytes: usize,
    queued: usize,
    streaming: bool,
    changed: bool,
}

fn size(values: &[RowValue]) -> usize {
    std::mem::size_of_val(values)
        + values
            .iter()
            .map(|v| match v {
                RowValue::Array(v) | RowValue::Struct(v) => size(v),
                RowValue::ByteArray(b) => b.capacity(),
                _ => 0,
            })
            .sum::<usize>()
}

impl<'a> Output<'a> {
    fn new(worker: &'a Worker, xid: u32, start: u64, end: u64) -> Self {
        Self {
            worker,
            xid,
            start,
            end,
            buffered: vec![],
            bytes: 0,
            queued: worker.queued_bytes,
            streaming: false,
            changed: false,
        }
    }

    fn insert(&mut self, tid: Tid, tuple: &[u8]) -> Result<()> {
        self.worker.store.insert(tid, tuple)?;
        self.change(false, tuple)
    }

    fn remove(&mut self, tid: Tid) -> Result<Vec<u8>> {
        let old = self.worker.store.remove(tid)?;
        self.change(true, &old)?;
        Ok(old)
    }

    fn change(&mut self, delete: bool, tuple: &[u8]) -> Result<()> {
        self.changed = true;
        if self.end <= self.worker.replay_through {
            return Ok(());
        }
        let row: MoonlinkRow = PostgresTableRow(
            self.worker
                .schema
                .tuple_with_toast(tuple, Some(&heap::Toast(&self.worker.store.db)))?,
        )
        .into();
        self.bytes += size(&row.values) + 64;
        self.buffered.push((delete, row));
        if self.bytes >= STREAM_THRESHOLD {
            self.streaming = true;
            self.drain()?;
        }
        Ok(())
    }

    fn drain(&mut self) -> Result<()> {
        let xact_id = self.streaming.then_some(self.xid);
        let lsn = self.start;
        for (delete, row) in self.buffered.drain(..) {
            let event = if delete {
                TableEvent::Delete {
                    row,
                    lsn,
                    xact_id,
                    delete_if_exists: false,
                }
            } else {
                TableEvent::Append { row, lsn, xact_id }
            };
            enqueue(&self.worker.sender, event, WRITER_TIMEOUT)?;
        }
        self.queued += std::mem::take(&mut self.bytes);
        if self.queued >= QUEUE_BYTES {
            // The standard table channel is bounded by row count. A few
            // thousand wide rows would otherwise consume gigabytes.
            let (tx, rx) = std::sync::mpsc::sync_channel(1);
            enqueue(
                &self.worker.sender,
                TableEvent::IngestBarrier(tx),
                WRITER_TIMEOUT,
            )?;
            rx.recv_timeout(WRITER_TIMEOUT)
                .map_err(|_| Invalid("Iceberg writer stalled"))?;
            self.queued = 0;
        }
        Ok(())
    }

    fn finish(mut self) -> Result<usize> {
        if self.changed && self.end > self.worker.replay_through {
            self.drain()?;
            enqueue(
                &self.worker.sender,
                TableEvent::Commit {
                    lsn: self.end,
                    xact_id: self.streaming.then_some(self.xid),
                },
                WRITER_TIMEOUT,
            )?;
            self.worker.commits.mark(self.end);
            self.worker.replication.mark(self.end);
        }
        Ok(self.queued)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_stopped_or_stalled_writer_cannot_accept_a_commit() {
        tokio::task::spawn_blocking(|| {
            let (tx, rx) = mpsc::channel(1);
            let send = || {
                enqueue(
                    &tx,
                    TableEvent::Commit {
                        lsn: 123,
                        xact_id: None,
                    },
                    Duration::from_millis(10),
                )
            };
            send().unwrap();
            assert!(matches!(send(), Err(Invalid("Iceberg writer stalled"))));
            drop(rx);
            assert!(matches!(send(), Err(Invalid("Iceberg writer stopped"))));
        })
        .await
        .unwrap();
    }
}
