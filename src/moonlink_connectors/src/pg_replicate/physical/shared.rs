//! One physical connection per source cluster. Membership outlives a table
//! worker: a pending or failed recovery must still hold back slot feedback.
use super::{PhysicalError, PhysicalStream, Result, WalPosition, WalRecord};
use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    sync::{mpsc, oneshot, Notify},
    task::JoinHandle,
};

type Batch = Arc<Vec<WalRecord>>;

/// During a seed, WAL can move between the SQL snapshot and the new
/// reader attaching. Retain a bounded tail so a short copy doesn't need
/// to restart the walsender. Longer gaps rewind from the retained slot.
#[derive(Default)]
struct Tail {
    batches: VecDeque<(u64, Batch, usize)>,
    bytes: usize,
}

impl Tail {
    fn push(&mut self, from: u64, batch: &Batch) {
        let size = batch.iter().map(WalRecord::retained_bytes).sum::<usize>();
        self.batches.push_back((from, batch.clone(), size));
        self.bytes += size;
        while self.bytes > 8 << 20 {
            self.bytes -= self.batches.pop_front().unwrap().2;
        }
    }

    fn replay(&self, from: u64, to: u64) -> Option<Batch> {
        if self.batches.front()?.0 > from || self.batches.back()?.1.last()?.end_lsn != to {
            return None;
        }
        Some(Arc::new(
            self.batches
                .iter()
                .flat_map(|(_, batch, _)| batch.iter())
                .filter(|r| r.end_lsn > from)
                .cloned()
                .collect(),
        ))
    }
}

#[derive(Default)]
struct Member {
    // Zero means the table's recovery position is not known yet.
    durable: u64,
    reader: Option<Reader>,
}

struct Reader {
    uri: String,
    major: u32,
    // End of the last complete batch queued to this worker. Never used
    // for PostgreSQL feedback. A replacement worker starts from SQLite.
    queued: WalPosition,
    tx: mpsc::Sender<Batch>,
    ready: Option<oneshot::Sender<()>>,
}

fn feedback_floor(members: &HashMap<String, Member>) -> u64 {
    members
        .values()
        .map(|m| m.durable)
        .min()
        .unwrap_or_default()
}

#[derive(Default)]
struct Registry {
    members: Mutex<HashMap<String, Member>>,
    changed: Notify,
}

pub(crate) struct Group {
    pub cluster: Option<String>,
    registry: Arc<Registry>,
    task: JoinHandle<()>,
}

impl Drop for Group {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Group {
    pub fn new(slot: &str, cluster: Option<String>) -> Self {
        let registry = Arc::new(Registry::default());
        let task = tokio::spawn(registry.clone().run(slot.to_owned()));
        Self {
            cluster,
            registry,
            task,
        }
    }

    pub fn reserve(&self, id: &str) -> Registration {
        self.registry
            .members
            .lock()
            .unwrap()
            .entry(id.into())
            .or_default();
        self.registry.changed.notify_one();
        Registration {
            id: id.to_owned(),
            registry: self.registry.clone(),
        }
    }

    pub fn last(&self, id: &str) -> bool {
        let members = self.registry.members.lock().unwrap();
        members.len() == 1 && members.contains_key(id)
    }

    pub fn remove(&self, id: &str) -> bool {
        let mut members = self.registry.members.lock().unwrap();
        members.remove(id);
        self.registry.changed.notify_one();
        members.is_empty()
    }
}

#[derive(Clone)]
pub(crate) struct Registration {
    id: String,
    registry: Arc<Registry>,
}

impl Registration {
    pub(super) async fn subscribe(
        &self,
        uri: &str,
        major: u32,
        position: WalPosition,
    ) -> Result<Input> {
        // Backpressure is deliberate. Dropping a batch on lag would corrupt
        // the transaction history. All recipients share the same WAL bytes.
        let (tx, rx) = mpsc::channel(4);
        let (ready, wait) = oneshot::channel();
        {
            let mut members = self.registry.members.lock().unwrap();
            let member = members
                .get_mut(&self.id)
                .ok_or(PhysicalError::Invalid("mirror removed"))?;
            if member.durable > position.lsn {
                return Err(PhysicalError::Invalid("physical checkpoint regressed"));
            }
            member.durable = position.lsn;
            member.reader = Some(Reader {
                uri: uri.into(),
                major,
                queued: position,
                tx,
                ready: Some(ready),
            });
        }
        self.registry.changed.notify_one();
        let input = Input::Shared(Feed {
            registration: self.clone(),
            rx,
            position,
        });
        tokio::time::timeout(Duration::from_secs(30), wait)
            .await
            .map_err(|_| {
                std::io::Error::new(std::io::ErrorKind::TimedOut, "physical stream startup")
            })?
            .map_err(|_| PhysicalError::Invalid("WAL stream ended"))?;
        Ok(input)
    }
}

impl Registry {
    async fn run(self: Arc<Self>, slot: String) {
        loop {
            self.changed.notified().await;
            if let Err(error) = self.stream(&slot).await {
                tracing::warn!(%slot, %error, "shared physical stream stopped");
                // Invalidate every reader together. The existing table
                // supervisors reopen from each table's own saved position.
                for member in self.members.lock().unwrap().values_mut() {
                    member.reader = None;
                }
            }
        }
    }

    async fn stream(&self, slot: &str) -> Result<()> {
        let mut stream: Option<PhysicalStream> = None;
        let mut tail = Tail::default();
        loop {
            let plan = {
                let mut members = self.members.lock().unwrap();
                let floor = feedback_floor(&members);
                let mut targets = Vec::new();
                let mut resume = None;
                for (id, member) in members.iter_mut() {
                    let Some(reader) = &mut member.reader else {
                        continue;
                    };
                    if reader.tx.is_closed() {
                        member.reader = None;
                        continue;
                    }
                    let cursor = reader.queued;
                    if let Some(current) = stream.as_ref() {
                        let pos = current.position();
                        if pos.system_id != cursor.system_id
                            || pos.timeline != cursor.timeline
                            || current.major != reader.major
                        {
                            return Err(PhysicalError::Invalid("inconsistent shared WAL source"));
                        }
                        if pos.lsn > cursor.lsn && reader.ready.is_some() {
                            if let Some(batch) = tail.replay(cursor.lsn, pos.lsn) {
                                if reader.tx.try_send(batch).is_ok() {
                                    reader.queued = pos;
                                }
                            }
                        }
                        if pos.lsn <= reader.queued.lsn {
                            if let Some(ready) = reader.ready.take() {
                                let _ = ready.send(());
                            }
                            targets.push((id.clone(), reader.tx.clone(), reader.queued.lsn));
                            continue;
                        }
                    }
                    if resume
                        .as_ref()
                        .is_none_or(|(_, pos, _): &(_, WalPosition, _)| cursor.lsn < pos.lsn)
                    {
                        resume = Some((reader.uri.clone(), cursor, reader.major));
                    }
                }
                (floor, targets, resume)
            };
            let (floor, targets, resume) = plan;
            if let Some((uri, position, major)) = resume {
                // A newly restored member may start behind the live stream.
                // Rewind once, skipping queued prefixes for faster readers.
                tail = Tail::default();
                drop(stream.take());
                let mut retries = 0;
                let connected = loop {
                    match PhysicalStream::resume(&uri, slot, position).await {
                        Err(PhysicalError::Postgres(e))
                            if e.code()
                                == Some(&tokio_postgres::error::SqlState::OBJECT_IN_USE)
                                && retries < 50 =>
                        {
                            retries += 1;
                            tokio::time::sleep(Duration::from_millis(50)).await;
                        }
                        result => break result?,
                    }
                };
                if connected.major != major {
                    return Err(PhysicalError::Invalid("inconsistent source WAL version"));
                }
                stream = Some(connected);
                continue;
            }
            if targets.is_empty() {
                return Ok(());
            }
            let current = stream.as_mut().unwrap();
            if floor > current.flushed && floor <= current.position().lsn {
                current.acknowledge_through(floor).await?;
            }
            let from = current.position().lsn;
            let records = tokio::select! {
                biased;
                _ = self.changed.notified() => continue,
                batch = current.next_batch() => Arc::new(batch?),
            };
            let end = current.position().lsn;
            if floor == 0 {
                tail.push(from, &records);
            } else if !tail.batches.is_empty() {
                tail = Tail::default();
            }
            for (id, tx, queued) in targets {
                if end <= queued {
                    continue;
                }
                if let Err(mpsc::error::TrySendError::Full(batch)) = tx.try_send(records.clone()) {
                    let _ = current.with_heartbeat(tx.send(batch)).await?;
                }
                let mut members = self.members.lock().unwrap();
                if let Some(reader) = members.get_mut(&id).and_then(|m| m.reader.as_mut()) {
                    if reader.tx.same_channel(&tx) {
                        reader.queued.lsn = end;
                    }
                }
            }
        }
    }
}

pub(super) struct Feed {
    registration: Registration,
    rx: mpsc::Receiver<Batch>,
    position: WalPosition,
}

impl Drop for Feed {
    fn drop(&mut self) {
        self.rx.close();
        self.registration.registry.changed.notify_one();
    }
}

pub(super) enum Input {
    Dedicated(Box<PhysicalStream>),
    Shared(Feed),
}

impl Input {
    pub fn position(&self) -> WalPosition {
        match self {
            Self::Dedicated(stream) => stream.position(),
            Self::Shared(feed) => feed.position,
        }
    }

    pub async fn next_record(&mut self) -> Result<WalRecord> {
        match self {
            Self::Dedicated(stream) => stream.next_record().await,
            Self::Shared(_) => Err(PhysicalError::Invalid(
                "service streams require batch delivery",
            )),
        }
    }

    pub async fn next_batch(&mut self) -> Result<Batch> {
        match self {
            Self::Dedicated(stream) => Ok(Arc::new(stream.next_batch().await?)),
            Self::Shared(feed) => {
                let batch = feed
                    .rx
                    .recv()
                    .await
                    .ok_or(PhysicalError::Invalid("WAL stream ended"))?;
                let skip = batch.partition_point(|r| r.end_lsn <= feed.position.lsn);
                if skip == batch.len() || batch[skip].start_lsn < feed.position.lsn {
                    return Err(PhysicalError::Invalid(
                        "shared WAL boundary is not record aligned",
                    ));
                }
                feed.position.lsn = batch.last().unwrap().end_lsn;
                Ok(if skip == 0 {
                    batch
                } else {
                    Arc::new(batch[skip..].to_vec())
                })
            }
        }
    }

    pub async fn acknowledge_through(&mut self, lsn: u64) -> Result<()> {
        match self {
            Self::Dedicated(stream) => stream.acknowledge_through(lsn).await,
            Self::Shared(feed) => {
                let reg = &feed.registration;
                let mut members = reg.registry.members.lock().unwrap();
                let member = members
                    .get_mut(&reg.id)
                    .ok_or(PhysicalError::Invalid("mirror removed"))?;
                if lsn < member.durable || lsn > feed.position.lsn {
                    return Err(PhysicalError::Invalid("invalid shared WAL acknowledgement"));
                }
                if lsn != member.durable {
                    member.durable = lsn;
                    reg.registry.changed.notify_one();
                }
                Ok(())
            }
        }
    }

    pub async fn with_heartbeat<T>(
        &mut self,
        task: impl std::future::Future<Output = T>,
    ) -> Result<T> {
        match self {
            Self::Dedicated(stream) => stream.with_heartbeat(task).await,
            Self::Shared(_) => Ok(task.await),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn batch(start: u64, end: u64) -> Batch {
        Arc::new(vec![WalRecord {
            start_lsn: start,
            end_lsn: end,
            previous_lsn: 0,
            xid: 10,
            rmid: 1,
            info: 0,
            blocks: vec![],
            main_data: Default::default(),
            raw: Default::default(),
        }])
    }

    #[tokio::test]
    async fn unknown_or_stopped_member_pins_feedback_until_removal() {
        let group = Group::new("unused", None);
        let registration = group.reserve("fast");
        let (_, rx) = mpsc::channel(1);
        let mut input = Input::Shared(Feed {
            registration,
            position: WalPosition {
                system_id: 1,
                timeline: 1,
                lsn: 96,
            },
            rx,
        });
        let floor = || feedback_floor(&group.registry.members.lock().unwrap());
        input.acknowledge_through(64).await.unwrap();
        assert_eq!(floor(), 64);
        group.reserve("pending");
        input.acknowledge_through(96).await.unwrap();
        assert_eq!(floor(), 0);
        assert!(input.acknowledge_through(97).await.is_err());
        assert!(input.acknowledge_through(80).await.is_err());
        group
            .registry
            .members
            .lock()
            .unwrap()
            .get_mut("pending")
            .unwrap()
            .durable = 72;
        assert_eq!(floor(), 72);
        assert!(!group.remove("pending"));
        assert_eq!(floor(), 96);
        assert!(group.remove("fast"));
        assert!(input.acknowledge_through(96).await.is_err());
    }

    #[test]
    fn seed_tail_never_replays_incomplete_history() {
        let mut tail = Tail::default();
        tail.push(40, &batch(40, 64));
        tail.push(64, &batch(64, 88));
        assert!(tail.replay(32, 88).is_none());
        assert!(tail.replay(64, 96).is_none());
        let batch = tail.replay(64, 88).unwrap();
        assert_eq!(batch.len(), 1);
        assert_eq!(batch[0].start_lsn, 64);
    }
}
