//! Transaction boundaries from PostgreSQL access/xact.h. Savepoint changes
//! have independent XIDs. The completion record lists the surviving children,
//! even when no XLOG_XACT_ASSIGNMENT record was written.
use super::{HeapSchema, PhysicalError::Invalid, Relation, Result, WalRecord};
use bytes::Buf;
use std::collections::HashMap;

pub struct CommittedTransaction {
    pub xid: u32,
    pub commit_lsn: u64,
    pub end_lsn: u64,
    pub records: Vec<WalRecord>,
}

/// Buffer only records touching the requested heap. Delay tuple decoding until
/// commit so even unreadable values in rolled-back transactions are harmless.
/// On error discard the buffer and resume from the durable checkpoint.
pub struct ReorderBuffer {
    pending: HashMap<u32, Vec<WalRecord>>,
    bytes: usize,
    limit: usize,
}

impl ReorderBuffer {
    /// Limit the total WAL bytes retained across all open transactions.
    pub fn new(limit: usize) -> Self {
        Self {
            pending: HashMap::new(),
            bytes: 0,
            limit,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.pending.is_empty()
    }

    fn discard_abandoned(&mut self, oldest: u32) {
        self.pending.retain(|&xid, records| {
            if precedes(xid, oldest) {
                self.bytes -= records.iter().map(WalRecord::retained_bytes).sum::<usize>();
                return false;
            }
            true
        });
    }

    pub fn push(
        &mut self,
        schema: &HeapSchema,
        mut record: WalRecord,
    ) -> Result<Option<CommittedTransaction>> {
        if schema.matches(&record) {
            if record.xid < 3 {
                return Err(Invalid("heap change without transaction ID"));
            }
            let bytes = record.retained_bytes();
            if bytes > self.limit.saturating_sub(self.bytes) {
                return Err(Invalid("physical reorder buffer limit exceeded"));
            }
            record.detach()?;
            self.bytes += bytes;
            self.pending.entry(record.xid).or_default().push(record);
            return Ok(None);
        }
        if let Some(oldest) = oldest_running(&record)? {
            self.discard_abandoned(oldest);
            return Ok(None);
        }
        let Some(outcome) = finish(&record, schema)? else {
            return Ok(None);
        };
        let mut records = Vec::new();
        for xid in std::iter::once(outcome.xid)
            .chain(outcome.children.chunks_exact(4).map(|mut b| b.get_u32_le()))
        {
            if let Some(mut changes) = self.pending.remove(&xid) {
                for change in &changes {
                    self.bytes -= change.retained_bytes();
                }
                if outcome.commit {
                    if records.is_empty() {
                        records = changes;
                    } else {
                        records.append(&mut changes);
                    }
                }
            }
        }
        if records.is_empty() {
            return Ok(None);
        }
        if !outcome.children.is_empty() {
            records.sort_unstable_by_key(|r| r.start_lsn);
        }
        Ok(Some(CommittedTransaction {
            xid: outcome.xid,
            commit_lsn: record.start_lsn,
            end_lsn: record.end_lsn,
            records,
        }))
    }
}

// Match PostgreSQL TransactionIdPrecedes for normal transaction IDs. A
// source crash can leave heap WAL with no ABORT. XLOG_RUNNING_XACTS gives a
// safe lower bound even with prepared transactions or subxid overflow. Never
// infer an abort from absence in the snapshot's (possibly partial) XID array.
pub(super) fn precedes(xid: u32, oldest: u32) -> bool {
    (xid.wrapping_sub(oldest) as i32) < 0
}

pub(super) fn oldest_running(record: &WalRecord) -> Result<Option<u32>> {
    if record.rmid != 8 || record.info & 0xf0 != 0x10 {
        return Ok(None);
    }
    // storage/standbydefs.h: xl_running_xacts on supported server layouts.
    let mut data = &record.main_data[..];
    let mut header = take(&mut data, 24)?;
    let count = header.get_u32_le() as usize;
    let subcount = header.get_u32_le() as usize;
    let overflow = header.get_u8();
    header.advance(3);
    let next = header.get_u32_le();
    let oldest = header.get_u32_le();
    if overflow > 1
        || oldest < 3
        || next < 3
        || precedes(next, oldest)
        || count.checked_add(subcount).and_then(|n| n.checked_mul(4)) != Some(data.len())
    {
        return Err(Invalid("invalid running transaction snapshot"));
    }
    Ok(Some(oldest))
}

pub(super) fn finish<'a>(
    record: &'a WalRecord,
    schema: &HeapSchema,
) -> Result<Option<Completion<'a>>> {
    // ACCESS EXCLUSIVE locks are WAL-logged for hot standby. A heap
    // rewrite or column change invalidates this catalog snapshot. Stop
    // conservatively even if the DDL subsequently aborts.
    if record.rmid == 8 && record.info & 0xf0 == 0 {
        let mut data = &record.main_data[..];
        for mut lock in array(&mut data, 12)?.chunks_exact(12) {
            let _xid = lock.get_u32_le();
            if lock.get_u32_le() == schema.relation().database
                && lock.get_u32_le() == schema.table.src_table_id
            {
                return Err(Invalid("exclusive source lock invalidates physical schema"));
            }
        }
    }
    if record.rmid != 1 {
        return Ok(None);
    }
    completion(record, schema.relation())
}

pub(super) struct Completion<'a> {
    pub commit: bool,
    pub xid: u32,
    pub children: &'a [u8],
}

fn take<'a>(data: &mut &'a [u8], len: usize) -> Result<&'a [u8]> {
    data.split_off(..len)
        .ok_or(Invalid("truncated transaction record"))
}

fn array<'a>(data: &mut &'a [u8], width: usize) -> Result<&'a [u8]> {
    let count = take(data, 4)?.get_u32_le() as usize;
    take(
        data,
        count
            .checked_mul(width)
            .ok_or(Invalid("transaction array overflow"))?,
    )
}

fn completion(record: &WalRecord, relation: Relation) -> Result<Option<Completion<'_>>> {
    let op = record.info & 0x70;
    let commit = match op {
        0 | 0x30 => true,
        0x20 | 0x40 => false,
        // PREPARE, ASSIGNMENT and INVALIDATIONS do not determine visibility.
        0x10 | 0x50 | 0x60 => return Ok(None),
        _ => return Err(Invalid("unknown transaction opcode")),
    };
    let mut data = &record.main_data[..];
    take(&mut data, 8)?; // TimestampTz
    let info = if record.info & 0x80 != 0 {
        take(&mut data, 4)?.get_u32_le()
    } else {
        0
    };
    if info & 1 != 0 {
        take(&mut data, 8)?;
    } // database and tablespace
    let children = if info & 2 != 0 {
        array(&mut data, 4)?
    } else {
        &[]
    };
    if info & 4 != 0 {
        for mut rel in array(&mut data, 12)?.chunks_exact(12) {
            let dropped = Relation {
                tablespace: rel.get_u32_le(),
                database: rel.get_u32_le(),
                relfilenode: rel.get_u32_le(),
            };
            if commit && relation == dropped {
                return Err(Invalid("source heap was dropped, rewritten or truncated"));
            }
        }
    }
    let xid = if matches!(op, 0x30 | 0x40) {
        if info & 0x10 == 0 || info & 0x100 != 0 {
            return Err(Invalid("unsupported prepared transaction layout"));
        }
        if info & 8 != 0 {
            array(&mut data, 16)?;
        } // SharedInvalidationMessage
        take(&mut data, 4)?.get_u32_le()
    } else {
        record.xid
    };
    if xid < 3 {
        return Err(Invalid("transaction completion without XID"));
    }
    Ok(Some(Completion {
        commit,
        xid,
        children,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;

    fn transaction(info: u8, words: &[u32]) -> WalRecord {
        let mut data = vec![0; 8];
        for word in words {
            data.extend_from_slice(&word.to_le_bytes());
        }
        WalRecord {
            start_lsn: 8,
            end_lsn: 32,
            previous_lsn: 0,
            xid: 17,
            rmid: 1,
            info,
            blocks: vec![],
            main_data: data.into(),
            raw: Bytes::new(),
        }
    }

    const REL: Relation = Relation {
        tablespace: 12,
        database: 10,
        relfilenode: 21,
    };

    #[test]
    fn running_xacts_expires_abandoned_records_across_wraparound() {
        let mut snapshot = transaction(0x10, &[]);
        snapshot.rmid = 8;
        snapshot.main_data = [1u32, 0, 1, 13, 8, 12, 8]
            .into_iter()
            .flat_map(u32::to_le_bytes)
            .collect::<Vec<_>>()
            .into();
        let oldest = oldest_running(&snapshot).unwrap().unwrap();
        assert_eq!(oldest, 8);
        let mut buffer = ReorderBuffer::new(4096);
        let bytes = snapshot.retained_bytes();
        for xid in [u32::MAX, 7, 8, 10] {
            buffer.pending.insert(xid, vec![snapshot.clone()]);
            buffer.bytes += bytes;
        }
        buffer.discard_abandoned(oldest);
        assert_eq!(buffer.bytes, 2 * bytes);
        assert!(buffer.pending.contains_key(&8) && buffer.pending.contains_key(&10));
        assert!(!precedes(3, u32::MAX));
        snapshot.main_data.truncate(24);
        assert!(oldest_running(&snapshot).is_err());
        snapshot.main_data = Bytes::from_static(&[0; 24]);
        assert!(oldest_running(&snapshot).is_err());
    }

    #[test]
    fn commit_and_abort_decode_nested_xids() {
        for (op, commit) in [(0x80, true), (0xa0, false)] {
            let record = transaction(op, &[3, 10, 12, 2, 19, 23]);
            let outcome = completion(&record, REL).unwrap().unwrap();
            assert_eq!(outcome.commit, commit);
            assert_eq!(outcome.xid, 17);
            assert_eq!(outcome.children, [19, 0, 0, 0, 23, 0, 0, 0]);
        }
    }

    #[test]
    fn malformed_and_rewritten_transactions_fail_closed() {
        assert!(completion(&transaction(0x80, &[2, u32::MAX]), REL).is_err());
        assert!(completion(&transaction(0x80, &[4, 1, 12, 10, 21]), REL).is_err());
        assert!(completion(&transaction(0x80, &[4, 1, 12, 11, 21]), REL).is_ok());
        assert!(completion(&transaction(0xb0, &[0]), REL).is_err());
        assert!(completion(&transaction(0x10, &[]), REL).unwrap().is_none());
    }
}
