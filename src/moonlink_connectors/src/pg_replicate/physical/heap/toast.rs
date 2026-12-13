//! PostgreSQL varatt_external, varattrib_4b and pg_toast heap storage.
//! Collect chunks by value ID, retaining their TIDs for physical deletes.
use super::{
    datum::{int, split_tuple},
    Invalid, RawChange, Result, Tid,
};
use std::collections::HashMap;

const SIZE_MASK: u32 = (1 << 30) - 1;
const MAX_DATUM: usize = 64 << 20;

#[derive(Default, bincode::Encode, bincode::Decode)]
pub(in crate::pg_replicate::physical) struct Toast {
    tids: HashMap<Tid, u32>,
    values: HashMap<u32, (u32, Vec<u8>)>,
}

impl Toast {
    pub(in crate::pg_replicate::physical) fn append(
        &mut self,
        tid: Tid,
        id: u32,
        seq: u32,
        data: &[u8],
    ) -> Result<()> {
        let (next, bytes) = self.values.entry(id).or_default();
        if seq != *next
            || data.is_empty()
            || bytes.len() + data.len() > MAX_DATUM
            || self.tids.insert(tid, id).is_some()
        {
            return Err(Invalid("invalid, missing or oversized TOAST chunk"));
        }
        bytes.extend_from_slice(data);
        *next += 1;
        Ok(())
    }

    fn insert(&mut self, tid: Tid, tuple: &[u8]) -> Result<()> {
        let (nulls, data) = split_tuple(tuple, 3)?;
        if !nulls.is_empty() {
            return Err(Invalid("null TOAST attribute"));
        }
        let id = int(data, 0)?;
        let seq = int(data, 4)?;
        let field = data.get(8..).ok_or(Invalid("short TOAST chunk"))?;
        let header = match field.first() {
            Some(n) if n & 1 == 1 && (n >> 1) as usize == field.len() => 1,
            _ if int(field, 0)? as usize == field.len() << 2 => 4,
            _ => return Err(Invalid("invalid TOAST chunk length")),
        };
        self.append(tid, id, seq, &field[header..])
    }

    /// Collect before decoding the main heap and purge afterwards: WAL can
    /// delete toast chunks before logging the row that still needs them.
    pub(in crate::pg_replicate::physical) fn collect(
        &mut self,
        change: RawChange<'_>,
        retired: &mut Vec<u32>,
    ) -> Result<()> {
        match change {
            RawChange::Insert(tid, bytes, _) => self.insert(tid, bytes)?,
            RawChange::MultiInsert(tuples) => {
                for (tid, bytes) in tuples {
                    self.insert(tid, bytes)?;
                }
            }
            RawChange::Delete(tid, _) | RawChange::Cancel(tid) => {
                let id = self
                    .tids
                    .remove(&tid)
                    .ok_or(Invalid("missing deleted TOAST chunk"))?;
                retired.push(id);
            }
            _ => return Err(Invalid("unsupported TOAST operation")),
        }
        Ok(())
    }

    pub(in crate::pg_replicate::physical) fn purge(&mut self, retired: Vec<u32>) {
        for id in retired {
            self.values.remove(&id);
        }
    }

    pub(super) fn resolve(&self, pointer: &[u8], oid: u32) -> Result<std::borrow::Cow<'_, [u8]>> {
        let raw = int(pointer, 2)?
            .checked_sub(4)
            .ok_or(Invalid("bad TOAST size"))? as usize;
        let info = int(pointer, 6)?;
        let stored = (info & SIZE_MASK) as usize;
        let (_, bytes) = self
            .values
            .get(&int(pointer, 10)?)
            .ok_or(Invalid("missing TOAST value"))?;
        if pointer.get(..2) != Some(&[1, 18])
            || int(pointer, 14)? != oid
            || bytes.len() != stored
            || stored > raw
        {
            return Err(Invalid("invalid external TOAST pointer"));
        }
        if stored == raw {
            return Ok(bytes.as_slice().into());
        }
        let header = int(bytes, 0)?;
        if (header & SIZE_MASK) as usize != raw || header >> 30 != info >> 30 {
            return Err(Invalid("inconsistent TOAST compression header"));
        }
        Ok(decompress(bytes)?.into())
    }
}

pub(super) fn decompress(data: &[u8]) -> Result<Vec<u8>> {
    let header = int(data, 0)?;
    let size = (header & SIZE_MASK) as usize;
    if size > MAX_DATUM {
        return Err(Invalid("TOAST value exceeds 64 MiB"));
    }
    let data = &data[4..];
    let output = match header >> 30 {
        0 => pglz(data, size)?,
        1 => lz4_flex::block::decompress(data, size).map_err(|_| Invalid("invalid LZ4 data"))?,
        _ => return Err(Invalid("unknown TOAST compression")),
    };
    if output.len() != size {
        return Err(Invalid("unexpected decompressed length"));
    }
    Ok(output)
}

fn pglz(data: &[u8], size: usize) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(size);
    let mut input = data.iter().copied().peekable();
    while let Some(flags) = input.next() {
        for bit in 0..8 {
            if input.peek().is_none() {
                break;
            }
            let first = input.next().unwrap() as usize;
            if flags & (1 << bit) == 0 {
                if out.len() >= size {
                    return Err(Invalid("excess PGLZ literal"));
                }
                out.push(first as u8);
            } else {
                let mut len = (first & 15) + 3;
                let off = ((first & 240) << 4)
                    | input.next().ok_or(Invalid("short PGLZ offset"))? as usize;
                if len == 18 {
                    len += input.next().ok_or(Invalid("short PGLZ length"))? as usize;
                }
                if off == 0 || off > out.len() || out.len() + len > size {
                    return Err(Invalid("invalid PGLZ reference"));
                }
                for _ in 0..len {
                    out.push(out[out.len() - off]);
                }
            }
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn overlapping_and_invalid_backreferences() {
        assert_eq!(pglz(&[2, b'x', 0, 1], 4).unwrap(), b"xxxx");
        for data in [&[1, 0, 0][..], &[1, 0], &[2, 0, 15, 1], &[2, b'x', 0, 1]] {
            assert!(pglz(data, 3).is_err());
        }
    }
}
