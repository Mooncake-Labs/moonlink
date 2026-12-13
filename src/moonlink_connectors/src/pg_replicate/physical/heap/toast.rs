//! PostgreSQL varatt_external, varattrib_4b and pg_toast heap storage.
//! Collect chunks by value ID, retaining their TIDs for physical deletes.
use super::{
    datum::{int, split_tuple},
    Invalid, RawChange, Result, Tid,
};
use rusqlite::{params, Connection};

const SIZE_MASK: u32 = (1 << 30) - 1;
const MAX_DATUM: usize = 64 << 20;

pub(in crate::pg_replicate::physical) struct Toast<'a>(
    pub(in crate::pg_replicate::physical) &'a Connection,
);

impl Toast<'_> {
    pub(in crate::pg_replicate::physical) fn append(
        &self,
        tid: Tid,
        id: u32,
        seq: u32,
        data: &[u8],
    ) -> Result<()> {
        if data.is_empty() || data.len() > MAX_DATUM || tid.1 == 0 {
            return Err(Invalid("invalid TOAST chunk"));
        }
        self.0
            .prepare_cached("INSERT INTO chunks(id,seq,tid,bytes,crc) VALUES(?1,?2,?3,?4,?5)")?
            .execute(params![
                id,
                seq,
                super::tid_key(tid),
                data,
                crc32c::crc32c(data)
            ])?;
        Ok(())
    }

    fn insert(&self, tid: Tid, tuple: &[u8]) -> Result<()> {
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
    pub(in crate::pg_replicate::physical) fn collect(&self, change: RawChange<'_>) -> Result<()> {
        match change {
            RawChange::Insert(tid, bytes, _) => self.insert(tid, bytes)?,
            RawChange::MultiInsert(tuples) => {
                for (tid, bytes) in tuples {
                    self.insert(tid, bytes)?;
                }
            }
            RawChange::Delete(tid, _) | RawChange::Cancel(tid) => {
                if self
                    .0
                    .prepare_cached("INSERT INTO retired(tid) SELECT tid FROM chunks WHERE tid=?1")?
                    .execute([super::tid_key(tid)])?
                    != 1
                {
                    return Err(Invalid("missing deleted TOAST chunk"));
                }
            }
            _ => return Err(Invalid("unsupported TOAST operation")),
        }
        Ok(())
    }

    pub(in crate::pg_replicate::physical) fn purge(&self) -> Result<()> {
        self.0.execute_batch(
            "DELETE FROM chunks WHERE tid IN (SELECT tid FROM retired); DELETE FROM retired;",
        )?;
        Ok(())
    }

    pub(super) fn resolve(&self, pointer: &[u8], oid: u32) -> Result<Vec<u8>> {
        let raw = int(pointer, 2)?
            .checked_sub(4)
            .ok_or(Invalid("bad TOAST size"))? as usize;
        let info = int(pointer, 6)?;
        let stored = (info & SIZE_MASK) as usize;
        if pointer.get(..2) != Some(&[1, 18])
            || int(pointer, 14)? != oid
            || stored > raw
            || raw > MAX_DATUM
        {
            return Err(Invalid("invalid or oversized external TOAST pointer"));
        }
        let mut query = self
            .0
            .prepare_cached("SELECT seq, bytes, crc FROM chunks WHERE id=?1 ORDER BY seq")?;
        let mut chunks = query.query([int(pointer, 10)?])?;
        let mut bytes = Vec::with_capacity(stored);
        let mut next = 0u32;
        while let Some(row) = chunks.next()? {
            let chunk = row
                .get_ref(1)?
                .as_blob()
                .map_err(|_| Invalid("invalid TOAST chunk type"))?;
            if row.get::<_, u32>(0)? != next
                || bytes.len() + chunk.len() > stored
                || row.get::<_, u32>(2)? != crc32c::crc32c(chunk)
            {
                return Err(Invalid("missing or corrupt TOAST chunk"));
            }
            bytes.extend_from_slice(chunk);
            next += 1;
        }
        if bytes.len() != stored {
            return Err(Invalid("incomplete external TOAST value"));
        }
        if stored == raw {
            return Ok(bytes);
        }
        let header = int(&bytes, 0)?;
        if (header & SIZE_MASK) as usize != raw || header >> 30 != info >> 30 {
            return Err(Invalid("inconsistent TOAST compression header"));
        }
        decompress(&bytes)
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

pub(super) fn pglz(data: &[u8], size: usize) -> Result<Vec<u8>> {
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
