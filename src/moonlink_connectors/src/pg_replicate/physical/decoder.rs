//! PostgreSQL access/xlog_internal.h and access/xlogrecord.h. WAL pages,
//! XLogData messages, and record boundaries are independent of one another.
use super::{PhysicalError, Result, WalPosition, WalRecord};
use bytes::{Buf, Bytes, BytesMut};

pub(super) const PAGE: u64 = 8192;
const MAX_RECORD: usize = (1 << 30) - 1;

pub(super) struct Decoder {
    major: u32,
    magic: u16,
    segment: u64,
    start: WalPosition,
    tail: bool,
    cursor: u64,
    input: Bytes,
    record_start: u64,
    previous: Option<u64>,
    record: BytesMut,
    remaining: usize,
    // A fresh tail can begin with the continuation of a pre-existing record.
    discard: bool,
    // XLOG_SWITCH consumes the remainder of the segment, without page headers.
    switch: Option<WalRecord>,
}

impl Decoder {
    pub(super) fn new(major: u32, segment: u64, start: WalPosition, tail: bool) -> Result<Self> {
        let magic = match major {
            14 => 0xD10D,
            15 => 0xD110,
            16 => 0xD113,
            17 => 0xD116,
            18 => 0xD118,
            19 => 0xD122,
            _ => return Err(PhysicalError::Invalid("unsupported PostgreSQL WAL version")),
        };
        Ok(Self {
            major,
            magic,
            segment,
            start,
            tail,
            cursor: start.lsn / PAGE * PAGE,
            input: Bytes::new(),
            record_start: 0,
            previous: None,
            record: BytesMut::new(),
            remaining: 0,
            discard: false,
            switch: None,
        })
    }

    pub(super) fn received(&self) -> u64 {
        self.cursor + self.input.len() as u64
    }

    fn error(&self, reason: &'static str) -> PhysicalError {
        PhysicalError::Wal {
            lsn: self.cursor.into(),
            reason,
        }
    }

    pub(super) fn push(&mut self, lsn: u64, bytes: Bytes) -> Result<()> {
        if lsn != self.received() || lsn.checked_add(bytes.len() as u64).is_none() {
            return Err(self.error("non-contiguous XLogData"));
        }
        // XLogData usually ends on a page boundary. Keep its backing buffer
        // and only coalesce if a header or record fragment was split.
        self.input = if self.input.is_empty() {
            bytes
        } else {
            let mut joined = BytesMut::from(std::mem::take(&mut self.input));
            joined.extend_from_slice(&bytes);
            joined.freeze()
        };
        Ok(())
    }

    fn advance(&mut self, n: usize) {
        self.input.advance(n);
        self.cursor += n as u64;
    }

    fn page_header(&mut self) -> Result<bool> {
        let long = self.cursor.is_multiple_of(self.segment);
        let size = if long { 40 } else { 24 };
        // On resume we re-read the page header but skip its already-consumed prefix.
        let prefix = self.start.lsn.saturating_sub(self.cursor) as usize;
        if self.input.len() < size.max(prefix) {
            return Ok(false);
        }
        let mut header = &self.input[..size];
        let magic = header.get_u16_le();
        let flags = header.get_u16_le();
        let timeline = header.get_u32_le();
        let address = header.get_u64_le();
        let remaining = header.get_u32_le() as usize;
        let allowed_flags = if self.major == 19 { 0x03 } else { 0x07 };
        if magic != self.magic
            || address != self.cursor
            || timeline != self.start.timeline
            || flags & !allowed_flags != 0
            || (flags & 2 != 0) != long
            || (flags & 1 != 0) != (remaining != 0)
            || remaining > MAX_RECORD
        {
            return Err(self.error("invalid or unsupported WAL page header"));
        }
        if long {
            header.advance(4);
            if header.get_u64_le() != self.start.system_id
                || header.get_u32_le() as u64 != self.segment
                || header.get_u32_le() as u64 != PAGE
            {
                return Err(self.error("WAL segment belongs to a different cluster or layout"));
            }
        }
        if prefix != 0 {
            if prefix < size + remaining.next_multiple_of(8) {
                return Err(self.error("checkpoint inside a page header or continuation"));
            }
        } else if self.tail && self.cursor == self.start.lsn && remaining != 0 {
            self.remaining = remaining;
            self.discard = true;
        } else if remaining != self.remaining {
            return Err(self.error("wrong WAL continuation length"));
        }
        self.advance(size.max(prefix));
        Ok(true)
    }

    pub(super) fn next(&mut self) -> Result<Option<WalRecord>> {
        loop {
            if let Some(record) = &self.switch {
                let left = (record.end_lsn - self.cursor) as usize;
                let count = left.min(self.input.len());
                self.advance(count);
                return Ok(if count == left {
                    self.switch.take()
                } else {
                    None
                });
            }
            if self.cursor.is_multiple_of(PAGE) && !self.page_header()? {
                return Ok(None);
            }
            if self.remaining == 0 {
                if self.input.len() < 4 {
                    return Ok(None);
                }
                let length = (&self.input[..]).get_u32_le() as usize;
                if !(24..=MAX_RECORD).contains(&length) {
                    return Err(self.error("invalid WAL record length"));
                }
                self.record_start = self.cursor;
                self.remaining = length;
            }
            let page_left = (PAGE - self.cursor % PAGE) as usize;
            let count = self.remaining.min(page_left);
            let aligned = count.next_multiple_of(8);
            if self.input.len() < aligned {
                return Ok(None);
            }
            self.remaining -= count;
            if self.discard {
                self.advance(aligned);
                self.discard = self.remaining != 0;
                continue;
            }
            let raw = if self.remaining == 0 && self.record.is_empty() {
                // Most records fit on one page and can borrow the frame.
                self.cursor += aligned as u64;
                let mut raw = self.input.split_to(aligned);
                raw.truncate(count);
                raw
            } else {
                // A continuation has a WAL page header between its pieces.
                self.record.extend_from_slice(&self.input[..count]);
                self.advance(aligned);
                if self.remaining != 0 {
                    continue;
                }
                self.record.split().freeze()
            };
            let mut record = WalRecord::parse(self.record_start, self.cursor, raw, self.major)?;
            if self.previous.is_some_and(|lsn| lsn != record.previous_lsn) {
                return Err(self.error("broken WAL record chain"));
            }
            self.previous = Some(record.start_lsn);
            if record.rmid == 0 && record.info & 0xf0 == 0x40 {
                record.end_lsn = self
                    .cursor
                    .checked_next_multiple_of(self.segment)
                    .ok_or_else(|| self.error("segment position overflow"))?;
                self.switch = Some(record);
                continue;
            }
            return Ok(Some(record));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::BufMut;

    const SEGMENT: u64 = 1 << 20;

    fn decoder(lsn: u64, tail: bool) -> Decoder {
        Decoder::new(
            14,
            SEGMENT,
            WalPosition {
                system_id: 42,
                timeline: 1,
                lsn,
            },
            tail,
        )
        .unwrap()
    }

    fn page(lsn: u64, remaining: u32) -> Vec<u8> {
        let mut bytes = vec![];
        bytes.put_u16_le(0xd10d);
        bytes.put_u16_le(
            u16::from(remaining != 0) | if lsn.is_multiple_of(SEGMENT) { 2 } else { 0 },
        );
        bytes.put_u32_le(1);
        bytes.put_u64_le(lsn);
        bytes.put_u32_le(remaining);
        bytes.put_u32_le(0);
        if lsn.is_multiple_of(SEGMENT) {
            bytes.put_u64_le(42);
            bytes.put_u32_le(SEGMENT as u32);
            bytes.put_u32_le(PAGE as u32);
        }
        bytes
    }

    fn record(payload: &[u8]) -> Vec<u8> {
        let mut row = Vec::new();
        row.put_u32_le(24 + payload.len() as u32);
        row.put_u32_le(55);
        row.put_u64_le(8);
        row.put_u32_le(0);
        row.put_u32_le(crc32c::crc32c_append(crc32c::crc32c(payload), &row));
        row.extend_from_slice(payload);
        row
    }

    #[test]
    fn contiguous_record_shares_the_received_frame() {
        let mut bytes = page(PAGE, 0);
        bytes.extend(record(&[255, 1, 42]));
        bytes.extend([0; 5]);
        let frame = Bytes::from(bytes);
        let mut reader = decoder(PAGE, false);
        reader.push(PAGE, frame.clone()).unwrap();
        let decoded = reader.next().unwrap().unwrap();
        assert_eq!(decoded.raw.as_ptr(), frame[24..].as_ptr());
        assert_eq!(decoded.main_data[..], [42]);
    }

    #[test]
    fn one_byte_frames_split_header_across_segments() {
        let mut bytes = page(SEGMENT - PAGE, 0);
        bytes.resize(PAGE as usize - 8, 0);
        let row = record(&[255, 1, 7]);
        bytes.extend_from_slice(&row[..8]);
        bytes.extend(page(SEGMENT, 19));
        bytes.extend_from_slice(&row[8..]);
        bytes.extend([0; 5]);
        let mut reader = decoder(SEGMENT - 8, false);
        for byte in &bytes[..bytes.len() - 1] {
            reader
                .push(reader.received(), Bytes::copy_from_slice(&[*byte]))
                .unwrap();
            assert!(reader.next().unwrap().is_none());
        }
        reader
            .push(reader.received(), Bytes::from_static(&[0]))
            .unwrap();
        let result = reader.next().unwrap().unwrap();
        assert_eq!(result.raw, row);
        assert_eq!(result.main_data[..], [7]);
        assert_eq!(result.start_lsn, SEGMENT - 8);
        assert_eq!(result.end_lsn, SEGMENT + 64);
    }

    #[test]
    fn only_fresh_tail_may_discard_an_initial_continuation() {
        let mut data = page(PAGE, 3);
        data.extend([0; 8]);
        data.extend(record(&[]));
        let mut reader = decoder(PAGE, true);
        reader.push(PAGE, Bytes::copy_from_slice(&data)).unwrap();
        assert_eq!(reader.next().unwrap().unwrap().start_lsn, PAGE + 32);
        let mut reader = decoder(PAGE, false);
        reader.push(PAGE, Bytes::copy_from_slice(&data)).unwrap();
        assert!(reader.next().is_err());
    }

    #[test]
    fn rejects_corruption_before_returning_a_record() {
        let mut bytes = page(SEGMENT, 0);
        bytes.extend(record(&[]));
        for offset in [0, 4, 8, 16, 24, 32, 36, 43, 44, 60] {
            let mut reader = decoder(SEGMENT, false);
            let mut bad = bytes.clone();
            bad[offset] ^= 0x80;
            reader.push(SEGMENT, bad.into()).unwrap();
            assert!(reader.next().is_err(), "offset {offset}");
        }
    }

    #[test]
    fn rejects_gaps_overlap_and_broken_chains() {
        let mut reader = decoder(PAGE, false);
        assert!(reader.push(PAGE + 1, Bytes::from_static(&[1])).is_err());
        reader.push(PAGE, page(PAGE, 0).into()).unwrap();
        assert!(reader.push(PAGE, Bytes::from_static(&[1])).is_err());
        reader
            .push(reader.received(), record(&[]).repeat(2).into())
            .unwrap();
        assert!(reader.next().unwrap().is_some());
        assert!(reader.next().is_err());
    }

    #[test]
    fn validates_fragment_lengths_even_with_a_valid_checksum() {
        for fragment in [
            &[0xff, 2, 1][..],
            &[0xfe],
            &[0, 0x80, 0, 0],
            &[0, 0x10, 0, 0, 1],
            &[42],
        ] {
            let row = record(fragment);
            assert!(WalRecord::parse(0, 32, row.into(), 14).is_err());
        }
    }
}
