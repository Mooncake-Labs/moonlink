use super::{PhysicalError, Result};
use bytes::{Buf, Bytes};

/// Physical file identity. A relfilenode can change on a table rewrite.
#[derive(Debug, Clone, Copy, PartialEq, Eq, bincode::Encode, bincode::Decode)]
pub struct Relation {
    pub tablespace: u32,
    pub database: u32,
    pub relfilenode: u32,
}

/// One referenced buffer. Images are left in their original on-wire encoding.
#[derive(Debug, Clone)]
pub struct Block {
    pub id: u8,
    pub relation: Relation,
    pub fork: u8,
    pub number: u32,
    pub image: Bytes,
    /// Offset of the omitted zero-filled hole in an uncompressed image.
    /// None for compressed images and blocks without an image.
    pub image_hole: Option<usize>,
    // Compression flag, offset and length of the omitted hole.
    pub(super) compressed: Option<(u8, usize, usize)>,
    pub data: Bytes,
}

/// A validated XLogRecord. Block and main payloads are slices of the raw bytes.
#[derive(Debug, Clone)]
pub struct WalRecord {
    pub start_lsn: u64,
    pub end_lsn: u64,
    pub previous_lsn: u64,
    pub xid: u32,
    pub rmid: u8,
    pub info: u8,
    pub blocks: Vec<Block>,
    pub main_data: Bytes,
    /// Includes the fixed header and CRC, excludes page headers and alignment.
    pub raw: Bytes,
}

impl WalRecord {
    /// A long-running XID holding a small change must not pin a whole
    /// XLogData frame full of unrelated WAL. Detach only queued changes.
    pub(super) fn detach(&mut self) -> Result<()> {
        let raw = Bytes::copy_from_slice(&self.raw);
        let rebase = |part: &mut Bytes| -> Result<()> {
            if !part.is_empty() {
                let start = (part.as_ptr() as usize).wrapping_sub(self.raw.as_ptr() as usize);
                let end = start.saturating_add(part.len());
                if end > raw.len() {
                    return Err(PhysicalError::Invalid("invalid WAL slice"));
                }
                *part = raw.slice(start..end);
            }
            Ok(())
        };
        for block in &mut self.blocks {
            rebase(&mut block.data)?;
            rebase(&mut block.image)?;
        }
        rebase(&mut self.main_data)?;
        self.raw = raw;
        Ok(())
    }

    pub(super) fn retained_bytes(&self) -> usize {
        self.raw.len()
            + std::mem::size_of::<Self>()
            + self.blocks.capacity() * std::mem::size_of::<Block>()
    }

    pub(super) fn parse(start: u64, end: u64, raw: Bytes, major: u32) -> Result<Self> {
        let invalid = |reason| PhysicalError::Wal {
            lsn: start.into(),
            reason,
        };
        let mut header = &raw[..];
        if raw.len() < 24 || header.get_u32_le() as usize != raw.len() {
            return Err(invalid("inconsistent WAL length"));
        }
        let xid = header.get_u32_le();
        let previous_lsn = header.get_u64_le();
        let info = header.get_u8();
        let rmid = header.get_u8();
        header.advance(2);
        let expected = header.get_u32_le();
        // PostgreSQL appends the first 20 header bytes to the CRC of the payload.
        if crc32c::crc32c_append(crc32c::crc32c(header), &raw[..20]) != expected {
            return Err(invalid("WAL checksum mismatch"));
        }

        // Fragment headers precede all the payloads, in the same order.
        let mut blocks = Vec::new();
        let mut relation = None;
        let mut last_id = None;
        let mut payload = 0;
        let mut main_len = 0;
        let truncated = |_| invalid("truncated WAL fragment header");
        while header.len() > payload {
            let id = header.get_u8();
            match id {
                255 => {
                    main_len = header.try_get_u8().map_err(truncated)? as usize;
                    break;
                }
                254 => {
                    main_len = header.try_get_u32_le().map_err(truncated)? as usize;
                    break;
                }
                253 => {
                    header.try_get_u16_le().map_err(truncated)?;
                } // replication origin
                252 => {
                    header.try_get_u32_le().map_err(truncated)?;
                } // top-level xid
                0..=32 => {
                    if last_id.is_some_and(|last| id <= last) {
                        return Err(invalid("out-of-order WAL block ID"));
                    }
                    last_id = Some(id);
                    let flags = header.try_get_u8().map_err(truncated)?;
                    let data_len = header.try_get_u16_le().map_err(truncated)? as usize;
                    if (flags & 0x20 != 0) != (data_len != 0) {
                        return Err(invalid("inconsistent block data flag"));
                    }
                    let mut image_len = 0;
                    let mut image_hole = None;
                    let mut compressed = None;
                    if flags & 0x10 != 0 {
                        image_len = header.try_get_u16_le().map_err(truncated)? as usize;
                        let offset = header.try_get_u16_le().map_err(truncated)? as usize;
                        let image_flags = header.try_get_u8().map_err(truncated)?;
                        let compression = if major == 14 { 0x02 } else { 0x1c };
                        let method = image_flags & compression;
                        if method == 0 {
                            image_hole = Some(offset);
                        } else {
                            let hole = if image_flags & 1 != 0 {
                                header.try_get_u16_le().map_err(truncated)? as usize
                            } else {
                                0
                            };
                            if !method.is_power_of_two()
                                || offset + hole > 8192
                                || image_len == 0
                                || image_len >= 8192 - hole
                            {
                                return Err(invalid("invalid compressed block image"));
                            }
                            compressed = Some((method, offset, hole));
                        }
                    }
                    if flags & 0x80 == 0 {
                        relation = Some(Relation {
                            tablespace: header.try_get_u32_le().map_err(truncated)?,
                            database: header.try_get_u32_le().map_err(truncated)?,
                            relfilenode: header.try_get_u32_le().map_err(truncated)?,
                        });
                    }
                    let block = Block {
                        id,
                        fork: flags & 0x0f,
                        relation: relation.ok_or_else(|| invalid("missing relation locator"))?,
                        number: header.try_get_u32_le().map_err(truncated)?,
                        image: Bytes::new(),
                        image_hole,
                        compressed,
                        data: Bytes::new(),
                    };
                    payload += image_len + data_len;
                    blocks.push((block, image_len, data_len));
                }
                _ => return Err(invalid("unknown WAL fragment ID")),
            }
        }
        if header.len().checked_sub(payload) != Some(main_len) {
            return Err(invalid("invalid WAL fragment lengths"));
        }
        let mut data = raw.slice(raw.len() - header.len()..);
        let blocks = blocks
            .into_iter()
            .map(|(mut block, image_len, data_len)| {
                block.image = data.split_to(image_len);
                block.data = data.split_to(data_len);
                block
            })
            .collect();
        Ok(Self {
            start_lsn: start,
            end_lsn: end,
            previous_lsn,
            xid,
            rmid,
            info,
            blocks,
            main_data: data,
            raw,
        })
    }
}
