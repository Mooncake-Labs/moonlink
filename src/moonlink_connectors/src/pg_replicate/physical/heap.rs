//! Decode individual heap changes, before transaction visibility is known.
//! PostgreSQL access/heapam_xlog.h defines the per-operation headers.
mod datum;
mod jsonb;
mod toast;
use super::{PhysicalError, PhysicalStream, Relation, Result, WalRecord};
use crate::pg_replicate::{
    clients::postgres::ReplicationClient,
    conversions::table_row::TableRow,
    table::{ColumnSchema, LookupKey, TableName, TableSchema},
    util::postgres_schema_to_moonlink_schema,
};
use std::collections::{HashMap, HashSet};
pub(super) use toast::Toast;
use tokio_postgres::types::{Kind, Type};

use PhysicalError::Invalid;

/// Changes are provisional. The caller must handle transaction commit/abort,
/// subtransactions and speculative inserts before making them visible.
#[derive(Debug)]
pub enum HeapChange {
    Insert(TableRow),
    MultiInsert(Vec<TableRow>),
    /// Only complete old tuples are returned. A replica key alone is insufficient.
    Update {
        old: Option<TableRow>,
        new: TableRow,
    },
    Delete {
        old: Option<TableRow>,
    },
}

/// One catalog snapshot. Use only for WAL produced with this table layout.
pub struct HeapSchema {
    relation: Relation,
    pub(super) toast: Option<(u32, Relation)>,
    pub(super) table: TableSchema,
    pub(super) arrow: arrow_schema::Schema,
    temporal_text: bool,
    layouts: HashMap<u32, (i16, usize)>,
    labels: HashMap<u32, (u32, String)>,
}

fn collect_types(typ: &Type, oids: &mut HashSet<u32>) {
    if !oids.insert(typ.oid()) {
        return;
    }
    match typ.kind() {
        Kind::Domain(t) | Kind::Array(t) => collect_types(t, oids),
        Kind::Composite(fields) => {
            for f in fields {
                collect_types(f.type_(), oids);
            }
        }
        _ => {}
    }
}

impl PhysicalStream {
    /// Read the current layout once over a separate SQL connection to the same database.
    /// The caller must exclude concurrent DDL and use the matching schema for replay.
    pub async fn heap_schema(&self, table: &TableName) -> Result<HeapSchema> {
        HeapSchema::load(&self.uri, self.position.system_id, table).await
    }
}

impl HeapSchema {
    pub(super) async fn load(uri: &str, system_id: u64, table: &TableName) -> Result<Self> {
        let (mut catalog, connection) = ReplicationClient::connect(uri, false).await?;
        tokio::spawn(async move {
            let _ = connection.await;
        });
        catalog.begin_readonly_transaction().await?;
        let client = &catalog.postgres_client;
        let row = client
            .query_opt(
                "SELECT c.oid, pg_relation_filenode(c.oid), d.oid,
                    COALESCE(NULLIF(c.reltablespace, 0), d.dattablespace),
                    c.relnatts, (pg_control_system()).system_identifier::text,
                    current_setting('block_size'), current_setting('server_encoding'),
                    t.oid, pg_relation_filenode(t.oid), COALESCE(NULLIF(t.reltablespace,0), d.dattablespace)
             FROM pg_catalog.pg_class c
             LEFT JOIN pg_catalog.pg_class t ON t.oid=c.reltoastrelid
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
             JOIN pg_catalog.pg_am am ON am.oid = c.relam
             JOIN pg_catalog.pg_database d ON d.datname = current_database()
             WHERE n.nspname = $1 AND c.relname = $2 AND c.relkind = 'r'
               AND c.relpersistence = 'p' AND am.amname = 'heap'",
                &[&table.schema, &table.name],
            )
            .await?
            .ok_or(Invalid("expected a permanent heap table"))?;
        if row.get::<_, &str>(5) != system_id.to_string()
            || row.get::<_, &str>(6) != "8192"
            || row.get::<_, &str>(7) != "UTF8"
        {
            return Err(Invalid(
                "expected the same cluster, 8 KiB heap pages and UTF8",
            ));
        }
        let relation = Relation {
            relfilenode: row.get(1),
            database: row.get(2),
            tablespace: row.get(3),
        };
        let columns = catalog.get_column_schemas(row.get(0), table, None).await?;
        if columns.len() != row.get::<_, i16>(4) as usize {
            return Err(Invalid("dropped or generated heap columns are unsupported"));
        }

        // Fetch physical sizes and enum labels once, never per tuple.
        let mut oids = HashSet::new();
        for col in &columns {
            collect_types(&col.typ, &mut oids);
        }
        let oids: Vec<u32> = oids.into_iter().collect();
        let mut layouts = HashMap::new();
        let mut labels = HashMap::new();
        for row in client
            .query(
                "SELECT t.oid, t.typlen, t.typalign, e.oid, e.enumlabel
             FROM pg_catalog.pg_type t LEFT JOIN pg_catalog.pg_enum e ON e.enumtypid = t.oid
             WHERE t.oid = ANY($1)",
                &[&oids],
            )
            .await?
        {
            let oid = row.get(0);
            let align = match row.get::<_, i8>(2) as u8 {
                b'c' => 1,
                b's' => 2,
                b'i' => 4,
                b'd' => 8,
                _ => return Err(Invalid("invalid type alignment")),
            };
            layouts.insert(oid, (row.get(1), align));
            if let Some(id) = row.get::<_, Option<u32>>(3) {
                labels.insert(id, (oid, row.get(4)));
            }
        }
        let table = TableSchema {
            table_name: table.clone(),
            src_table_id: row.get(0),
            column_schemas: columns,
            lookup_key: LookupKey::FullRow,
        };
        let (arrow, _) = postgres_schema_to_moonlink_schema(&table)?;
        catalog.commit_txn().await?;
        Ok(HeapSchema {
            relation,
            toast: row.get::<_, Option<u32>>(8).map(|oid| {
                (
                    oid,
                    Relation {
                        database: relation.database,
                        tablespace: row.get(10),
                        relfilenode: row.get(9),
                    },
                )
            }),
            table,
            arrow,
            temporal_text: false,
            layouts,
            labels,
        })
    }
}

impl HeapSchema {
    /// Map date, time and timestamp values, including nested ones, to
    /// strings. This preserves values outside the native Iceberg types.
    pub fn with_temporal_text(mut self) -> Self {
        use arrow_schema::{DataType, FieldRef};
        fn mapped(field: &FieldRef) -> FieldRef {
            let ty = match field.data_type() {
                DataType::Date32 | DataType::Time64(_) | DataType::Timestamp(_, _) => {
                    DataType::Utf8
                }
                DataType::List(item) => DataType::List(mapped(item)),
                DataType::Struct(fields) => DataType::Struct(fields.iter().map(mapped).collect()),
                _ => return field.clone(),
            };
            field.as_ref().clone().with_data_type(ty).into()
        }
        self.arrow.fields = self.arrow.fields.iter().map(mapped).collect();
        self.temporal_text = true;
        self
    }

    pub fn relation(&self) -> Relation {
        self.relation
    }
    pub fn columns(&self) -> &[ColumnSchema] {
        &self.table.column_schemas
    }

    /// Decode a single record, without access to earlier row versions.
    pub fn decode(&self, record: &WalRecord) -> Result<Option<HeapChange>> {
        if !self.matches(record) || self.is_toast(record) {
            return Ok(None);
        }
        let mut record = std::borrow::Cow::Borrowed(record);
        if record.blocks[0].compressed.is_some() {
            inflate_image(record.to_mut())?;
        }
        let Some(change) = self.raw_change(&record)? else {
            return Ok(None);
        };
        Ok(Some(match change {
            RawChange::Insert(_, bytes, _) => HeapChange::Insert(self.tuple(bytes)?),
            RawChange::MultiInsert(rows) => HeapChange::MultiInsert(
                rows.into_iter()
                    .map(|(_, b)| self.tuple(b))
                    .collect::<Result<_>>()?,
            ),
            RawChange::Update { old, new, .. } => HeapChange::Update {
                old: old.map(|b| self.tuple(b)).transpose()?,
                new: self.tuple(new.full()?)?,
            },
            RawChange::Delete(_, old) => HeapChange::Delete {
                old: old.map(|b| self.tuple(b)).transpose()?,
            },
            RawChange::Confirm(_) | RawChange::Cancel(_) => return Ok(None),
        }))
    }

    pub(super) fn is_toast(&self, record: &WalRecord) -> bool {
        self.toast.is_some_and(|(_, relation)| {
            record
                .blocks
                .first()
                .is_some_and(|b| b.relation == relation)
        })
    }

    pub(super) fn matches(&self, record: &WalRecord) -> bool {
        matches!(
            (record.rmid, record.info & 0x70),
            (10, 0 | 0x10 | 0x20 | 0x40 | 0x50 | 0x70) | (9, 0x50)
        ) && record.blocks.first().is_some_and(|b| {
            b.id == 0 && b.fork == 0 && (b.relation == self.relation || self.is_toast(record))
        })
    }

    pub(super) fn raw_change<'a>(&self, record: &'a WalRecord) -> Result<Option<RawChange<'a>>> {
        if !self.matches(record) {
            return Ok(None);
        }
        let block = &record.blocks[0];
        let tid = |off| (block.number, off);
        let main = &record.main_data[..];
        let data = &block.data[..];
        let at = |off| image_tuple(&block.image, block.image_hole, off);
        let change = match (record.rmid, record.info & 0x70) {
            (10, 0) => {
                let off = word(main, 0)?;
                let flags = *main.get(2).ok_or(Invalid("short heap insert"))?;
                RawChange::Insert(
                    tid(off),
                    if data.is_empty() { at(off)? } else { data },
                    flags & 4 != 0,
                )
            }
            (9, 0x50) => {
                let count = word(main, 2)? as usize;
                let init = record.info & 0x80 != 0;
                if count == 0
                    || count > 8192 / 24
                    || main.len() != 4 + if init { 0 } else { 2 * count }
                {
                    return Err(Invalid("invalid multi-insert tuple count"));
                }
                let mut rows = Vec::with_capacity(count);
                let mut pos = 0;
                for i in 0..count {
                    let off = if init {
                        i as u16 + 1
                    } else {
                        word(main, 4 + i * 2)?
                    };
                    if data.is_empty() {
                        rows.push((tid(off), at(off)?));
                    } else {
                        let len = word(data, pos)? as usize;
                        let end = pos + 7 + len;
                        rows.push((
                            tid(off),
                            data.get(pos + 2..end)
                                .ok_or(Invalid("short multi-insert tuple"))?,
                        ));
                        pos = end.next_multiple_of(2);
                    }
                }
                if !data.is_empty() && pos != data.len().next_multiple_of(2) {
                    return Err(Invalid("unexpected multi-insert data"));
                }
                RawChange::MultiInsert(rows)
            }
            (10, 0x20 | 0x40) => {
                let off = word(main, 12)?;
                let flags = main[7];
                let old_page = record.blocks.get(1).unwrap_or(block);
                if old_page.relation != self.relation || old_page.fork != 0 {
                    return Err(Invalid("update references another relation"));
                }
                RawChange::Update {
                    from: (old_page.number, word(main, 4)?),
                    to: tid(off),
                    old: (flags & 4 != 0).then_some(&main[14..]),
                    new: if data.is_empty() {
                        Delta::parse(at(off)?, 0)?
                    } else {
                        Delta::parse(data, flags)?
                    },
                }
            }
            (10, 0x10) => {
                let flags = *main.get(7).ok_or(Invalid("short heap delete"))?;
                let off = word(main, 4)?;
                if flags & 8 != 0 {
                    RawChange::Cancel(tid(off))
                } else {
                    let old = if flags & 2 != 0 {
                        Some(&main[8..])
                    } else if block.image_hole.is_some() {
                        Some(at(off)?)
                    } else {
                        None
                    };
                    RawChange::Delete(tid(off), old)
                }
            }
            (10, 0x50) => RawChange::Confirm(tid(word(main, 0)?)),
            (10, 0x70) => return Err(Invalid("in-place heap change is unsupported")),
            _ => return Ok(None),
        };
        Ok(Some(change))
    }
}

fn word(bytes: &[u8], offset: usize) -> Result<u16> {
    let b = bytes
        .get(offset..offset + 2)
        .ok_or(Invalid("short heap header"))?;
    Ok(u16::from_le_bytes([b[0], b[1]]))
}

// Only a selected heap's first block can supply a missing new tuple. Leave
// unrelated WAL and the caller's original on-wire bytes untouched.
pub(super) fn inflate_image(record: &mut WalRecord) -> Result<()> {
    let block = record
        .blocks
        .first_mut()
        .ok_or(Invalid("missing heap block"))?;
    if !block.data.is_empty() {
        return Ok(());
    }
    let Some((method, offset, hole)) = block.compressed.take() else {
        return Ok(());
    };
    let size = 8192 - hole;
    let image = match method {
        2 | 4 => toast::pglz(&block.image, size)?,
        8 => lz4_flex::block::decompress(&block.image, size)
            .map_err(|_| Invalid("invalid LZ4 image"))?,
        16 => zstd::bulk::decompress(&block.image, size)
            .map_err(|_| Invalid("invalid Zstandard image"))?,
        _ => return Err(Invalid("unknown WAL image compression")),
    };
    if image.len() != size {
        return Err(Invalid("wrong decompressed page length"));
    }
    block.image = image.into();
    block.image_hole = Some(offset);
    Ok(())
}

// ItemIdData contains a 15-bit offset, 2 flags and a 15-bit length. Heap
// tuples lie after the page hole. The last five bytes of the fixed header
// have the same format as xl_heap_header in an ordinary WAL tuple.
pub(super) fn image_tuple(page: &[u8], hole: Option<usize>, offset: u16) -> Result<&[u8]> {
    let hole = hole.ok_or(Invalid("missing tuple or compressed page image"))?;
    let lower = word(page, 12)? as usize;
    let upper = word(page, 14)? as usize;
    let special = word(page, 16)? as usize;
    let index = 24 + 4 * offset as usize;
    if offset == 0
        || index > lower
        || lower > upper
        || upper > special
        || special > 8192
        || !(page.len() == 8192 || (hole == lower && page.len() == 8192 - (upper - lower)))
    {
        return Err(Invalid("invalid heap image or item offset"));
    }
    let item = page
        .get(index - 4..index)
        .ok_or(Invalid("truncated line pointer"))?;
    let item = u32::from_le_bytes(item.try_into().unwrap()) as usize;
    let start = item & 0x7fff;
    let len = item >> 17;
    if (item >> 15) & 3 != 1 || start < upper || len < 23 || start + len > special {
        return Err(Invalid("invalid heap line pointer"));
    }
    let pos = start - (8192 - page.len());
    Ok(&page[pos + 18..pos + len])
}

pub(super) type Tid = (u32, u16);

pub(super) fn tid_key((block, offset): Tid) -> i64 {
    (i64::from(block) << 16) | i64::from(offset)
}

pub(super) enum RawChange<'a> {
    Insert(Tid, &'a [u8], bool),
    MultiInsert(Vec<(Tid, &'a [u8])>),
    Update {
        from: Tid,
        to: Tid,
        old: Option<&'a [u8]>,
        new: Delta<'a>,
    },
    Delete(Tid, Option<&'a [u8]>),
    Confirm(Tid),
    Cancel(Tid),
}

/// PostgreSQL copies common prefixes/suffixes from the old *data*, after
/// t_hoff. The new header, bitmap and alignment padding are always logged.
pub(super) struct Delta<'a> {
    bytes: &'a [u8],
    prefix: usize,
    suffix: usize,
}

fn header_len(bytes: &[u8]) -> Result<usize> {
    let hoff = *bytes.get(4).ok_or(Invalid("short delta header"))? as usize;
    if hoff < 24 || hoff - 18 > bytes.len() {
        return Err(Invalid("invalid delta header"));
    }
    Ok(hoff - 18)
}

impl<'a> Delta<'a> {
    fn parse(bytes: &'a [u8], flags: u8) -> Result<Self> {
        let mut pos = 0;
        let mut length = |mask| -> Result<usize> {
            if flags & mask == 0 {
                return Ok(0);
            }
            let n = word(bytes, pos)? as usize;
            pos += 2;
            Ok(n)
        };
        let prefix = length(0x20)?;
        let suffix = length(0x40)?;
        Ok(Self {
            bytes: &bytes[pos..],
            prefix,
            suffix,
        })
    }

    fn full(&self) -> Result<&'a [u8]> {
        if self.prefix + self.suffix != 0 {
            return Err(Invalid("update requires previous tuple"));
        }
        Ok(self.bytes)
    }

    pub(super) fn restore(self, old: &[u8]) -> Result<Vec<u8>> {
        let old = &old[header_len(old)?..];
        let (header, middle) = self.bytes.split_at(header_len(self.bytes)?);
        if self.prefix + self.suffix > old.len()
            || self.bytes.len() + self.prefix + self.suffix > 8192
        {
            return Err(Invalid("invalid heap update delta"));
        }
        Ok([
            header,
            &old[..self.prefix],
            middle,
            &old[old.len() - self.suffix..],
        ]
        .concat())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn delta_uses_the_data_after_each_bitmap() {
        let old = [1, 0, 0, 0, 24, 0, 1, 2, 3, 4, 5, 6];
        let delta = [2, 0, 2, 0, 1, 0, 1, 0, 24, 1, 9];
        assert_eq!(
            Delta::parse(&delta, 0x60).unwrap().restore(&old).unwrap(),
            [1, 0, 1, 0, 24, 1, 1, 2, 9, 5, 6]
        );
        assert!(Delta::parse(&delta, 0x60)
            .unwrap()
            .restore(&old[..9])
            .is_err());
        assert!(Delta::parse(&delta[..3], 0x60).is_err());
    }

    #[test]
    fn invalid_tuple_headers_and_page_offsets_are_errors() {
        assert!(datum::split_tuple(&[1, 0, 0, 0, 24], 1).is_err());
        assert!(datum::split_tuple(&[1, 0, 1, 0, 24, 0], 9).is_err());
        assert!(image_tuple(&[0; 8192], Some(0), 0).is_err());
        assert!(image_tuple(&[0; 16], Some(0), 1).is_err());
        assert!(jsonb::render(&[0xff; 5]).is_err());
        assert!(datum::decimal(&[0, 0xc0]).is_err());
    }
}
