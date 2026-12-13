//! On-disk PostgreSQL datums use native byte order and heap alignment.
//! These are not the network encodings accepted by postgres_types::FromSql.
mod temporal;
use super::{
    jsonb, toast, word, HeapSchema, Invalid, Kind, PhysicalError, Result, TableRow, Toast, Type,
};
use crate::pg_replicate::{
    conversions::{numeric::PgNumeric, ArrayCell, Cell},
    util::normalize_numeric_cell,
};
use bigdecimal::{num_bigint::BigInt, BigDecimal};
use chrono::{NaiveDate, NaiveTime, TimeDelta};
use uuid::Uuid;

const EPOCH: NaiveDate = NaiveDate::from_ymd_opt(2000, 1, 1).unwrap();

pub(super) fn int(b: &[u8], at: usize) -> Result<u32> {
    Ok(u32::from_le_bytes(
        b.get(at..at + 4)
            .ok_or(Invalid("short datum"))?
            .try_into()
            .unwrap(),
    ))
}

fn fixed<const N: usize>(data: &[u8]) -> Result<[u8; N]> {
    data.try_into()
        .map_err(|_| Invalid("wrong fixed-width datum size"))
}

fn text(data: &[u8]) -> Result<&str> {
    std::str::from_utf8(data).map_err(|_| Invalid("invalid UTF8 datum"))
}

fn base(mut typ: &Type) -> &Type {
    while let Kind::Domain(inner) = typ.kind() {
        typ = inner;
    }
    typ
}

// Null bitmap and attribute offsets are relative to the original 23-byte
// heap header. WAL retains only its final 5 bytes, followed by bitmap/padding.
pub(super) fn split_tuple(tuple: &[u8], count: usize) -> Result<(&[u8], &[u8])> {
    let natts = word(tuple, 0)? as usize & 0x7ff;
    let flags = word(tuple, 2)?;
    let hoff = *tuple.get(4).ok_or(Invalid("short heap tuple"))? as usize;
    let nulls = if flags & 1 != 0 { count.div_ceil(8) } else { 0 };
    if natts != count
        || flags & 8 != 0
        || hoff != (23 + nulls).next_multiple_of(8)
        || tuple.len() < hoff - 18
    {
        return Err(Invalid("tuple header does not match schema"));
    }
    Ok((&tuple[5..5 + nulls], &tuple[hoff - 18..]))
}

fn is_null(bitmap: &[u8], index: usize) -> bool {
    !bitmap.is_empty() && bitmap[index / 8] & (1 << (index % 8)) == 0
}

impl HeapSchema {
    pub(in crate::pg_replicate::physical) fn tuple(&self, bytes: &[u8]) -> Result<TableRow> {
        self.tuple_with_toast(bytes, None)
    }

    pub(in crate::pg_replicate::physical) fn tuple_with_toast(
        &self,
        bytes: &[u8],
        toast: Option<&Toast<'_>>,
    ) -> Result<TableRow> {
        let (bitmap, data) = split_tuple(bytes, self.columns().len())?;
        let mut pos: usize = 0;
        let mut values = Vec::with_capacity(self.columns().len());
        for (i, column) in self.columns().iter().enumerate() {
            let cell = if is_null(bitmap, i) {
                Cell::Null
            } else {
                self.read(&column.typ, data, &mut pos, toast)
                    .map_err(|e| e.to_string())
                    .and_then(|value| normalize_numeric_cell(&column.typ, column.modifier, value))
                    .map_err(|reason| PhysicalError::Column {
                        column: column.name.clone(),
                        reason,
                    })?
            };
            values.push(cell);
        }
        if pos != data.len() {
            return Err(Invalid("trailing heap tuple data"));
        }
        Ok(TableRow { values })
    }

    fn read(
        &self,
        typ: &Type,
        data: &[u8],
        pos: &mut usize,
        toast: Option<&Toast<'_>>,
    ) -> Result<Cell> {
        let &(len, align) = self
            .layouts
            .get(&typ.oid())
            .ok_or(Invalid("unknown physical layout"))?;
        // Packed varlenas have a nonzero first byte and need no padding.
        if len != -1 || data.get(*pos) == Some(&0) {
            *pos = pos.next_multiple_of(align);
        }
        let start = *pos;
        let (header, width) = match len {
            -1 => {
                let byte = *data.get(start).ok_or(Invalid("short varlena"))?;
                if byte == 1 {
                    let chunks = toast.ok_or(Invalid(
                        "external TOAST value requires chunk reconstruction",
                    ))?;
                    let (oid, _) = self.toast.ok_or(Invalid("missing TOAST relation"))?;
                    *pos += 18;
                    let pointer = data
                        .get(start..*pos)
                        .ok_or(Invalid("short TOAST pointer"))?;
                    let value = chunks.resolve(pointer, oid)?;
                    return self.value(base(typ), &value);
                }
                if byte & 1 != 0 {
                    (1, (byte >> 1) as usize)
                } else {
                    let size = int(data, start)?;
                    if size & 2 != 0 {
                        *pos += (size >> 2) as usize;
                        let payload = data
                            .get(start + 4..*pos)
                            .ok_or(Invalid("invalid compressed TOAST length"))?;
                        return self.value(base(typ), &toast::decompress(payload)?);
                    }
                    (4, (size >> 2) as usize)
                }
            }
            n if n > 0 => (0, n as usize),
            _ => return Err(Invalid("unknown datum length")),
        };
        *pos += width;
        let bytes = data
            .get(start + header..*pos)
            .ok_or(Invalid("invalid datum length"))?;
        self.value(base(typ), bytes)
    }

    fn value(&self, typ: &Type, b: &[u8]) -> Result<Cell> {
        Ok(match *typ {
            Type::BOOL => Cell::Bool(match b {
                [0] => false,
                [1] => true,
                _ => return Err(Invalid("invalid boolean")),
            }),
            Type::INT2 => Cell::I16(i16::from_le_bytes(fixed(b)?)),
            Type::INT4 => Cell::I32(i32::from_le_bytes(fixed(b)?)),
            Type::INT8 => Cell::I64(i64::from_le_bytes(fixed(b)?)),
            Type::OID => Cell::U32(u32::from_le_bytes(fixed(b)?)),
            Type::FLOAT4 => Cell::F32(f32::from_le_bytes(fixed(b)?)),
            Type::FLOAT8 => Cell::F64(f64::from_le_bytes(fixed(b)?)),
            Type::BYTEA => Cell::Bytes(b.to_vec()),
            Type::TEXT | Type::VARCHAR => Cell::String(text(b)?.to_owned()),
            Type::BPCHAR => Cell::String(text(b)?.trim_end_matches(' ').to_owned()),
            Type::CHAR => {
                let [byte] = fixed(b)?;
                Cell::String(match byte {
                    0 => String::new(),
                    1..=127 => char::from(byte).to_string(),
                    // Match PostgreSQL's octal output for high-bit internal
                    // "char" values. These bytes are not individual UTF-8 characters.
                    _ => format!("\\{byte:03o}"),
                })
            }
            Type::NAME => Cell::String(text(b.split(|c| *c == 0).next().unwrap())?.to_owned()),
            Type::UUID => Cell::Uuid(Uuid::from_bytes(fixed(b)?)),
            Type::NUMERIC => Cell::Numeric(PgNumeric::Value(decimal(b)?)),
            Type::JSON => Cell::Json(text(b)?.to_owned()),
            Type::JSONB => Cell::Json(jsonb::render(b)?),
            Type::DATE | Type::TIME | Type::TIMESTAMP | Type::TIMESTAMPTZ if self.temporal_text => {
                Cell::String(temporal::format(typ, b)?)
            }
            Type::DATE => {
                let days = i32::from_le_bytes(fixed(b)?) as i64;
                Cell::Date(
                    EPOCH
                        .checked_add_signed(TimeDelta::days(days))
                        .ok_or(Invalid(
                            "date out of native range, bootstrap with --temporal-text",
                        ))?,
                )
            }
            Type::TIME => {
                let us = i64::from_le_bytes(fixed(b)?);
                if !(0..86_400_000_000).contains(&us) {
                    return Err(Invalid(
                        "time out of native range, bootstrap with --temporal-text",
                    ));
                }
                Cell::Time(
                    NaiveTime::from_num_seconds_from_midnight_opt(
                        (us / 1_000_000) as u32,
                        (us % 1_000_000) as u32 * 1000,
                    )
                    .unwrap(),
                )
            }
            Type::TIMESTAMP | Type::TIMESTAMPTZ => {
                let us = i64::from_le_bytes(fixed(b)?);
                let dt = EPOCH
                    .and_time(NaiveTime::MIN)
                    .checked_add_signed(TimeDelta::microseconds(us))
                    .ok_or(Invalid(
                        "timestamp out of native range, bootstrap with --temporal-text",
                    ))?;
                if *typ == Type::TIMESTAMP {
                    Cell::TimeStamp(dt)
                } else {
                    Cell::TimeStampTz(dt.and_utc())
                }
            }
            _ => match typ.kind() {
                Kind::Enum(_) => {
                    let (oid, label) = self
                        .labels
                        .get(&int(b, 0)?)
                        .ok_or(Invalid("unknown enum label"))?;
                    if *oid != typ.oid() {
                        return Err(Invalid("wrong enum type"));
                    }
                    Cell::String(label.clone())
                }
                Kind::Composite(fields) => {
                    // A nested HeapTupleHeaderData has a 4-byte varlena length,
                    // typmod, composite OID, then ctid before the two masks.
                    if int(b, 4)? != typ.oid() {
                        return Err(Invalid("wrong composite type"));
                    }
                    let (bitmap, data) =
                        split_tuple(b.get(14..).ok_or(Invalid("short composite"))?, fields.len())?;
                    let mut pos: usize = 0;
                    let mut cells = Vec::with_capacity(fields.len());
                    for (i, f) in fields.iter().enumerate() {
                        cells.push(if is_null(bitmap, i) {
                            Cell::Null
                        } else {
                            self.read(f.type_(), data, &mut pos, None)?
                        });
                    }
                    if pos != data.len() {
                        return Err(Invalid("trailing composite data"));
                    }
                    Cell::Composite(cells)
                }
                Kind::Array(inner) => Cell::Array(self.array(inner, b)?),
                _ => return Err(Invalid("unsupported heap type")),
            },
        })
    }

    fn array(&self, typ: &Type, b: &[u8]) -> Result<ArrayCell> {
        // ArrayType offsets include the removed 4-byte varlena header.
        let ndim = int(b, 0)?;
        let offset = int(b, 4)? as usize;
        if int(b, 8)? != typ.oid() {
            return Err(Invalid("array element type mismatch"));
        }
        let n = match ndim {
            0 => 0,
            1 if int(b, 16)? == 1 => int(b, 12)? as usize,
            _ => {
                return Err(Invalid(
                    "expected a one-dimensional array with lower bound 1",
                ))
            }
        };
        if n > b.len() * 8 {
            return Err(Invalid("invalid array length"));
        }
        let bitmap_len = if offset != 0 { n.div_ceil(8) } else { 0 };
        let head = if ndim == 0 { 12 } else { 20 };
        let bitmap = b
            .get(head..head + bitmap_len)
            .ok_or(Invalid("truncated array bitmap"))?;
        let start = (head + bitmap_len + 4).next_multiple_of(8);
        if offset != 0 && offset != start {
            return Err(Invalid("invalid array data offset"));
        }
        let data = b.get(start - 4..).ok_or(Invalid("truncated array"))?;
        let mut pos: usize = 0;
        let align = self
            .layouts
            .get(&typ.oid())
            .ok_or(Invalid("missing array element layout"))?
            .1;
        // Array elements are always nominally aligned, including varlenas.
        let mut values = (0..n).map(|i| {
            if is_null(bitmap, i) {
                return Ok(None);
            }
            pos = pos.next_multiple_of(align);
            self.read(typ, data, &mut pos, None).map(Some)
        });
        macro_rules! collect_cells {
            ($variant:ident) => {
                ArrayCell::$variant(
                    values
                        .by_ref()
                        .map(|v| match v? {
                            None => Ok(None),
                            Some(Cell::$variant(x)) => Ok(Some(x)),
                            _ => Err(Invalid("unexpected array element type")),
                        })
                        .collect::<Result<Vec<_>>>()?,
                )
            };
        }
        let result = match *base(typ) {
            Type::BOOL => collect_cells!(Bool),
            Type::INT2 => collect_cells!(I16),
            Type::INT4 => collect_cells!(I32),
            Type::INT8 => collect_cells!(I64),
            Type::FLOAT4 => collect_cells!(F32),
            Type::FLOAT8 => collect_cells!(F64),
            Type::NUMERIC => collect_cells!(Numeric),
            Type::OID => collect_cells!(U32),
            Type::DATE | Type::TIME | Type::TIMESTAMP | Type::TIMESTAMPTZ if self.temporal_text => {
                collect_cells!(String)
            }
            Type::DATE => collect_cells!(Date),
            Type::TIME => collect_cells!(Time),
            Type::TIMESTAMP => collect_cells!(TimeStamp),
            Type::TIMESTAMPTZ => collect_cells!(TimeStampTz),
            Type::JSON | Type::JSONB => collect_cells!(Json),
            Type::UUID => collect_cells!(Uuid),
            Type::BYTEA => collect_cells!(Bytes),
            _ if matches!(base(typ).kind(), Kind::Composite(_)) => collect_cells!(Composite),
            _ => collect_cells!(String),
        };
        if data.len() != pos.next_multiple_of(align) {
            return Err(Invalid("trailing array data"));
        }
        Ok(result)
    }
}

// PostgreSQL numeric.c NumericShort / NumericLong: base-10000 digits and a
// signed weight, distinct from the displayed number of decimal places.
pub(super) fn decimal(b: &[u8]) -> Result<BigDecimal> {
    let h = word(b, 0)?;
    let (negative, scale, weight, digits) = match h & 0xc000 {
        0xc000 => return Err(Invalid("non-finite numeric")),
        0x8000 => (
            h & 0x2000 != 0,
            (h >> 7) & 0x3f,
            ((h << 9) as i16) >> 9,
            &b[2..],
        ),
        _ => (h & 0x4000 != 0, h & 0x3fff, word(b, 2)? as i16, &b[4..]),
    };
    if digits.len() % 2 != 0 {
        return Err(Invalid("incomplete numeric digit"));
    }
    let mut value = BigInt::from(0);
    for digit in digits.chunks_exact(2) {
        let digit = u16::from_le_bytes(fixed(digit)?);
        if digit >= 10000 {
            return Err(Invalid("invalid numeric digit"));
        }
        value = value * 10000u32 + digit;
    }
    let exponent = 4 * (digits.len() as i64 / 2 - 1 - weight as i64);
    let decimal = BigDecimal::new(if negative { -value } else { value }, exponent);
    let scaled = decimal.with_scale(scale as i64);
    if scaled != decimal {
        return Err(Invalid("invalid numeric scale"));
    }
    Ok(scaled)
}
