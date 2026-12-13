//! Decode PostgreSQL's JsonbContainer into PostgreSQL-style JSON text.
//! Render numbers directly to avoid a lossy round trip through f64.
use super::{
    datum::{decimal, int},
    Invalid, Result,
};

pub(super) fn render(bytes: &[u8]) -> Result<String> {
    let mut out = String::with_capacity(bytes.len());
    container(bytes, &mut out, 0)?;
    Ok(out)
}

fn container(bytes: &[u8], out: &mut String, depth: u8) -> Result<()> {
    if depth > 64 {
        return Err(Invalid("JSONB nesting exceeds 64 levels"));
    }
    let header = int(bytes, 0)?;
    let count = (header & 0x0fff_ffff) as usize;
    let (object, scalar) = match header >> 28 {
        2 => (true, false),
        4 => (false, false),
        5 if count == 1 && depth == 0 => (false, true),
        _ => return Err(Invalid("invalid JSONB container")),
    };
    let n = if object { count * 2 } else { count };
    let payload = bytes
        .get(4 + 4 * n..)
        .ok_or(Invalid("short JSONB entry table"))?;
    // Object keys precede all their values. Resolve both length and offset
    // JEntries once, then interleave keys and values in original key order.
    let mut entries = Vec::with_capacity(n);
    let mut pos = 0;
    for i in 0..n {
        let entry = int(bytes, 4 + 4 * i)?;
        let len = (entry & 0x0fff_ffff) as usize;
        let end = if entry & 0x8000_0000 == 0 {
            pos + len
        } else {
            len
        };
        let tag = (entry >> 28) & 7;
        if pos > end || (object && i < count && tag != 0) {
            return Err(Invalid("invalid JSONB entry"));
        }
        let start = if matches!(tag, 1 | 5) {
            pos.next_multiple_of(4)
        } else {
            pos
        };
        entries.push((
            tag,
            payload
                .get(start..end)
                .ok_or(Invalid("invalid JSONB offset"))?,
        ));
        pos = end;
    }
    if pos != payload.len() {
        return Err(Invalid("trailing JSONB data"));
    }
    if !scalar {
        out.push(if object { '{' } else { '[' });
    }
    for i in 0..count {
        if i != 0 {
            out.push_str(", ");
        }
        let (kind, b) = if object {
            string(entries[i].1, out)?;
            out.push_str(": ");
            entries[i + count]
        } else {
            entries[i]
        };
        match kind {
            0 => string(b, out)?,
            1 if int(b, 0)? as usize == b.len() * 4 => {
                out.push_str(&decimal(&b[4..])?.to_plain_string())
            }
            2 if b.is_empty() => out.push_str("false"),
            3 if b.is_empty() => out.push_str("true"),
            4 if b.is_empty() => out.push_str("null"),
            5 => container(b, out, depth + 1)?,
            _ => return Err(Invalid("invalid JSONB value")),
        }
    }
    if !scalar {
        out.push(if object { '}' } else { ']' });
    }
    Ok(())
}

fn string(b: &[u8], out: &mut String) -> Result<()> {
    let s = std::str::from_utf8(b).map_err(|_| Invalid("invalid UTF8 in JSONB"))?;
    out.push_str(&serde_json::to_string(s).map_err(|_| Invalid("invalid JSONB string"))?);
    Ok(())
}
