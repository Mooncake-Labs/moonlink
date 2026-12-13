//! Decode PostgreSQL's JsonbContainer into PostgreSQL-style JSON text.
//! Render numbers directly to avoid a lossy round trip through f64.
use super::{
    datum::{decimal, int},
    Invalid, Result,
};

// PostgreSQL can store JSONB deeper than 64 levels. Keep traversal state
// on the heap so nesting depth cannot exhaust the decoder thread's stack.
struct Frame<'a> {
    entries: Vec<(u32, &'a [u8])>,
    count: usize,
    index: usize,
    object: bool,
    scalar: bool,
}

pub(super) fn render(bytes: &[u8]) -> Result<String> {
    let mut out = String::with_capacity(bytes.len());
    let mut stack = vec![container(bytes, &mut out, true)?];
    while let Some(frame) = stack.last_mut() {
        let i = frame.index;
        if i == frame.count {
            if !frame.scalar {
                out.push(if frame.object { '}' } else { ']' });
            }
            stack.pop();
            continue;
        }
        frame.index += 1;
        if i != 0 {
            out.push_str(", ");
        }
        let (kind, b) = if frame.object {
            string(frame.entries[i].1, &mut out)?;
            out.push_str(": ");
            frame.entries[i + frame.count]
        } else {
            frame.entries[i]
        };
        match kind {
            0 => string(b, &mut out)?,
            1 if int(b, 0)? as usize == b.len() * 4 => {
                out.push_str(&decimal(&b[4..])?.to_plain_string())
            }
            2 if b.is_empty() => out.push_str("false"),
            3 if b.is_empty() => out.push_str("true"),
            4 if b.is_empty() => out.push_str("null"),
            5 => stack.push(container(b, &mut out, false)?),
            _ => return Err(Invalid("invalid JSONB value")),
        }
    }
    Ok(out)
}

fn container<'a>(bytes: &'a [u8], out: &mut String, root: bool) -> Result<Frame<'a>> {
    let header = int(bytes, 0)?;
    let count = (header & 0x0fff_ffff) as usize;
    let (object, scalar) = match header >> 28 {
        2 => (true, false),
        4 => (false, false),
        5 if count == 1 && root => (false, true),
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
    Ok(Frame {
        entries,
        count,
        index: 0,
        object,
        scalar,
    })
}

fn string(b: &[u8], out: &mut String) -> Result<()> {
    let s = std::str::from_utf8(b).map_err(|_| Invalid("invalid UTF8 in JSONB"))?;
    out.push_str(&serde_json::to_string(s).map_err(|_| Invalid("invalid JSONB string"))?);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deeply_nested_jsonb_does_not_recurse() {
        let depth = 4096;
        let mut bytes = Vec::new();
        for i in (0..depth).rev() {
            bytes.extend_from_slice(&0x40000001_u32.to_le_bytes());
            let entry = if i == 0 {
                0x40000000
            } else {
                0x50000000 | (i * 8)
            };
            bytes.extend_from_slice(&(entry as u32).to_le_bytes());
        }
        assert_eq!(
            render(&bytes).unwrap(),
            format!("{}null{}", "[".repeat(depth), "]".repeat(depth))
        );
        bytes.pop();
        assert!(render(&bytes).is_err());
    }
}
