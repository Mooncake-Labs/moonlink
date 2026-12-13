//! A checkpoint is the set of live heap tuples at a WAL boundary with no
//! outstanding table changes. On restart a newer Iceberg snapshot is allowed:
//! replay up to its flush LSN rebuilds the TID index without re-emitting rows.
use super::*;
use futures::TryStreamExt;
use std::fs::{self, File};
use std::io::{self, BufWriter, Write};
use tokio_postgres::Client;

// Stream checkpoints through a fixed buffer so a full-table mirror does
// not allocate a second copy of its heap and TOAST data on every flush.
struct ChecksumWriter {
    file: File,
    crc: u32,
}

impl Write for ChecksumWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let n = self.file.write(bytes)?;
        self.crc = crc32c::crc32c_append(self.crc, &bytes[..n]);
        Ok(n)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}

#[derive(bincode::Encode, bincode::Decode)]
pub(super) struct State {
    pub position: WalPosition,
    pub applied: u64,
    pub relation: Relation,
    pub source: String,
    pub destination: (String, Vec<String>, String),
    pub slot: String,
    pub toast: heap::Toast,
    pub rows: HashMap<Tid, Vec<u8>>,
}

impl State {
    pub fn load(dir: &Path) -> Result<Option<Self>> {
        let bytes = match fs::read(dir.join("heap.v1")) {
            Ok(data) => data,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        let len = bytes
            .len()
            .checked_sub(4)
            .ok_or(Invalid("truncated physical checkpoint"))?;
        let (body, checksum) = bytes.split_at(len);
        if checksum != crc32c::crc32c(body).to_le_bytes() {
            return Err(Invalid("physical checkpoint checksum mismatch"));
        }
        let (state, n) = bincode::decode_from_slice(body, bincode::config::standard())
            .map_err(|_| Invalid("invalid physical checkpoint"))?;
        if n != body.len() {
            return Err(Invalid("trailing physical checkpoint data"));
        }
        Ok(Some(state))
    }

    // Sync the file and rename before allowing the primary to recycle WAL.
    pub fn save(&self, dir: &Path) -> Result<()> {
        let path = dir.join("heap.pending");
        let mut output = BufWriter::with_capacity(
            128 << 10,
            ChecksumWriter {
                file: File::create(&path)?,
                crc: 0,
            },
        );
        bincode::encode_into_std_write(self, &mut output, bincode::config::standard())
            .map_err(|_| Invalid("cannot encode physical checkpoint"))?;
        let ChecksumWriter { mut file, crc } = output.into_inner().map_err(|e| e.into_error())?;
        file.write_all(&crc.to_le_bytes())?;
        file.sync_all()?;
        fs::rename(path, dir.join("heap.v1"))?;
        File::open(dir)?.sync_all()?;
        Ok(())
    }

    /// The caller holds SHARE, excluding writers, rewrites and vacuum. SQL
    /// chooses only visible CTIDs. We need each tuple's actual storage bytes
    /// for subsequent WAL updates with prefix/suffix compression.
    pub async fn seed(&mut self, client: &Client, name: &str, schema: &HeapSchema) -> Result<()> {
        let exists: bool = client
            .query_one(&format!("SELECT EXISTS (SELECT FROM ONLY {name})"), &[])
            .await?
            .get(0);
        if !exists {
            return Ok(());
        }
        if let Some((oid, _)) = schema.toast {
            let relation: String = client
                .query_one(
                    "SELECT oid::regclass::text FROM pg_catalog.pg_class WHERE oid=$1",
                    &[&oid],
                )
                .await?
                .get(0);
            let sql = format!("SELECT split_part(trim(both '()' from ctid::text), ',', 1)::bigint,
                split_part(trim(both '()' from ctid::text), ',', 2)::int2, chunk_id, chunk_seq, chunk_data
                FROM {relation} ORDER BY chunk_id, chunk_seq");
            let chunks = client.query_raw(&sql, std::iter::empty::<&str>()).await?;
            tokio::pin!(chunks);
            while let Some(chunk) = chunks.try_next().await? {
                let tid = (chunk.get::<_, i64>(0) as u32, chunk.get::<_, i16>(1) as u16);
                self.toast.append(
                    tid,
                    chunk.get(2),
                    chunk.get::<_, i32>(3) as u32,
                    chunk.get(4),
                )?;
            }
        }
        let namespace: String = client.query_opt(
            "SELECT n.nspname FROM pg_catalog.pg_extension e JOIN pg_catalog.pg_namespace n ON n.oid=e.extnamespace WHERE e.extname='pageinspect'",
            &[]).await?.ok_or(Invalid("install pageinspect to seed a nonempty physical mirror"))?.get(0);
        let sql = format!("SELECT blk, offsets, {}.get_raw_page($1, blk)
            FROM (SELECT split_part(trim(both '()' from ctid::text), ',', 1)::bigint AS blk,
                         array_agg(split_part(trim(both '()' from ctid::text), ',', 2)::int2) AS offsets
                  FROM ONLY {name} GROUP BY 1) visible", pg_escape::quote_identifier(&namespace));
        let pages = client.query_raw(&sql, [&name]).await?;
        tokio::pin!(pages);
        while let Some(page) = pages.try_next().await? {
            let block = page.get::<_, i64>(0) as u32;
            let data: &[u8] = page.get(2);
            for off in page.get::<_, Vec<i16>>(1) {
                let tuple = heap::image_tuple(data, Some(0), off as u16)?;
                self.rows.insert((block, off as u16), tuple.to_vec());
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn corrupt_checkpoint_is_never_treated_as_a_fresh_mirror() {
        let dir = tempfile::tempdir().unwrap();
        assert!(State::load(dir.path()).unwrap().is_none());
        let path = dir.path().join("heap.v1");
        for bytes in [b"".as_slice(), b"123", b"bad-checksum"] {
            fs::write(&path, bytes).unwrap();
            assert!(State::load(dir.path()).is_err());
        }
    }
}
