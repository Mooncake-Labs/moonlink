//! Print record metadata only. This live tail has no durable consumer.
use moonlink_connectors::pg_replicate::physical::PhysicalStream;
use tokio_postgres::types::PgLsn;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut stream = PhysicalStream::tail(&std::env::var("DATABASE_URL")?).await?;
    eprintln!("Tailing {:?}. Press Ctrl-C to stop.", stream.position());
    loop {
        let record = tokio::select! {
            record = stream.next_record() => record?,
            _ = tokio::signal::ctrl_c() => break,
        };
        println!(
            "{} xid={} rmgr={} info={:#04x} bytes={} blocks={}",
            PgLsn::from(record.start_lsn),
            record.xid,
            record.rmid,
            record.info,
            record.raw.len(),
            record.blocks.len()
        );
    }
    Ok(())
}
