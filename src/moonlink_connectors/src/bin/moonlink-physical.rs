//! Stream one PostgreSQL heap into a local Iceberg warehouse.
use moonlink_connectors::pg_replicate::{physical::PhysicalMirror, table::TableName};
use std::{env, path::Path};
use tokio_postgres::types::PgLsn;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = env::args().skip(1).collect();
    let [source, slot, directory] = args.as_slice() else {
        return Err("usage: moonlink-physical SCHEMA.TABLE PHYSICAL_SLOT MIRROR_DIRECTORY (set DATABASE_URL)".into());
    };
    let (schema, name) = TableName::parse_schema_name(source)?;
    let mirror = PhysicalMirror::open_local(
        &env::var("DATABASE_URL")?,
        slot,
        TableName { schema, name },
        Path::new(directory),
    )
    .await?;
    eprintln!("Mirroring {source} into {directory}/warehouse. Iceberg flush LSN {}. Press Ctrl-C to stop.", PgLsn::from(mirror.durable_lsn()));
    let lsn = mirror
        .run_until(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;
    eprintln!("Iceberg flush LSN {}", PgLsn::from(lsn));
    Ok(())
}
