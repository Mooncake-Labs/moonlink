//! Stream one PostgreSQL heap into a local Iceberg warehouse.
use futures::FutureExt;
use moonlink_connectors::pg_replicate::{
    clients::postgres::ReplicationClientError,
    physical::{PhysicalError, PhysicalMirror, TemporalMode},
    table::TableName,
};
use std::{
    env,
    path::Path,
    time::{Duration, Instant},
};
use tokio_postgres::types::PgLsn;

fn transient(error: &PhysicalError) -> bool {
    match error {
        PhysicalError::Invalid("WAL stream ended") => true,
        PhysicalError::Postgres(e)
        | PhysicalError::Client(ReplicationClientError::TokioPostgresError(e)) => {
            use std::error::Error;
            e.is_closed()
                || e.code().is_some_and(|c| {
                    c.code().starts_with("08") || matches!(c.code(), "57P01" | "57P02" | "57P03")
                })
                || e.source().is_some_and(|cause| cause.is::<std::io::Error>())
        }
        _ => false,
    }
}

async fn shutdown() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut term = signal(SignalKind::terminate()).expect("register SIGTERM");
        tokio::select! {
            _ = term.recv() => (),
            _ = tokio::signal::ctrl_c() => (),
        }
    }
    #[cfg(not(unix))]
    let _ = tokio::signal::ctrl_c().await;
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "warn,moonlink_physical=info".into()),
        )
        .with_writer(std::io::stderr)
        .with_ansi(false)
        .init();
    let args: Vec<_> = env::args().skip(1).collect();
    let (temporal, args) = match args.as_slice() {
        [flag, rest @ ..] if flag == "--temporal-text" => (TemporalMode::Text, rest),
        args => (TemporalMode::Native, args),
    };
    let [source, slot, directory] = args else {
        return Err("usage: moonlink-physical [--temporal-text] SCHEMA.TABLE PHYSICAL_SLOT MIRROR_DIRECTORY (set DATABASE_URL)".into());
    };
    let (schema, name) = TableName::parse_schema_name(source)?;
    let table = TableName { schema, name };
    let uri = env::var("DATABASE_URL")?;
    // A connection error can race the final checkpoint after a signal.
    let stop = shutdown().shared();
    let mut delay = 1;
    let mut reconnecting = false;
    loop {
        let began = Instant::now();
        let result = match PhysicalMirror::open_local_with_temporal_mode(
            &uri,
            slot,
            table.clone(),
            Path::new(directory),
            temporal,
        )
        .await
        {
            Ok(mirror) => {
                eprintln!("Mirroring {source} into {directory}/warehouse. Iceberg flush LSN {}. Press Ctrl-C to stop.", PgLsn::from(mirror.durable_lsn()));
                mirror.run_until(stop.clone()).await
            }
            Err(e) => Err(e),
        };
        match result {
            Ok(lsn) => {
                eprintln!("Iceberg flush LSN {}", PgLsn::from(lsn));
                return Ok(());
            }
            // A detached Iceberg flush may be finishing after a disconnect.
            // Only retry lock contention for a reconnect, not a second CLI.
            Err(e) if transient(&e) || (reconnecting && matches!(e, PhysicalError::WriterBusy)) => {
                reconnecting = true;
                if began.elapsed() >= Duration::from_secs(60) {
                    delay = 1;
                }
                eprintln!("Physical replication interrupted ({e}). Retrying in {delay}s.");
                tokio::select! {
                    _ = stop.clone() => return Ok(()),
                    _ = tokio::time::sleep(Duration::from_secs(delay)) => (),
                }
                delay = (2 * delay).min(30);
            }
            Err(e) => return Err(e.into()),
        }
    }
}
