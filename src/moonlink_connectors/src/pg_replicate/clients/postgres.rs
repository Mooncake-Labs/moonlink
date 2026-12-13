use std::collections::{HashMap, HashSet};

use crate::pg_replicate::conversions::text::TextFormatConverter;
use crate::pg_replicate::table::{ColumnSchema, LookupKey, SrcTableId, TableName, TableSchema};
use futures::future::err;
use native_tls::TlsConnector;
use pg_escape::{quote_identifier, quote_literal};
use postgres_native_tls::{MakeTlsConnector, TlsStream};
use postgres_replication::LogicalReplicationStream;
use thiserror::Error;
use tokio_postgres::error::SqlState;
use tokio_postgres::tls::MakeTlsConnect;
use tokio_postgres::{
    config::ReplicationMode,
    types::{Kind, PgLsn, Type},
    Client as PostgresClient, Config, CopyOutStream, SimpleQueryMessage, SimpleQueryRow,
};
use tokio_postgres::{Connection, Socket};
use tracing::Instrument;
use tracing::{debug, info_span, warn};

pub struct SlotInfo {
    pub confirmed_flush_lsn: PgLsn,
}

/// A client for Postgres logical replication
pub struct ReplicationClient {
    pub(in crate::pg_replicate) postgres_client: PostgresClient,
    in_txn: bool,
    /// Replication session that exported the current snapshot from a temporary slot. Kept open
    /// until the transaction ends: the snapshot stays importable only while it is idle, and closing
    /// it drops the temporary slot.
    snapshot_exporter: Option<(PostgresClient, tokio::task::JoinHandle<()>)>,
}

#[derive(Debug, Error)]
pub enum ReplicationClientError {
    #[error("native_tls error: {0}")]
    NativeTlsError(#[from] native_tls::Error),

    #[error("tokio_postgres error: {0}")]
    TokioPostgresError(#[from] tokio_postgres::Error),

    #[error("column {0} is missing from table {1}")]
    MissingColumn(String, String),

    #[error("publication {0} doesn't exist")]
    MissingPublication(String),

    #[error("oid column is not a valid u32")]
    OidColumnNotU32,

    #[error("replica identity '{0}' not supported")]
    ReplicaIdentityNotSupported(String),

    #[error("type modifier column is not a valid u32")]
    TypeModifierColumnNotI32,

    /// `{0}` is the column name with its type, e.g. `d (interval)`.
    #[error("column {0} of {2} has a type mirrors cannot store (type oid {1})")]
    UnsupportedType(String, u32, String),

    #[error("table {0} doesn't exist")]
    MissingTable(TableName),

    #[error("table with oid {0} doesn't exist")]
    MissingTableId(SrcTableId),

    #[error("not a valid PgLsn")]
    InvalidPgLsn,

    #[error("slot {0} already exists and is not a pgoutput slot for this database")]
    SlotConflict(String),

    #[error("failed to create slot")]
    FailedToCreateSlot,
}

/// Session settings for every copy and replication connection: one canonical, exact text form
/// for dates and timestamps, floats (shortest exact output), intervals and bytea (hex), whatever
/// the database or role defaults to. Postgres' own logical-replication worker pins the same.
const CANONICAL_TEXT_OPTIONS: &str = "-c TimeZone=UTC -c DateStyle=ISO -c IntervalStyle=postgres \
     -c extra_float_digits=3 -c bytea_output=hex";

impl ReplicationClient {
    /// Connect to a postgres database in logical replication mode without TLS
    pub async fn connect(
        uri: &str,
        replication_mode: bool,
    ) -> Result<(ReplicationClient, Connection<Socket, TlsStream<Socket>>), ReplicationClientError>
    {
        let tls = build_tls_connector()?;
        debug!("connecting to postgres");

        let mut config = uri.parse::<Config>()?;
        if replication_mode {
            config.replication_mode(ReplicationMode::Logical);
        }
        // Values are parsed from Postgres' text output (COPY and pgoutput), which follows session
        // settings: a local zone prints old timestamptz values with LMT offsets, and
        // extra_float_digits <= 0 rounds every float.
        let options = match config.get_options() {
            Some(existing) if !existing.is_empty() => {
                format!("{existing} {CANONICAL_TEXT_OPTIONS}")
            }
            _ => CANONICAL_TEXT_OPTIONS.to_string(),
        };
        config.options(&options);
        let (postgres_client, connection) = config.connect(tls).await?;

        debug!("successfully connected to postgres");

        Ok((
            ReplicationClient {
                postgres_client,
                in_txn: false,
                snapshot_exporter: None,
            },
            connection,
        ))
    }

    /// Run IDENTIFY_SYSTEM; only valid on a connection opened in replication mode.
    /// Returns (system identifier, database name).
    pub async fn identify_system(&self) -> Result<(String, String), ReplicationClientError> {
        for message in self.postgres_client.simple_query("IDENTIFY_SYSTEM").await? {
            if let SimpleQueryMessage::Row(row) = message {
                let column = |name: &str| {
                    row.get(name).map(str::to_string).ok_or_else(|| {
                        ReplicationClientError::MissingColumn(
                            name.to_string(),
                            "identify_system".to_string(),
                        )
                    })
                };
                return Ok((column("systemid")?, column("dbname")?));
            }
        }
        Err(ReplicationClientError::MissingColumn(
            "systemid".to_string(),
            "identify_system".to_string(),
        ))
    }

    /// Create a ReplicationClient from an existing PostgresClient
    pub fn from_client(postgres_client: PostgresClient) -> Self {
        ReplicationClient {
            postgres_client,
            in_txn: false,
            snapshot_exporter: None,
        }
    }

    /// Starts a read-only transaction with repeatable read isolation level
    pub async fn begin_readonly_transaction(&mut self) -> Result<(), ReplicationClientError> {
        // Now start the new read-only transaction
        self.postgres_client
            .simple_query("begin read only isolation level repeatable read;")
            .await?;
        self.in_txn = true;
        Ok(())
    }

    // Gets the current wal lsn
    pub async fn get_current_wal_lsn(&mut self) -> Result<PgLsn, ReplicationClientError> {
        let query = "SELECT pg_current_wal_lsn();";
        let result = self.postgres_client.query_one(query, &[]).await?;
        let lsn = result.get(0);
        Ok(lsn)
    }

    /// Commits a transaction
    pub async fn commit_txn(&mut self) -> Result<(), ReplicationClientError> {
        if self.in_txn {
            self.postgres_client.simple_query("commit;").await?;
            self.in_txn = false;
        }
        self.release_snapshot_exporter();
        Ok(())
    }

    fn release_snapshot_exporter(&mut self) {
        if let Some((client, task)) = self.snapshot_exporter.take() {
            drop(client);
            task.abort();
        }
    }

    pub async fn rollback_txn(&mut self) -> Result<(), ReplicationClientError> {
        if self.in_txn {
            self.postgres_client.simple_query("rollback;").await?;
            self.in_txn = false;
        }
        self.release_snapshot_exporter();
        Ok(())
    }

    pub async fn add_table_to_publication(
        &mut self,
        table_name: &TableName,
    ) -> Result<(), ReplicationClientError> {
        // ONLY: without it postgres also adds the table's inheritance children (and fails on a
        // temporary one); each child that is mirrored is added by its own mirror.
        let query = format!(
            "ALTER PUBLICATION moonlink_pub ADD TABLE ONLY {};",
            table_name.as_quoted_identifier()
        );
        match self.postgres_client.simple_query(&query).await {
            Ok(_) => Ok(()),
            // The publication outlives restarts, so recovered tables are usually still members.
            Err(e) if e.code() == Some(&SqlState::DUPLICATE_OBJECT) => Ok(()),
            Err(e) => Err(e.into()),
        }
    }

    pub async fn get_row_count(
        &mut self,
        table_name: &TableName,
    ) -> Result<i64, ReplicationClientError> {
        let query = format!(
            "SELECT COUNT(*) FROM {};",
            table_name.as_quoted_identifier()
        );
        let result = self.postgres_client.query_one(&query, &[]).await?;
        let row_count = result.get(0);
        Ok(row_count)
    }

    /// Estimate number of relation blocks using pg_relation_size and server block_size
    pub async fn estimate_relation_block_count(
        &mut self,
        table_name: &TableName,
    ) -> Result<i64, ReplicationClientError> {
        // Use parameterized to_regclass to resolve the qualified name safely
        let rel_ident = format!("{}", table_name.as_quoted_identifier());
        let query = "SELECT ((pg_relation_size(to_regclass($1)) + current_setting('block_size')::int - 1) / current_setting('block_size')::int) AS blocks;";
        let row = self.postgres_client.query_one(query, &[&rel_ident]).await?;
        let blocks: i64 = row.get(0);
        Ok(blocks)
    }

    /// Returns a [CopyOutStream] for a table
    pub async fn get_table_copy_stream(
        &mut self,
        table_name: &TableName,
        column_schemas: &[ColumnSchema],
    ) -> Result<(CopyOutStream, PgLsn), ReplicationClientError> {
        let column_list = column_schemas
            .iter()
            .map(|col| quote_identifier(&col.name))
            .collect::<Vec<_>>()
            .join(", ");

        // start a transaction
        self.postgres_client.simple_query("BEGIN;").await?;
        self.in_txn = true;

        // Get the current LSN before we start the copy
        let current_wal_lsn = self.get_current_wal_lsn().await?;

        // TODO(nbiscaro): Use binary format instead of text.
        let copy_query = format!(
            r#"COPY {} ({column_list}) TO STDOUT WITH (FORMAT text);"#,
            table_name.as_quoted_identifier(),
        );

        let stream = self.postgres_client.copy_out_simple(&copy_query).await?;

        // Note that we keep the transaction open
        // Once we are done consuming the stream, we will commit the transaction

        Ok((stream, current_wal_lsn))
    }

    /// Export a snapshot for the initial copy together with its exact replication position, and
    /// open a read-only transaction on it. Keeps the transaction open.
    ///
    /// The snapshot comes from a temporary logical slot, so the returned LSN is the slot's
    /// consistent point: transactions whose commit record starts before it are in the snapshot,
    /// all later ones are not. `pg_current_wal_lsn()` next to `pg_export_snapshot()` is not such a
    /// boundary (asynchronous commits become visible before their commit record is written, so they
    /// ended up both copied and replayed). Creating the slot waits for transactions running at that
    /// moment to finish.
    pub async fn export_snapshot_and_lsn(
        &mut self,
        uri: &str,
    ) -> Result<(String, PgLsn), ReplicationClientError> {
        let (exporter, connection) = ReplicationClient::connect(uri, true).await?;
        let connection_task = tokio::spawn(async move {
            if let Err(e) = connection.await {
                debug!("snapshot exporter connection closed: {}", e);
            }
        });
        let slot_name = format!("moonlink_copy_{}", uuid::Uuid::new_v4().simple());
        let query = format!(
            "CREATE_REPLICATION_SLOT {} TEMPORARY LOGICAL pgoutput EXPORT_SNAPSHOT",
            quote_identifier(&slot_name)
        );
        let created = exporter.postgres_client.simple_query(&query).await;
        let rows = match created {
            Ok(rows) => rows,
            Err(e) => {
                connection_task.abort();
                return Err(e.into());
            }
        };
        let mut exported = None;
        for message in rows {
            if let SimpleQueryMessage::Row(row) = message {
                let consistent_point: PgLsn = row
                    .get("consistent_point")
                    .ok_or(ReplicationClientError::MissingColumn(
                        "consistent_point".to_string(),
                        "create_replication_slot".to_string(),
                    ))?
                    .parse()
                    .map_err(|_| ReplicationClientError::InvalidPgLsn)?;
                let snapshot_name = row
                    .get("snapshot_name")
                    .ok_or(ReplicationClientError::MissingColumn(
                        "snapshot_name".to_string(),
                        "create_replication_slot".to_string(),
                    ))?
                    .to_string();
                exported = Some((snapshot_name, consistent_point));
            }
        }
        let Some((snapshot_name, consistent_point)) = exported else {
            connection_task.abort();
            return Err(ReplicationClientError::FailedToCreateSlot);
        };
        self.snapshot_exporter = Some((exporter.postgres_client, connection_task));
        if let Err(e) = self.begin_with_snapshot(&snapshot_name).await {
            self.release_snapshot_exporter();
            return Err(e);
        }
        Ok((snapshot_name, consistent_point))
    }

    /// Begin a repeatable read, read-only transaction and import a snapshot.
    pub async fn begin_with_snapshot(
        &mut self,
        snapshot_id: &str,
    ) -> Result<(), ReplicationClientError> {
        // Begin txn first
        self.postgres_client
            .simple_query("begin read only isolation level repeatable read;")
            .await?;
        self.in_txn = true;
        // Import the snapshot exported by coordinator
        let set_snapshot = format!("SET TRANSACTION SNAPSHOT {};", quote_literal(snapshot_id));
        self.postgres_client.simple_query(&set_snapshot).await?;
        Ok(())
    }

    /// Perform COPY using a SELECT with an additional WHERE predicate. Assumes caller opened a transaction.
    pub async fn copy_out_with_predicate(
        &mut self,
        table_name: &TableName,
        column_schemas: &[ColumnSchema],
        predicate_sql: &str,
    ) -> Result<CopyOutStream, ReplicationClientError> {
        let column_list = column_schemas
            .iter()
            .map(|col| quote_identifier(&col.name))
            .collect::<Vec<_>>()
            .join(", ");

        // NOTE: We assume transaction is already started and snapshot is set (if desired)
        let copy_query = format!(
            r#"COPY (SELECT {column_list} FROM {} WHERE {predicate}) TO STDOUT WITH (FORMAT text);"#,
            table_name.as_quoted_identifier(),
            predicate = predicate_sql
        );
        let stream = self.postgres_client.copy_out_simple(&copy_query).await?;
        Ok(stream)
    }

    /// Returns a vector of columns of a table, optionally filtered by a publication's column list
    pub async fn get_column_schemas(
        &self,
        table_id: SrcTableId,
        table_name: &TableName,
        publication: Option<&str>,
    ) -> Result<Vec<ColumnSchema>, ReplicationClientError> {
        // PostgreSQL 14 publishes every column and has no pg_publication_rel.prattrs.
        // Use the simple protocol here since this can be a replication connection.
        let publication = if publication.is_some() {
            let version = self
                .postgres_client
                .simple_query("SHOW server_version_num")
                .await?
                .into_iter()
                .find_map(|msg| match msg {
                    SimpleQueryMessage::Row(row) => row.get(0)?.parse::<u32>().ok(),
                    _ => None,
                });
            publication.filter(|_| version.is_none_or(|v| v >= 150000))
        } else {
            None
        };
        let (pub_cte, pub_pred) = if let Some(publication) = publication {
            (
                format!(
                    "with pub_attrs as (
                        select unnest(r.prattrs) AS pub_attnum
                        from pg_publication_rel r
                        left join pg_publication p on r.prpubid = p.oid
                        where p.pubname = {}
                        and r.prrelid = {}
                    )",
                    quote_literal(publication),
                    table_id
                ),
                "and (
                    case (select count(*) from pub_attrs)
                    when 0 then true
                    else (a.attnum in (select pub_attnum from pub_attrs))
                    end
                )",
            )
        } else {
            ("".into(), "")
        };

        let column_info_query = format!(
            "{}
            select a.attname,
                a.atttypid,
                format_type(a.atttypid, a.atttypmod) as type_name,
                a.atttypmod,
                a.attnotnull,
                a.attndims,
                coalesce(i.indisprimary, false) as primary
            from pg_attribute a
            left join pg_index i
                on a.attrelid = i.indrelid
                and a.attnum = any(i.indkey)
                and i.indisprimary = true
            where a.attnum > 0::int2
            and not a.attisdropped
            and a.attgenerated = ''
            and a.attrelid = {}
            {}
            order by a.attnum
            ",
            pub_cte, table_id, pub_pred
        );

        let mut column_schemas = vec![];

        for message in self
            .postgres_client
            .simple_query(&column_info_query)
            .await?
        {
            if let SimpleQueryMessage::Row(row) = message {
                let name = row
                    .try_get("attname")?
                    .ok_or(ReplicationClientError::MissingColumn(
                        "attname".to_string(),
                        "pg_attribute".to_string(),
                    ))?
                    .to_string();

                let type_oid = row
                    .try_get("atttypid")?
                    .ok_or(ReplicationClientError::MissingColumn(
                        "atttypid".to_string(),
                        "pg_attribute".to_string(),
                    ))?
                    .parse()
                    .map_err(|_| ReplicationClientError::OidColumnNotU32)?;

                let unsupported = || {
                    let type_name = row.get("type_name").unwrap_or("unknown type");
                    ReplicationClientError::UnsupportedType(
                        format!("{name} ({type_name})"),
                        type_oid,
                        table_name.to_string(),
                    )
                };
                // Get the Type from OID, handling composite types, arrays, domains and enums
                // recursively.
                let typ = self
                    .resolve_type(type_oid)
                    .await
                    .map_err(|_| unsupported())?;

                if !TextFormatConverter::is_supported_type(&typ) {
                    return Err(unsupported());
                }

                let modifier: i32 = row
                    .try_get("atttypmod")?
                    .ok_or(ReplicationClientError::MissingColumn(
                        "atttypmod".to_string(),
                        "pg_attribute".to_string(),
                    ))?
                    .parse()
                    .map_err(|_| ReplicationClientError::TypeModifierColumnNotI32)?;
                // A domain column has no modifier of its own; its values follow the domain's
                // (e.g. numeric(10,2)), which is what the mirror stores.
                let modifier = if matches!(typ.kind(), Kind::Domain(_)) {
                    self.domain_type_modifier(type_oid).await?
                } else {
                    modifier
                };

                let attndims: i32 = row
                    .try_get("attndims")?
                    .ok_or(ReplicationClientError::MissingColumn(
                        "attndims".to_string(),
                        "pg_attribute".to_string(),
                    ))?
                    .parse()
                    .map_err(|_| ReplicationClientError::TypeModifierColumnNotI32)?;

                if matches!(typ.kind(), Kind::Array(_)) && attndims > 1 {
                    return Err(unsupported());
                }

                let nullable =
                    row.try_get("attnotnull")?
                        .ok_or(ReplicationClientError::MissingColumn(
                            "attnotnull".to_string(),
                            "pg_attribute".to_string(),
                        ))?
                        == "f";

                column_schemas.push(ColumnSchema {
                    name,
                    typ,
                    modifier,
                    nullable,
                })
            }
        }

        Ok(column_schemas)
    }

    /// Recursively resolve a PostgreSQL type by its OID.
    /// This handles nested composite types and arrays of composite types.
    fn resolve_type<'a>(
        &'a self,
        type_oid: u32,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Type, ReplicationClientError>> + Send + 'a>,
    > {
        Box::pin(async move {
            // First try to get the type from OID
            if let Some(typ) = Type::from_oid(type_oid) {
                return Ok(typ);
            }

            // Query the database for the type information
            let (type_name, type_relid, schema_name, type_type, type_elem, type_base) =
                self.get_type_info(type_oid).await?;

            // A domain is stored as its base type; an enum as its label.
            if type_type == "d" {
                let base = self.resolve_type(type_base).await?;
                return Ok(Type::new(
                    type_name,
                    type_oid,
                    Kind::Domain(base),
                    schema_name,
                ));
            }
            if type_type == "e" {
                return Ok(Type::new(
                    type_name,
                    type_oid,
                    Kind::Enum(Vec::new()),
                    schema_name,
                ));
            }

            // https://www.postgresql.org/docs/current/catalog-pg-type.html
            // composite type (type_type == "c")
            let is_composite_type = type_type == "c";
            // If a data type is an array, typelem stores the OID of its element type.
            // For example, if typtype indicates an array type, typelem would point to the pg_type entry for the base type of the array elements (e.g., integer for integer[]).
            // If a data type is not an array, typelem will be 0.
            let is_array_type = type_type == "b" && type_elem != 0;

            if !is_composite_type && !is_array_type {
                // Return error for unknown types
                return Err(ReplicationClientError::UnsupportedType(
                    type_name,
                    type_oid,
                    format!("unknown type_type={}, type_elem={}", type_type, type_elem),
                ));
            }

            if is_array_type {
                // This is an array type, recursively resolve the element type
                let element_type = self.resolve_type(type_elem).await?;

                return Ok(Type::new(
                    type_name,
                    type_oid,
                    Kind::Array(element_type),
                    schema_name,
                ));
            }

            let composite_fields = self.get_composite_fields(type_relid).await?;

            Ok(Type::new(
                type_name,
                type_oid,
                Kind::Composite(composite_fields),
                schema_name,
            ))
        })
    }

    /// The type modifier a domain imposes on its values (the first one along its chain of base
    /// domains), or -1.
    async fn domain_type_modifier(&self, type_oid: u32) -> Result<i32, ReplicationClientError> {
        let mut type_oid = type_oid;
        loop {
            let query = format!(
                "SELECT typtypmod, typbasetype, typtype FROM pg_type WHERE oid = {type_oid}"
            );
            let row = self
                .postgres_client
                .simple_query(&query)
                .await?
                .into_iter()
                .find_map(|m| match m {
                    SimpleQueryMessage::Row(row) => Some(row),
                    _ => None,
                });
            let Some(row) = row else {
                return Ok(-1);
            };
            let typmod: i32 = row.get(0).unwrap_or("-1").parse().unwrap_or(-1);
            if typmod != -1 || row.get(2) != Some("d") {
                return Ok(typmod);
            }
            type_oid = row.get(1).unwrap_or("0").parse().unwrap_or(0);
        }
    }

    /// Query PostgreSQL type information by OID
    async fn get_type_info(
        &self,
        type_oid: u32,
    ) -> Result<(String, u32, String, String, u32, u32), ReplicationClientError> {
        let type_query = format!(
            "SELECT t.typname, t.typrelid, n.nspname, t.typtype, t.typelem, t.typbasetype
         FROM pg_type t
         JOIN pg_namespace n ON t.typnamespace = n.oid
         WHERE t.oid = {}",
            type_oid
        );

        let mut type_name = String::new();
        let mut type_relid = 0;
        let mut schema_name = String::new();
        let mut type_type = String::new();
        let mut type_elem = 0;
        let mut type_base = 0;

        // Query should return exactly one row since we're querying by OID which is unique
        let mut row_count = 0;
        for message in self.postgres_client.simple_query(&type_query).await? {
            if let SimpleQueryMessage::Row(row) = message {
                type_name = row.get("typname").unwrap().to_string();
                type_relid = row.get("typrelid").unwrap().parse().unwrap();
                schema_name = row.get("nspname").unwrap().to_string();
                type_type = row.get("typtype").unwrap().to_string();
                type_elem = row.get("typelem").unwrap().parse().unwrap_or(0);
                type_base = row.get("typbasetype").unwrap().parse().unwrap_or(0);
                row_count += 1;
            }
        }
        assert_eq!(
            row_count, 1,
            "Expected exactly one row for type OID {}",
            type_oid
        );

        Ok((
            type_name,
            type_relid,
            schema_name,
            type_type,
            type_elem,
            type_base,
        ))
    }

    /// Query composite type fields by relation ID
    async fn get_composite_fields(
        &self,
        type_relid: u32,
    ) -> Result<Vec<tokio_postgres::types::Field>, ReplicationClientError> {
        let fields_query = format!(
            "SELECT a.attname, a.atttypid
             FROM pg_attribute a
             WHERE a.attrelid = {}
             AND a.attnum > 0
             AND NOT a.attisdropped
             ORDER BY a.attnum",
            type_relid
        );

        let mut composite_fields = vec![];
        for message in self.postgres_client.simple_query(&fields_query).await? {
            if let SimpleQueryMessage::Row(row) = message {
                let field_name = row.get("attname").unwrap().to_string();
                let field_type_oid: u32 = row.get("atttypid").unwrap().parse().unwrap();

                // Recursively resolve the field type
                let field_type = self.resolve_type(field_type_oid).await?;

                composite_fields.push(tokio_postgres::types::Field::new(field_name, field_type));
            }
        }

        Ok(composite_fields)
    }

    async fn fetch_lookup_key(
        &self,
        table_id: SrcTableId,
        published_column_names: HashSet<String>,
    ) -> Result<Option<LookupKey>, ReplicationClientError> {
        let index_rows = self.fetch_index_rows(table_id).await?;

        for index_row in index_rows {
            let index_name = match index_row.get("index_name") {
                Some(name) => name.to_string(),
                None => continue,
            };

            let indkey = match index_row.get("indkey") {
                Some(key) => key,
                None => continue,
            };

            let column_infos = self.fetch_index_columns(table_id, indkey).await?;

            let mut columns = Vec::new();
            if column_infos.iter().any(|(_, not_null)| !not_null) {
                continue;
            }

            for (col_name, _) in &column_infos {
                columns.push(col_name.clone());
            }

            let all_columns_published = columns
                .iter()
                .all(|name| published_column_names.contains(name));

            if all_columns_published {
                return Ok(Some(LookupKey::Key {
                    name: index_name,
                    columns,
                }));
            }
        }

        Ok(None)
    }

    /// Finds a valid index for lookup key
    /// must be unique, not partial, not deferrable, and include only columns marked NOT NULL.
    /// Follows same definition as PG replica identity [https://www.postgresql.org/docs/current/sql-altertable.html#SQL-ALTERTABLE-REPLICA-IDENTITY]
    async fn fetch_index_rows(
        &self,
        src_table_id: SrcTableId,
    ) -> Result<Vec<SimpleQueryRow>, ReplicationClientError> {
        let query = format!(
            "
            SELECT
                c2.relname AS index_name,
                i.indkey,
                i.indisunique,
                i.indisprimary,
                i.indpred IS NOT NULL AS is_partial,
                COALESCE(con.condeferrable, false) AS is_deferrable
            FROM pg_index i
            JOIN pg_class c1 ON c1.oid = i.indrelid
            JOIN pg_class c2 ON c2.oid = i.indexrelid
            LEFT JOIN pg_constraint con ON con.conindid = i.indexrelid
            WHERE c1.oid = {}
            AND (i.indisunique OR i.indisprimary)
            AND i.indpred IS NULL
            AND (con.condeferrable IS NULL OR con.condeferrable = false)
            ORDER BY i.indisprimary DESC, c2.relname
            ",
            src_table_id
        );

        let result = self.postgres_client.simple_query(&query).await?;

        Ok(result
            .into_iter()
            .filter_map(|msg| match msg {
                SimpleQueryMessage::Row(row) => Some(row),
                _ => None,
            })
            .collect())
    }

    async fn fetch_index_columns(
        &self,
        src_table_id: SrcTableId,
        indkey: &str,
    ) -> Result<Vec<(String, bool)>, ReplicationClientError> {
        let query = format!(
            "
            SELECT a.attname, a.attnotnull
            FROM pg_attribute a
            WHERE a.attrelid = {}
            AND a.attnum = ANY(string_to_array('{}', ' ')::smallint[])
            ORDER BY array_position(string_to_array('{}', ' ')::smallint[], a.attnum)
            ",
            src_table_id, indkey, indkey
        );

        let result = self.postgres_client.simple_query(&query).await?;

        Ok(result
            .into_iter()
            .filter_map(|msg| match msg {
                SimpleQueryMessage::Row(row) => {
                    let name = row.get("attname")?.to_string();
                    let not_null = row.get("attnotnull") == Some("t");
                    Some((name, not_null))
                }
                _ => None,
            })
            .collect())
    }

    pub async fn get_lookup_key(
        &self,
        src_table_id: SrcTableId,
        column_schemas: &Vec<ColumnSchema>,
    ) -> Result<LookupKey, ReplicationClientError> {
        let column_names: HashSet<String> =
            column_schemas.iter().map(|cs| cs.name.clone()).collect();
        if let Some(unique_index_key) = self.fetch_lookup_key(src_table_id, column_names).await? {
            return Ok(unique_index_key);
        }

        // default to full row
        Ok(LookupKey::FullRow)
    }

    pub async fn get_table_schema(
        &self,
        src_table_id: SrcTableId,
        table_name: TableName,
        publication: Option<&str>,
    ) -> Result<TableSchema, ReplicationClientError> {
        let column_schemas = self
            .get_column_schemas(src_table_id, &table_name, publication)
            .await?;
        let lookup_key = self.get_lookup_key(src_table_id, &column_schemas).await?;

        let table_schema = TableSchema {
            table_name,
            src_table_id,
            column_schemas,
            lookup_key,
        };
        Ok(table_schema)
    }

    /// Returns the src table id (called relation id in Postgres) of a table
    /// Also checks whether the replica identity is default or full and
    /// returns an error if not.
    pub async fn get_src_table_id(
        &self,
        table: &TableName,
    ) -> Result<Option<SrcTableId>, ReplicationClientError> {
        let quoted_schema = quote_literal(&table.schema);
        let quoted_name = quote_literal(&table.name);

        let table_info_query = format!(
            "select c.oid,
                c.relreplident
            from pg_class c
            join pg_namespace n
                on (c.relnamespace = n.oid)
            where n.nspname = {}
                and c.relname = {}
            ",
            quoted_schema, quoted_name
        );

        for message in self.postgres_client.simple_query(&table_info_query).await? {
            if let SimpleQueryMessage::Row(row) = message {
                let replica_identity =
                    row.try_get("relreplident")?
                        .ok_or(ReplicationClientError::MissingColumn(
                            "relreplident".to_string(),
                            "pg_class".to_string(),
                        ))?;

                if !(replica_identity == "f") {
                    return Err(ReplicationClientError::ReplicaIdentityNotSupported(
                        replica_identity.to_string(),
                    ));
                }

                let oid: u32 = row
                    .try_get("oid")?
                    .ok_or(ReplicationClientError::MissingColumn(
                        "oid".to_string(),
                        "pg_class".to_string(),
                    ))?
                    .parse()
                    .map_err(|_| ReplicationClientError::OidColumnNotU32)?;
                return Ok(Some(oid));
            }
        }

        Ok(None)
    }

    pub async fn get_table_name_from_id(
        &self,
        src_table_id: SrcTableId,
    ) -> Result<TableName, ReplicationClientError> {
        let query = format!(
            "select n.nspname, c.relname from pg_class c join pg_namespace n on c.relnamespace = n.oid where c.oid = {};",
            src_table_id
        );
        let result = self.postgres_client.simple_query(&query).await?;
        for res in &result {
            if let SimpleQueryMessage::Row(row) = res {
                let schema = row
                    .get("nspname")
                    .ok_or(ReplicationClientError::MissingColumn(
                        "nspname".to_string(),
                        "pg_namespace".to_string(),
                    ))?;
                let name = row
                    .get("relname")
                    .ok_or(ReplicationClientError::MissingColumn(
                        "relname".to_string(),
                        "pg_class".to_string(),
                    ))?;
                return Ok(TableName {
                    schema: schema.to_string(),
                    name: name.to_string(),
                });
            }
        }
        Err(ReplicationClientError::MissingTableId(src_table_id))
    }

    /// Returns the slot info of an existing slot. The slot info currently only has the
    /// confirmed_flush_lsn column of the pg_replication_slots table.
    async fn get_slot(&self, slot_name: &str) -> Result<Option<SlotInfo>, ReplicationClientError> {
        let query = format!(
            "SELECT confirmed_flush_lsn, ({}) AS compatible FROM pg_replication_slots WHERE slot_name = {};",
            crate::pg_replicate::LOGICAL_SLOT,
            quote_literal(slot_name)
        );

        let query_result = self.postgres_client.simple_query(&query).await?;

        for res in &query_result {
            if let SimpleQueryMessage::Row(row) = res {
                if row.get("compatible") != Some("t") {
                    return Err(ReplicationClientError::SlotConflict(slot_name.to_owned()));
                }
                let confirmed_flush_lsn = row
                    .get("confirmed_flush_lsn")
                    .ok_or(ReplicationClientError::MissingColumn(
                        "confirmed_flush_lsn".to_string(),
                        "pg_replication_slots".to_string(),
                    ))?
                    .parse()
                    .map_err(|_| ReplicationClientError::InvalidPgLsn)?;

                return Ok(Some(SlotInfo {
                    confirmed_flush_lsn,
                }));
            }
        }

        Ok(None)
    }

    /// Creates a logical replication slot. This will only succeed if the postgres connection
    /// is in logical replication mode. Otherwise it will fail with the following error:
    /// `syntax error at or near "CREATE_REPLICATION_SLOT"``
    ///
    /// Returns the consistent_point column as slot info.
    async fn create_slot(&self, slot_name: &str) -> Result<SlotInfo, ReplicationClientError> {
        let query = format!(
            r#"CREATE_REPLICATION_SLOT {} LOGICAL pgoutput USE_SNAPSHOT"#,
            quote_identifier(slot_name)
        );
        let results = self.postgres_client.simple_query(&query).await?;

        for result in results {
            if let SimpleQueryMessage::Row(row) = result {
                let consistent_point: PgLsn = row
                    .get("consistent_point")
                    .ok_or(ReplicationClientError::MissingColumn(
                        "consistent_point".to_string(),
                        "create_replication_slot".to_string(),
                    ))?
                    .parse()
                    .map_err(|_| ReplicationClientError::InvalidPgLsn)?;
                return Ok(SlotInfo {
                    confirmed_flush_lsn: consistent_point,
                });
            }
        }
        Err(ReplicationClientError::FailedToCreateSlot)
    }

    /// Either return the slot info of an existing slot or creates a new
    /// slot and returns its slot info.
    pub async fn get_or_create_slot(
        &mut self,
        slot_name: &str,
    ) -> Result<SlotInfo, ReplicationClientError> {
        if let Some(slot_info) = self.get_slot(slot_name).await? {
            Ok(slot_info)
        } else {
            self.rollback_txn().await?;
            self.begin_readonly_transaction().await?;
            Ok(self.create_slot(slot_name).await?)
        }
    }

    /// Returns all table names in a publication
    pub async fn get_publication_table_names(
        &self,
        publication: &str,
    ) -> Result<Vec<TableName>, ReplicationClientError> {
        let publication_query = format!(
            "select schemaname, tablename from pg_publication_tables where pubname = {};",
            quote_literal(publication)
        );

        let mut table_names = vec![];
        for msg in self
            .postgres_client
            .simple_query(&publication_query)
            .await?
        {
            if let SimpleQueryMessage::Row(row) = msg {
                let schema = row
                    .get(0)
                    .ok_or(ReplicationClientError::MissingColumn(
                        "schemaname".to_string(),
                        "pg_publication_tables".to_string(),
                    ))?
                    .to_string();

                let name = row
                    .get(1)
                    .ok_or(ReplicationClientError::MissingColumn(
                        "tablename".to_string(),
                        "pg_publication_tables".to_string(),
                    ))?
                    .to_string();

                table_names.push(TableName { schema, name })
            }
        }

        Ok(table_names)
    }

    pub async fn publication_exists(
        &self,
        publication: &str,
    ) -> Result<bool, ReplicationClientError> {
        let publication_exists_query = format!(
            "select 1 as exists from pg_publication where pubname = {};",
            quote_literal(publication)
        );
        for msg in self
            .postgres_client
            .simple_query(&publication_exists_query)
            .await?
        {
            if let SimpleQueryMessage::Row(_) = msg {
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub async fn get_logical_replication_stream(
        &self,
        publication: &str,
        slot_name: &str,
        start_lsn: PgLsn,
    ) -> Result<LogicalReplicationStream, ReplicationClientError> {
        let options = format!(
            r#"("proto_version" '2', "publication_names" {}, "streaming" 'on')"#,
            quote_literal(publication),
        );

        let query = format!(
            r#"START_REPLICATION SLOT {} LOGICAL {} {}"#,
            quote_identifier(slot_name),
            start_lsn,
            options
        );

        let copy_stream = self
            .postgres_client
            .copy_both_simple::<bytes::Bytes>(&query)
            .await?;

        let stream = LogicalReplicationStream::new(copy_stream, Some(2));

        Ok(stream)
    }
}

#[cfg(not(feature = "test-tls"))]
pub fn build_tls_connector() -> Result<MakeTlsConnector, ReplicationClientError> {
    let connector = TlsConnector::new().expect("failed to create tls connector");
    let tls = MakeTlsConnector::new(connector);
    Ok(tls)
}

#[cfg(feature = "test-tls")]
pub fn build_tls_connector() -> Result<MakeTlsConnector, ReplicationClientError> {
    let file_path = "../../.devcontainer/certs/ca.crt";

    // check that file exists
    if !std::path::Path::new(file_path).exists() {
        warn!("file {} does not exist", file_path);
    }
    let pem_bytes = std::fs::read(file_path).unwrap();

    let connector = TlsConnector::builder()
        .add_root_certificate(native_tls::Certificate::from_pem(pem_bytes.as_slice()).unwrap())
        .build()
        .unwrap();

    let tls = MakeTlsConnector::new(connector);
    Ok(tls)
}
