//! Isolate COPY conversion and batch rotation from network and storage.
//! Run the optimized binary under /usr/bin/time -l (macOS) or -v (Linux) for peak RSS.
use arrow_schema::{DataType, Field, Schema};
use moonlink_connectors::pg_replicate::{
    conversions::{table_row::TableRow, text::TextFormatConverter, Cell},
    initial_copy_writer::ArrowBatchBuilder,
};
use std::{hint::black_box, sync::Arc, time::Instant};
use tokio_postgres::types::Type;

fn main() {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "value",
        DataType::Utf8,
        false,
    )]));
    let text = "x".repeat(1024);
    let mut builder = ArrowBatchBuilder::new(schema, 1024);
    let mut rows = 0;
    let start = Instant::now();
    for _ in 0..131_072 {
        let row = TableRow {
            values: vec![Cell::String(text.clone())],
        };
        if let Some(batch) = builder.append_table_row(row).unwrap() {
            rows += black_box(batch).num_rows();
        }
    }
    rows += black_box(builder.finish().unwrap().unwrap()).num_rows();
    assert_eq!(rows, 131_072);
    println!("{rows} 1 KiB COPY rows: {:?}", start.elapsed());

    let array = format!(
        "{{{}}}",
        (0..128)
            .map(|i| i.to_string())
            .collect::<Vec<_>>()
            .join(",")
    );
    let start = Instant::now();
    for _ in 0..50_000 {
        black_box(TextFormatConverter::try_from_str(&Type::INT4_ARRAY, black_box(&array)).unwrap());
    }
    println!("50000 128-element int arrays: {:?}", start.elapsed());
}
