use super::PhysicalMirror;
use arrow_array::{Array, Int32Array, StringArray};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use std::{collections::HashSet, fs::File};

// Read the *reopened* table's Parquet files, applying position deletes and
// the Iceberg deletion vectors. No rows come from the physical TID index.
pub async fn visit_rows(mirror: &PhysicalMirror, mut visit: impl FnMut(i32, &str)) {
    let read = mirror
        .resources()
        .read_state_manager
        .try_read(Some(mirror.durable_lsn()))
        .await
        .unwrap();
    visit_read(&read, &mut visit);
}

/// Also covers temporary Parquet files materialized from the live buffer.
pub fn visit_read(read: &moonlink::ReadState, mut visit: impl FnMut(i32, &str)) {
    let (paths, puffins, vectors, positions) = moonlink::decode_read_state_for_testing(read);
    let mut deleted: HashSet<_> = positions
        .iter()
        .map(|d| (d.data_file_number, d.data_file_row_number))
        .collect();
    for vector in vectors {
        let bytes = std::fs::read(&puffins[vector.puffin_file_number as usize]).unwrap();
        let start = vector.offset as usize;
        let blob = &bytes[start..start + vector.size as usize];
        assert_eq!(&blob[4..8], &[0xd1, 0xd3, 0x39, 0x64]);
        for pos in roaring::RoaringTreemap::deserialize_from(&blob[8..blob.len() - 4]).unwrap() {
            deleted.insert((vector.data_file_number, pos as u32));
        }
    }
    for (i, path) in paths.iter().enumerate() {
        let mut index = 0;
        for batch in ParquetRecordBatchReaderBuilder::try_new(File::open(path).unwrap())
            .unwrap()
            .build()
            .unwrap()
        {
            let batch = batch.unwrap();
            let ids = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            let values = batch
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            for j in 0..batch.num_rows() {
                if !deleted.contains(&(i as u32, index)) {
                    assert!(ids.is_valid(j));
                    assert!(values.is_valid(j));
                    visit(ids.value(j), values.value(j));
                }
                index += 1;
            }
        }
    }
}
