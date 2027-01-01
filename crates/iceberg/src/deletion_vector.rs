//! Deletion vectors (format v3): the deleted rows of one data file as a
//! bitmap of positions, kept as a blob in a Puffin file.
//!
//! The manifest entry says where in the Puffin file the blob is, so the
//! file's footer is not read. The blob is, in this order:
//!
//! - the length of the two parts after it, as 4 bytes (big-endian)
//! - the magic bytes `D1 D3 39 64`
//! - the bitmap, in the portable 64-bit Roaring format
//! - the CRC-32 of the magic bytes and the bitmap, as 4 bytes (big-endian)

use std::sync::Arc;

use flate2::Crc;
use futures::lock::Mutex;
use object_store::ObjectStoreExt;
use roaring::RoaringTreemap;

use arneb_common::error::{ConnectorError, ExecutionError};
use arneb_common::memory_pool::MemoryReservation;

use crate::datasource::resolve;
use crate::deletes::DeleteReader;
use crate::manifest::DataFile;

const MAGIC: [u8; 4] = [0xD1, 0xD3, 0x39, 0x64];
/// Of the length, and of the checksum.
const WORD: usize = 4;

/// The deletion vector of a data file, read when the file is first scanned
/// and kept until the scan is dropped.
#[derive(Debug)]
pub(crate) struct DeletionVector {
    /// The Puffin file.
    uri: String,
    /// Where the blob is in it.
    offset: u64,
    length: u64,
    /// Rows it deletes, if the manifest says so.
    rows: Option<u64>,
    loaded: Mutex<Option<Arc<Loaded>>>,
}

#[derive(Debug)]
struct Loaded {
    rows: RoaringTreemap,
    _memory: MemoryReservation,
}

impl DeletionVector {
    /// The vector a manifest entry describes, and the data file it is about.
    pub(crate) fn new(table: &str, file: DataFile) -> Result<(String, Self), ConnectorError> {
        let missing = |what: &str| {
            ConnectorError::ReadError(format!(
                "Iceberg table {table}: the manifest gives no valid {what} for the deletion \
                 vector in '{}'",
                file.file_path
            ))
        };
        let number = |v: Option<i64>| v.and_then(|v| u64::try_from(v).ok());
        let offset = number(file.content_offset).ok_or_else(|| missing("content_offset"))?;
        let length = number(file.content_size_in_bytes)
            .filter(|length| offset.checked_add(*length).is_some())
            .ok_or_else(|| missing("content_size_in_bytes"))?;
        let data_file = file
            .referenced_data_file
            .clone()
            .ok_or_else(|| missing("referenced_data_file"))?;
        let rows = number(file.record_count);
        let vector = Self {
            uri: file.file_path,
            offset,
            length,
            rows,
            loaded: Mutex::new(None),
        };
        Ok((data_file, vector))
    }

    async fn load(&self, reader: DeleteReader<'_>) -> Result<Arc<Loaded>, ExecutionError> {
        let mut loaded = self.loaded.lock().await;
        if let Some(loaded) = &*loaded {
            return Ok(loaded.clone());
        }
        // In memory, the bitmap takes about what it takes in the file.
        let mut memory = reader.reservation("iceberg deletion vector");
        memory.try_grow(usize::try_from(self.length).unwrap_or(usize::MAX))?;
        let (store, path) = resolve(reader.storage, &self.uri)
            .map_err(|e| ExecutionError::InvalidOperation(e.to_string()))?;
        let blob = store
            .get_range(&path, self.offset..self.offset + self.length)
            .await
            .map_err(|e| self.invalid(e))?;
        let rows = decode(&blob).map_err(|e| self.invalid(e))?;
        if let Some(expected) = self.rows.filter(|n| *n != rows.len()) {
            return Err(self.invalid(format!(
                "it deletes {} rows, but the manifest says {expected}",
                rows.len()
            )));
        }
        let vector = Arc::new(Loaded {
            rows,
            _memory: memory,
        });
        *loaded = Some(vector.clone());
        Ok(vector)
    }

    /// The deleted positions, ascending, and the memory reserved for them.
    pub(crate) async fn positions(
        &self,
        reader: DeleteReader<'_>,
    ) -> Result<(Vec<u64>, MemoryReservation), ExecutionError> {
        let loaded = self.load(reader).await?;
        // A few bytes can stand for billions of rows, so reserve first.
        let mut memory = reader.reservation("iceberg deleted positions");
        let rows = usize::try_from(loaded.rows.len()).unwrap_or(usize::MAX);
        memory.try_grow(rows.saturating_mul(size_of::<u64>()))?;
        let mut positions = Vec::with_capacity(rows);
        positions.extend(&loaded.rows);
        Ok((positions, memory))
    }

    fn invalid(&self, e: impl std::fmt::Display) -> ExecutionError {
        ExecutionError::InvalidOperation(format!(
            "failed to read the Iceberg deletion vector at byte {} of '{}': {e}",
            self.offset, self.uri
        ))
    }
}

fn decode(blob: &[u8]) -> Result<RoaringTreemap, String> {
    let word = |bytes: &[u8]| bytes.try_into().map(u32::from_be_bytes).ok();
    let (length, rest) = blob.split_at_checked(WORD).ok_or("it is cut short")?;
    let (content, checksum) = rest
        .len()
        .checked_sub(WORD)
        .and_then(|at| rest.split_at_checked(at))
        .ok_or("it is cut short")?;
    if word(length).map(|n| n as usize) != Some(content.len()) {
        return Err("its length is not the one in the manifest".to_string());
    }
    let mut bitmap = content
        .strip_prefix(&MAGIC)
        .ok_or("it does not start with the magic bytes of a deletion vector")?;
    let mut crc = Crc::new();
    crc.update(content);
    if word(checksum) != Some(crc.sum()) {
        return Err("its checksum is wrong".to_string());
    }
    let rows = RoaringTreemap::deserialize_from(&mut bitmap).map_err(|e| e.to_string())?;
    if !bitmap.is_empty() {
        return Err("there are bytes after its bitmap".to_string());
    }
    Ok(rows)
}

/// The blob that deletes `rows`.
#[cfg(test)]
pub(crate) fn encode(rows: impl IntoIterator<Item = u64>) -> Vec<u8> {
    let mut content = MAGIC.to_vec();
    let rows: RoaringTreemap = rows.into_iter().collect();
    rows.serialize_into(&mut content).unwrap();
    let mut crc = Crc::new();
    crc.update(&content);
    let length = u32::try_from(content.len()).unwrap().to_be_bytes();
    [&length[..], &content, &crc.sum().to_be_bytes()].concat()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_blob_decodes_to_its_rows() {
        for rows in [
            vec![],
            vec![0, 1, 7],
            (0..100_000).collect(),
            vec![5, u64::from(u32::MAX) + 9],
        ] {
            let decoded: Vec<u64> = decode(&encode(rows.clone())).unwrap().iter().collect();
            assert_eq!(decoded, rows);
        }
    }

    #[test]
    fn a_damaged_blob_is_an_error() {
        let good = encode([1, 2, 3]);
        for at in 0..good.len() {
            let mut bad = good.clone();
            bad[at] ^= 1;
            assert!(decode(&bad).is_err(), "byte {at}");
            assert!(decode(&good[..at]).is_err(), "{at} bytes");
        }
        assert!(decode(&[&good[..], &[0]].concat()).is_err());
    }
}
