//! Compressed rows a damaged file keeps from being decoded as recorded.
//!
//! A row whose pointer records a compressed length longer than the row (the length is
//! corrupt, the data intact) is read as SAS reads it: decoded until the row is full. A row
//! whose data cannot be decoded fails the read by default, and with `BadRows::Null` is read
//! as missing values, keeping every other row and the row count.

use polars::prelude::*;
use polars_readstat_rs::{BadRows, Sas7bdatReader};

const DATA: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/sas/data/data_pandas");

/// A compressed row's subheader pointer: where its length field is, and the row's offset in
/// the file and recorded length.
struct RowPointer {
    length_at: usize,
    data_at: usize,
    length: usize,
}

/// The compressed-row pointers (compression 4, type 1) on every page of the file.
fn compressed_row_pointers(bytes: &[u8]) -> (Vec<RowPointer>, bool) {
    let reader = Sas7bdatReader::open_bytes(bytes.to_vec()).unwrap();
    let header = reader.header();
    let is64 = matches!(reader.format(), polars_readstat_rs::Format::Bit64);
    let little = matches!(reader.endian(), polars_readstat_rs::Endian::Little);
    let (header_len, page_len) = (header.header_length, header.page_length);
    let int = if is64 { 8 } else { 4 };
    let page_bit_offset = if is64 { 32 } else { 16 };
    let read_int = |at: usize, n: usize| -> usize {
        let b = &bytes[at..at + n];
        let mut v = 0usize;
        if little {
            for &x in b.iter().rev() {
                v = (v << 8) | x as usize;
            }
        } else {
            for &x in b {
                v = (v << 8) | x as usize;
            }
        }
        v
    };
    let mut out = Vec::new();
    let mut page_start = header_len;
    while page_start + page_len <= bytes.len() {
        let count = read_int(page_start + page_bit_offset + 4, 2);
        for i in 0..count {
            let at = page_start + page_bit_offset + 8 + i * 3 * int;
            if at + 3 * int > page_start + page_len {
                break;
            }
            let (offset, length) = (read_int(at, int), read_int(at + int, int));
            let (compression, kind) = (bytes[at + 2 * int], bytes[at + 2 * int + 1]);
            if compression == 4 && kind == 1 && length > 0 {
                out.push(RowPointer { length_at: at + int, data_at: page_start + offset, length });
            }
        }
        page_start += page_len;
    }
    (out, little)
}

fn read_all_modes(bytes: &[u8], policy: BadRows) -> Vec<(&'static str, PolarsResult<DataFrame>)> {
    let mut reader = Sas7bdatReader::open_bytes(bytes.to_vec()).unwrap();
    reader.set_bad_rows(policy);
    let err = |e: polars_readstat_rs::Error| PolarsError::ComputeError(e.to_string().into());
    vec![
        ("sequential", reader.read().sequential().finish().map_err(err)),
        (
            "ordered parallel",
            reader
                .read()
                .with_n_threads(4)
                .with_chunk_size(16)
                .preserve_order(true)
                .finish()
                .map_err(err),
        ),
    ]
}

fn original(name: &str) -> (Vec<u8>, DataFrame) {
    let bytes = std::fs::read(format!("{DATA}/{name}")).unwrap();
    let df = Sas7bdatReader::open_bytes(bytes.clone())
        .unwrap()
        .read()
        .sequential()
        .finish()
        .unwrap();
    (bytes, df)
}

#[test]
fn corrupt_compressed_length_is_read_as_sas_does() {
    // RLE and RDC files
    for name in ["test2.sas7bdat", "test3.sas7bdat"] {
        let (mut bytes, expected) = original(name);
        let (pointers, little) = compressed_row_pointers(&bytes);
        assert!(pointers.len() > 2, "{name}: no compressed rows found");
        // Corrupt a row in the middle of the file the way the reported file was: a high
        // byte of its length, so it runs far past the row (and the page).
        let p = &pointers[pointers.len() / 2];
        let bad_len = p.length + 0x3000;
        let field = &mut bytes[p.length_at..p.length_at + 2];
        if little {
            field.copy_from_slice(&(bad_len as u16).to_le_bytes());
        } else {
            field.copy_from_slice(&(bad_len as u16).to_be_bytes());
        }
        for policy in [BadRows::Error, BadRows::Null] {
            for (mode, df) in read_all_modes(&bytes, policy) {
                let df = df.unwrap_or_else(|e| panic!("{name} {mode} {policy:?}: {e}"));
                assert!(df.equals_missing(&expected), "{name} {mode} {policy:?}");
            }
        }
    }
}

#[test]
fn undecodable_row_errors_by_default_and_reads_as_missing_with_null() {
    let (mut bytes, expected) = original("test2.sas7bdat");
    let (pointers, _) = compressed_row_pointers(&bytes);
    let p = &pointers[pointers.len() / 2];
    // RLE command 3 does not exist.
    bytes[p.data_at] = 0x30;

    for (mode, df) in read_all_modes(&bytes, BadRows::Error) {
        let msg = df.expect_err(mode).to_string();
        assert!(msg.contains("Invalid RLE command: 0x03"), "{mode}: {msg}");
        assert!(msg.contains("bad_rows=\"null\""), "{mode}: {msg}");
    }

    for (mode, df) in read_all_modes(&bytes, BadRows::Null) {
        let df = df.unwrap_or_else(|e| panic!("{mode}: {e}"));
        assert_eq!(df.height(), expected.height(), "{mode}");
        let differing: Vec<usize> = (0..df.height())
            .filter(|&i| !df.slice(i as i64, 1).equals_missing(&expected.slice(i as i64, 1)))
            .collect();
        assert_eq!(differing.len(), 1, "{mode}: rows differing {differing:?}");
        let row = df.slice(differing[0] as i64, 1);
        for col in row.columns() {
            assert_eq!(col.null_count(), 1, "{mode}: column {} not missing", col.name());
        }
    }
}
