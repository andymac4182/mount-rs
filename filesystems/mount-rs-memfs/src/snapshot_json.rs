//! Version 1 snapshots store file contents as compact JSON integer arrays.
//! Keep that representation, but format the bytes in groups instead of
//! sending a number and a separator through Serde for each byte.

use super::Snapshot;
use serde::{Serialize, Serializer};
use std::io;

pub(super) fn encode(snapshot: &Snapshot) -> serde_json::Result<Vec<u8>> {
    let mut output = Vec::with_capacity(128);
    snapshot.serialize(&mut serde_json::Serializer::with_formatter(
        &mut output,
        SnapshotFormat,
    ))?;
    Ok(output)
}

pub(super) fn bytes<S: Serializer>(data: &[u8], serializer: S) -> Result<S::Ok, S::Error> {
    serializer.serialize_bytes(data)
}

// Decimal digits followed by a comma. Only the first `len` bytes are
// emitted. Fixed-width copies let the next number overwrite the padding.
const NUMBERS: [([u8; 4], usize); 256] = {
    let mut table = [([0; 4], 0); 256];
    let mut i = 0;
    while i < table.len() {
        let n = i as u8;
        let ones = b'0' + n % 10;
        let tens = b'0' + n / 10 % 10;
        let hundreds = b'0' + n / 100;
        table[i] = match n {
            0..=9 => ([ones, b',', 0, 0], 2),
            10..=99 => ([tens, ones, b',', 0], 3),
            _ => ([hundreds, tens, ones, b','], 4),
        };
        i += 1;
    }
    table
};

struct SnapshotFormat;

impl serde_json::ser::Formatter for SnapshotFormat {
    fn write_byte_array<W: ?Sized + io::Write>(
        &mut self,
        writer: &mut W,
        bytes: &[u8],
    ) -> io::Result<()> {
        writer.write_all(b"[")?;
        if let Some((&last, preceding)) = bytes.split_last() {
            let mut buffer = [0; 256];
            for group in preceding.chunks(buffer.len() / 4) {
                let mut used = 0;
                for &byte in group {
                    let (digits, len) = NUMBERS[byte as usize];
                    buffer[used..used + 4].copy_from_slice(&digits);
                    used += len;
                }
                writer.write_all(&buffer[..used])?;
            }
            self.write_u8(writer, last)?;
        }
        writer.write_all(b"]")
    }
}

#[test]
fn version_one_arrays_match_vec_encoding_at_every_group_boundary() {
    let mut snapshot: Snapshot =
        serde_json::from_slice(&super::MemoryFs::empty().snapshot_bytes().unwrap()).unwrap();
    for length in [0, 1, 2, 63, 64, 65, 66, 127, 128, 129, 255, 256, 257, 4096] {
        for byte in [None, Some(0), Some(255)] {
            let data: Vec<u8> = (0..length).map(|i| byte.unwrap_or(i as u8)).collect();
            snapshot.nodes[0].data = super::FileData::shared(data.clone());
            let encoded = encode(&snapshot).unwrap();
            assert_eq!(encoded, serde_json::to_vec(&snapshot).unwrap());
            let parsed: Snapshot = serde_json::from_slice(&encoded).unwrap();
            assert_eq!(parsed.nodes[0].data.bytes, data);
        }
    }
}
