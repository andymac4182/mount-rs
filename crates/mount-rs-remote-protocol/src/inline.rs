//! Optional small-file operations in v2 control envelopes. Peers use
//! these only after a drive advertises `inline_file_io`. Larger writes
//! and the remainder of longer reads still use the binary handle codec.

use crate::FrameError;
use base64::{Engine, engine::general_purpose::STANDARD};
use serde::{Deserialize, Serialize};
use std::num::NonZeroU64;

/// Leave ample space for path and envelope within a 64 KiB control.
pub const MAX_BYTES: usize = 8 * 1024;

/// EOF and successful close are both required for `Complete`. Otherwise
/// resume on the same handle at the length of the decoded prefix.
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum OpenReadResult {
    Complete(String),
    More {
        handle: NonZeroU64,
        data_base64: String,
    },
}

pub fn encode(data: &[u8]) -> Result<String, FrameError> {
    if data.len() > MAX_BYTES {
        return Err(FrameError::InvalidLength);
    }
    Ok(STANDARD.encode(data))
}

pub fn decode(data: &str) -> Result<Vec<u8>, FrameError> {
    // STANDARD requires padded quads. Size the buffer for the exact
    // payload so a whole-file writer can keep the allocation even for
    // one or two padding bytes. Leave validation to the same decoder.
    if !data.len().is_multiple_of(4) || data.len() > MAX_BYTES.div_ceil(3) * 4 {
        return Err(FrameError::InvalidLength);
    }
    let padding = if data.ends_with("==") {
        2
    } else {
        usize::from(data.ends_with('='))
    };
    let len = data.len() / 4 * 3 - padding;
    if len > MAX_BYTES {
        return Err(FrameError::InvalidLength);
    }
    let mut bytes = vec![0; len];
    let written = STANDARD
        .decode_slice(data, &mut bytes)
        .map_err(|_| FrameError::InvalidLength)?;
    if written != len {
        return Err(FrameError::InvalidLength);
    }
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn padded_inline_writes_have_exact_capacity() {
        for size in (0..=96).chain([4095, 4096, 4097, MAX_BYTES - 2, MAX_BYTES - 1, MAX_BYTES]) {
            let data = vec![0xfb; size];
            let encoded = STANDARD.encode(&data);
            let decoded = decode(&encoded).unwrap();
            assert_eq!(decoded, data);
            assert_eq!(decoded.capacity(), size);
        }
    }

    #[test]
    fn sizing_does_not_replace_standard_padding_and_suffix_checks() {
        for value in [
            "=", "==", "===", "====", "A===", "AA=A", "AA==", "AAA=", "AAAA", "AAB=", "AB==",
            "AA==AA==", "AAAA==", "AA_T", "AA==\n",
        ] {
            assert_eq!(decode(value).ok(), STANDARD.decode(value).ok(), "{value:?}");
        }
    }

    #[test]
    fn limits_cover_both_encoded_and_decoded_lengths() {
        for size in [0, 1, 2, 3, MAX_BYTES - 1, MAX_BYTES] {
            let data = vec![0xfb; size];
            assert_eq!(decode(&encode(&data).unwrap()).unwrap(), data);
        }
        for size in [MAX_BYTES + 1, MAX_BYTES + 2] {
            let data = vec![0; size];
            assert!(encode(&data).is_err());
            assert!(decode(&STANDARD.encode(data)).is_err());
        }
        for invalid in ["A", "A?==", "AA", "AAAA\n"] {
            assert!(decode(invalid).is_err());
        }
        for invalid in [
            r#"{}"#,
            r#"{"more":{"handle":0,"data_base64":""}}"#,
            r#"{"complete":"","more":{}}"#,
        ] {
            assert!(serde_json::from_str::<OpenReadResult>(invalid).is_err());
        }
    }
}
