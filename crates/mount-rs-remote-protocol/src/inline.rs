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
    // Check before allocating. Different decoded lengths can have the same
    // padded length, so also enforce the exact limit after decoding.
    if data.len() > MAX_BYTES.div_ceil(3) * 4 {
        return Err(FrameError::InvalidLength);
    }
    let bytes = STANDARD
        .decode(data)
        .map_err(|_| FrameError::InvalidLength)?;
    if bytes.len() > MAX_BYTES {
        return Err(FrameError::InvalidLength);
    }
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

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
