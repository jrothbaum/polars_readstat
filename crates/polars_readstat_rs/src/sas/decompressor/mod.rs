// Decompressor module
mod rdc;
mod rle;

pub use rdc::RdcDecompressor;
pub use rle::RleDecompressor;

use crate::error::Result;
use crate::types::Compression;

pub enum Decompressor {
    None,
    Rle(RleDecompressor),
    Rdc(RdcDecompressor),
}

impl Decompressor {
    pub fn new(compression: Compression) -> Self {
        match compression {
            Compression::None => Self::None,
            Compression::Rle => Self::Rle(RleDecompressor::new()),
            Compression::Rdc => Self::Rdc(RdcDecompressor::new()),
        }
    }

    /// Decompress into a pre-allocated buffer, avoiding allocation. Bytes past the decoded
    /// data are zero. Returns the number of bytes decoded (at most `output.len()`).
    pub fn decompress_into(&mut self, input: &[u8], output: &mut [u8]) -> Result<usize> {
        match self {
            Self::None => {
                let n = input.len().min(output.len());
                output[..n].copy_from_slice(&input[..n]);
                for b in &mut output[n..] {
                    *b = 0;
                }
                Ok(n)
            }
            Self::Rle(d) => d.decompress_into(input, output),
            Self::Rdc(d) => d.decompress_into(input, output),
        }
    }
}
