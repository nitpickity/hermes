#![forbid(unsafe_code)]
//! Bounded compression shared by the two TCP hosts. Control bytes bypass this layer.

use std::io;

#[cfg(feature = "zstd")]
use zstd_safe::{CCtx, CParameter, DCtx, DParameter, InBuffer, OutBuffer};

// Use the same 1 MiB history limit for all chunk and publication sizes.
#[cfg(feature = "zstd")]
const WINDOW_LOG: u32 = 20;
#[cfg(feature = "zstd")]
const INPUT_BYTES: usize = 16 << 10;

#[derive(Clone, Copy, Default, PartialEq, Eq, Debug)]
pub enum Compression {
    #[default]
    Off,
    #[cfg(feature = "zstd")]
    Zstd,
}

impl Compression {
    /// Maximum bytes for one independently decodable chunk.
    pub fn bound(self, size: usize) -> io::Result<usize> {
        let bound = match self {
            Self::Off => size,
            #[cfg(feature = "zstd")]
            Self::Zstd => zstd_safe::compress_bound(size),
        };
        if bound < size || bound > isize::MAX as usize {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        Ok(bound)
    }

    /// Input staging and maximum history per reader. Reserve native codec
    /// workspace separately.
    pub fn decoder_bytes(self) -> usize {
        match self {
            Self::Off => 0,
            #[cfg(feature = "zstd")]
            Self::Zstd => INPUT_BYTES + (1 << WINDOW_LOG),
        }
    }

    pub fn encoder(self) -> io::Result<Encoder> {
        #[cfg(feature = "zstd")]
        if self == Self::Zstd {
            let mut ctx = CCtx::try_create().ok_or(io::ErrorKind::OutOfMemory)?;
            for param in [
                CParameter::CompressionLevel(1),
                CParameter::WindowLog(WINDOW_LOG),
            ] {
                ctx.set_parameter(param).map_err(codec_error)?;
            }
            return Ok(Encoder {
                ctx: Some(ctx),
                bytes: Vec::new(),
            });
        }
        Ok(Encoder::default())
    }

    pub fn decoder(self) -> io::Result<Decoder> {
        #[cfg(feature = "zstd")]
        if self == Self::Zstd {
            let mut ctx = DCtx::try_create().ok_or(io::ErrorKind::OutOfMemory)?;
            ctx.set_parameter(DParameter::WindowLogMax(WINDOW_LOG))
                .map_err(codec_error)?;
            let mut input = Vec::new();
            input.try_reserve_exact(INPUT_BYTES)?;
            input.resize(INPUT_BYTES, 0);
            return Ok(Decoder {
                state: Some(Compressed {
                    ctx,
                    input,
                    pending: 0..0,
                    flush: false,
                    incomplete: false,
                }),
            });
        }
        Ok(Decoder::default())
    }
}

#[cfg(feature = "zstd")]
fn codec_error(code: usize) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, zstd_safe::get_error_name(code))
}

#[derive(Default)]
pub struct Encoder {
    #[cfg(feature = "zstd")]
    ctx: Option<CCtx<'static>>,
    #[cfg(feature = "zstd")]
    bytes: Vec<u8>,
}

impl Encoder {
    /// Replace the first n bytes with one complete encoded frame.
    pub fn encode_in_place(&mut self, bytes: &mut [u8], n: usize) -> io::Result<usize> {
        if n > bytes.len() {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        #[cfg(feature = "zstd")]
        if self.ctx.is_some() {
            let encoded = self.encode_compressed(&bytes[..n])?;
            let dst = bytes
                .get_mut(..encoded.len())
                .ok_or(io::ErrorKind::InvalidInput)?;
            dst.copy_from_slice(encoded);
            return Ok(encoded.len());
        }
        Ok(n)
    }

    /// Finish one frame even for a single small update. Reuse scratch space.
    pub fn encode<'a>(&'a mut self, input: &'a [u8]) -> io::Result<&'a [u8]> {
        #[cfg(feature = "zstd")]
        if self.ctx.is_some() {
            return self.encode_compressed(input);
        }
        Ok(input)
    }

    #[cfg(feature = "zstd")]
    fn encode_compressed(&mut self, input: &[u8]) -> io::Result<&[u8]> {
        let ctx = self.ctx.as_mut().ok_or(io::ErrorKind::InvalidInput)?;
        self.bytes.clear();
        self.bytes
            .try_reserve_exact(Compression::Zstd.bound(input.len())?)?;
        ctx.compress2(&mut self.bytes, input).map_err(codec_error)?;
        Ok(&self.bytes)
    }
}

#[derive(Default)]
pub struct Decoder {
    #[cfg(feature = "zstd")]
    state: Option<Compressed>,
}

#[cfg(feature = "zstd")]
struct Compressed {
    ctx: DCtx<'static>,
    input: Vec<u8>,
    pending: std::ops::Range<usize>,
    flush: bool,
    incomplete: bool,
}

impl Decoder {
    /// Schedule another turn without waiting for socket readiness.
    pub fn buffered(&self) -> bool {
        #[cfg(feature = "zstd")]
        if let Some(s) = &self.state {
            return s.flush || !s.pending.is_empty();
        }
        false
    }

    /// At most one read and one decompression step. None means progress
    /// without decoded output. Some(0) means EOF at a frame boundary.
    pub fn read(
        &mut self,
        out: &mut [u8],
        read: impl FnOnce(&mut [u8]) -> io::Result<usize>,
    ) -> io::Result<Option<usize>> {
        if out.is_empty() {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        #[cfg(feature = "zstd")]
        if let Some(s) = &mut self.state {
            if s.pending.is_empty() && !s.flush {
                let n = read(&mut s.input)?;
                if n == 0 {
                    return if s.incomplete {
                        Err(io::ErrorKind::UnexpectedEof.into())
                    } else {
                        Ok(Some(0))
                    };
                }
                s.pending = 0..n;
            }
            let src = s
                .input
                .get(s.pending.clone())
                .ok_or(io::ErrorKind::InvalidData)?;
            let mut src = InBuffer::around(src);
            let mut dst = OutBuffer::around(out);
            let left = s
                .ctx
                .decompress_stream(&mut dst, &mut src)
                .map_err(codec_error)?;
            let n = dst.pos();
            if n == 0 && src.pos == 0 && !s.pending.is_empty() {
                return Err(io::ErrorKind::InvalidData.into());
            }
            s.pending.start += src.pos;
            s.incomplete = left != 0;
            // zstd may still have decoded bytes even after consuming all input.
            s.flush = s.incomplete && n == out.len();
            return Ok((n != 0).then_some(n));
        }
        read(out).map(Some)
    }
}

#[cfg(all(test, feature = "zstd"))]
mod tests {
    use super::*;
    use std::io::Read;

    #[test]
    fn concatenated_frames_across_tiny_reads_and_full_output_buffers() {
        let mut encoder = Compression::Zstd.encoder().unwrap();
        let data = vec![7; 2_000_000];
        let mut wire = encoder.encode(&data).unwrap().to_vec();
        wire.extend(encoder.encode(b"end").unwrap());
        for chunk in [1, 5, wire.len()] {
            let mut decoder = Compression::Zstd.decoder().unwrap();
            let mut input = wire.as_slice();
            let mut actual = Vec::new();
            let mut out = [0; 256];
            loop {
                match decoder
                    .read(&mut out, |buf| input.read(&mut buf[..chunk]))
                    .unwrap()
                {
                    Some(0) => break,
                    Some(n) => actual.extend_from_slice(&out[..n]),
                    None => {}
                }
            }
            assert_eq!(actual[..data.len()], data);
            assert_eq!(&actual[data.len()..], b"end");
        }
    }

    #[test]
    fn invalid_or_truncated() {
        for (mut input, kind) in [
            (&b"garbage"[..], io::ErrorKind::InvalidData),
            (&[0x28, 0xb5, 0x2f, 0xfd][..], io::ErrorKind::UnexpectedEof),
            // Unknown content size with a 2 MiB window.
            (
                &[0x28, 0xb5, 0x2f, 0xfd, 0, 88, 0, 0, 0][..],
                io::ErrorKind::InvalidData,
            ),
        ] {
            let mut decoder = Compression::Zstd.decoder().unwrap();
            let err = loop {
                match decoder.read(&mut [0; 100], |buf| input.read(buf)) {
                    Ok(None) => {}
                    Ok(other) => panic!("unexpected output {other:?}"),
                    Err(e) => break e,
                }
            };
            assert_eq!(err.kind(), kind);
        }
    }
}
