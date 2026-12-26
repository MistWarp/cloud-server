use axum::body::Bytes;
use flate2::{Compress, Compression, Decompress, FlushCompress, FlushDecompress, Status};
use std::cell::RefCell;
use std::sync::{Arc, OnceLock};

const WORTH_PACKING: usize = 256;
const TAIL: [u8; 4] = [0, 0, 0xff, 0xff];

thread_local! {
    static PACKER: RefCell<Compress> = RefCell::new(Compress::new(Compression::fast(), false));
    static UNPACKER: RefCell<Decompress> = RefCell::new(Decompress::new(false));
}

pub struct Frame {
    lines: Vec<Arc<str>>,
    length: usize,
    packed: OnceLock<Option<Bytes>>,
}

impl Frame {
    pub fn new(lines: Vec<Arc<str>>) -> Self {
        let length = lines.iter().map(|line| line.len() + 1).sum::<usize>().saturating_sub(1);
        Self { lines, length, packed: OnceLock::new() }
    }

    pub fn length(&self) -> usize {
        self.length
    }

    pub fn pieces(&self) -> impl Iterator<Item = &[u8]> {
        self.lines.iter().enumerate().flat_map(|(at, line)| {
            let separator: &[u8] = if at == 0 { b"" } else { b"\n" };
            [separator, line.as_bytes()]
        })
    }

    pub fn text(&self) -> String {
        self.lines.join("\n")
    }

    pub fn packed(&self) -> Option<&Bytes> {
        self.packed.get_or_init(|| (self.length >= WORTH_PACKING).then(|| self.pack()).flatten()).as_ref()
    }

    fn pack(&self) -> Option<Bytes> {
        PACKER.with_borrow_mut(|packer| {
            packer.reset();
            let mut out = Vec::with_capacity(self.length / 3 + 64);
            for piece in self.pieces() {
                let start = packer.total_in();
                while ((packer.total_in() - start) as usize) < piece.len() {
                    let done = (packer.total_in() - start) as usize;
                    out.reserve(256);
                    packer.compress_vec(&piece[done..], &mut out, FlushCompress::None).ok()?;
                }
            }
            loop {
                out.reserve(256);
                packer.compress_vec(&[], &mut out, FlushCompress::Sync).ok()?;
                if out.len() < out.capacity() {
                    break;
                }
            }
            out.truncate(out.strip_suffix(&TAIL)?.len());
            out.shrink_to_fit();
            (out.len() < self.length).then(|| out.into())
        })
    }
}

#[derive(Debug, PartialEq)]
pub enum UnpackError {
    TooBig,
    Damaged,
}

pub fn unpack(packed: &[u8], limit: usize) -> Result<Vec<u8>, UnpackError> {
    UNPACKER.with_borrow_mut(|unpacker| {
        unpacker.reset(false);
        let mut out = Vec::with_capacity((packed.len() * 3).max(256).min(limit + 1));
        for part in [packed, &TAIL] {
            let start = unpacker.total_in();
            loop {
                let done = (unpacker.total_in() - start) as usize;
                if out.len() == out.capacity() {
                    out.reserve_exact(out.len().max(256).min(limit + 1 - out.len()));
                }
                let before = out.len();
                let status = unpacker.decompress_vec(&part[done..], &mut out, FlushDecompress::Sync);
                if out.len() > limit {
                    return Err(UnpackError::TooBig);
                }
                let read = (unpacker.total_in() - start) as usize;
                match status {
                    Ok(Status::StreamEnd) => return Ok(out),
                    Ok(_) if read == part.len() && out.len() < out.capacity() => break,
                    Ok(_) if read > done || out.len() > before || out.len() == out.capacity() => {}
                    _ => return Err(UnpackError::Damaged),
                }
            }
        }
        Ok(out)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn packed_frames_unpack_to_the_same_text() {
        for size in [1, 40, 5_000, 70_000] {
            for count in [1, 3, 40] {
                let line = |at: usize| Arc::from(format!("{at}{}", "123☁4567".repeat(size / 10)).as_str());
                let frame = Frame::new((0..count).map(line).collect());
                let text = frame.text();
                assert_eq!(text.len(), frame.length());
                assert_eq!(frame.pieces().collect::<Vec<_>>().concat(), text.as_bytes());
                match frame.packed() {
                    Some(packed) => {
                        assert_eq!(unpack(packed, text.len()).unwrap(), text.as_bytes());
                        assert_eq!(unpack(packed, text.len() - 1), Err(UnpackError::TooBig));
                    }
                    None => assert!(text.len() < WORTH_PACKING),
                }
            }
        }
    }

    #[test]
    fn noise_is_not_unpacked() {
        assert_eq!(unpack(&[], 100), Ok(vec![]));
        assert_eq!(unpack(&[0xff; 40], 100), Err(UnpackError::Damaged));
        let mut random = 7u64;
        for _ in 0..20_000 {
            random = random.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
            let bytes = (random ^ (random >> 29)).to_le_bytes();
            let _ = unpack(&bytes[..(random >> 60) as usize % 9], 1000);
        }
    }
}
