use crate::digits;
use crate::limits::locked;
use crate::protocol::quoted;
use flate2::{Decompress, FlushDecompress, Status};
use miniz_oxide::DataFormat;
use miniz_oxide::deflate::core::{CompressorOxide, TDEFLFlush, compress};
use std::cell::RefCell;
use std::ops::Deref;
use std::sync::{Arc, Mutex, OnceLock, Weak};

const WORTH_PACKING: usize = 256;
const WORTH_SHARING: usize = 4096;
const WINDOW: usize = 32 * 1024;
const WORTH_COUNTING_DIGITS: usize = 1000;
const REPEATING: u8 = 3;
const ALIKE: u8 = 2;
const MIXED: u8 = 1;
const TAIL: [u8; 4] = [0, 0, 0xff, 0xff];
const NEWLINE_BETWEEN_PARTS: [u8; 5] = [1, 0, 0xfe, 0xff, b'\n'];

thread_local! {
    static PACKER: RefCell<CompressorOxide> = RefCell::default();
    static UNPACKER: RefCell<Decompress> = RefCell::new(Decompress::new(false));
}

fn pack(text: &[u8], level: u8) -> Option<Vec<u8>> {
    PACKER.with_borrow_mut(|packer| {
        packer.reset();
        packer.set_format_and_level(DataFormat::Raw, level);
        let mut out = vec![0; text.len() + text.len() / 8 + 64];
        let (_, read, written) = compress(packer, text, &mut out, TDEFLFlush::Sync);
        let packed = out[..written].strip_suffix(&TAIL)?;
        (read == text.len() && written < out.len()).then(|| packed.to_vec())
    })
}

pub struct Line {
    text: String,
    start: usize,
    noise: OnceLock<bool>,
    packed: Mutex<Weak<Vec<u8>>>,
}

impl Line {
    pub fn new(name: &str, value: &str) -> Arc<Self> {
        let start = format!("{{\"method\":\"set\",\"name\":{},\"value\":", quoted(name));
        Arc::new(Self {
            text: [&start, value, "}"].concat(),
            start: start.len(),
            noise: OnceLock::new(),
            packed: Mutex::default(),
        })
    }

    pub fn value(&self) -> &str {
        &self.text[self.start..self.text.len() - 1]
    }

    fn digits(&self) -> &[u8] {
        let quoted = self.value().strip_prefix('"').and_then(|value| value.strip_suffix('"'));
        quoted.unwrap_or_default().as_bytes()
    }

    fn is_noise(&self) -> bool {
        let digits = self.digits();
        *self.noise.get_or_init(|| digits.len() >= WORTH_COUNTING_DIGITS && !digits::repeats_itself(digits))
    }

    fn pack(&self) -> Option<Vec<u8>> {
        let text = self.text.as_bytes();
        let digits = self.digits();
        let counted = self.is_noise().then(|| {
            let (before, rest) = text.split_at(text.len() - 2 - digits.len());
            digits::pack(before, digits, &rest[digits.len()..])
        });
        counted.flatten().or_else(|| pack(text, REPEATING))
    }

    fn packed(&self) -> Option<Arc<Vec<u8>>> {
        let mut shared = locked(&self.packed);
        if let Some(packed) = shared.upgrade() {
            return Some(packed);
        }
        let packed = Arc::new(self.pack()?);
        *shared = Arc::downgrade(&packed);
        Some(packed)
    }
}

impl Deref for Line {
    type Target = str;

    fn deref(&self) -> &str {
        &self.text
    }
}

pub struct Packed {
    parts: Vec<Arc<Vec<u8>>>,
    length: usize,
}

impl Packed {
    fn new(lines: &[Arc<Line>]) -> Option<Self> {
        let are_alike = noise_repeats(lines);
        let level = if are_alike { ALIKE } else { MIXED };
        let is_large = |line: &Line| {
            if line.is_noise() { !are_alike || line.len() >= WINDOW } else { line.len() >= WORTH_SHARING }
        };
        let parts = lines.chunk_by(|first, second| !is_large(first) && !is_large(second)).map(|group| match group {
            [line] if is_large(line) => line.packed(),
            [line] if line.len() < WORTH_PACKING => Some(Arc::new(digits::stored(line.as_bytes()))),
            _ => pack(joined(group).as_bytes(), level).map(Arc::new),
        });
        let parts = parts.collect::<Option<Vec<_>>>()?;
        let length = length(parts.iter().map(|part| part.len()), NEWLINE_BETWEEN_PARTS.len());
        Some(Self { parts, length })
    }

    pub fn length(&self) -> usize {
        self.length
    }

    pub fn pieces(&self) -> impl Iterator<Item = &[u8]> {
        separated(self.parts.iter().map(|part| &part[..]), &NEWLINE_BETWEEN_PARTS)
    }
}

fn noise_repeats(lines: &[Arc<Line>]) -> bool {
    let noise: Vec<_> = lines.iter().filter(|line| line.is_noise()).map(|line| line.digits()).collect();
    let share = digits::SAMPLE / noise.len().max(1);
    let middles = noise.iter().map(|digits| &digits[digits.len() / 2..]).map(|half| &half[..share.min(half.len())]);
    noise.len() > 1 && digits::repeats_itself(&middles.collect::<Vec<_>>().concat())
}

fn joined(lines: &[Arc<Line>]) -> String {
    lines.iter().map(|line| &***line).collect::<Vec<_>>().join("\n")
}

fn length(lengths: impl Iterator<Item = usize>, separator: usize) -> usize {
    lengths.map(|length| length + separator).sum::<usize>().saturating_sub(separator)
}

fn separated<'a>(pieces: impl Iterator<Item = &'a [u8]>, separator: &'static [u8]) -> impl Iterator<Item = &'a [u8]> {
    pieces.enumerate().flat_map(move |(at, piece)| [if at == 0 { &[] } else { separator }, piece])
}

pub struct Frame {
    lines: Vec<Arc<Line>>,
    length: usize,
    packed: OnceLock<Option<Packed>>,
}

impl Frame {
    pub fn new(lines: Vec<Arc<Line>>) -> Self {
        let length = length(lines.iter().map(|line| line.len()), 1);
        Self { lines, length, packed: OnceLock::new() }
    }

    pub fn length(&self) -> usize {
        self.length
    }

    pub fn pieces(&self) -> impl Iterator<Item = &[u8]> {
        separated(self.lines.iter().map(|line| line.as_bytes()), b"\n")
    }

    pub fn text(&self) -> String {
        joined(&self.lines)
    }

    pub fn packed(&self) -> Option<&Packed> {
        let pack = || Packed::new(&self.lines).filter(|packed| packed.length < self.length);
        self.packed.get_or_init(|| (self.length >= WORTH_PACKING).then(pack).flatten()).as_ref()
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

    fn digits(count: usize, repeating: bool) -> String {
        let mut random = 7u64;
        let mut next = || {
            random = random.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
            char::from(b'0' + ((random >> 33) % 10) as u8)
        };
        if repeating {
            "0123401567".repeat(count.div_ceil(10))[..count].into()
        } else {
            (0..count).map(|_| next()).collect()
        }
    }

    fn check(lines: Vec<Arc<Line>>) -> usize {
        let frame = Frame::new(lines);
        let text = frame.text();
        assert_eq!(text.len(), frame.length());
        assert_eq!(frame.pieces().collect::<Vec<_>>().concat(), text.as_bytes());
        let Some(packed) = frame.packed() else {
            assert!(text.len() < WORTH_PACKING);
            return text.len();
        };
        let bytes = packed.pieces().collect::<Vec<_>>().concat();
        assert_eq!(bytes.len(), packed.length());
        assert_eq!(unpack(&bytes, text.len()).unwrap(), text.as_bytes());
        assert_eq!(unpack(&bytes, text.len() - 1), Err(UnpackError::TooBig));
        bytes.len()
    }

    #[test]
    fn packed_frames_unpack_to_the_same_text() {
        for repeating in [false, true] {
            for size in [1, 40, 999, 1_001, 5_000, 70_000, 100_000] {
                for count in [1, 3, 40] {
                    let line = |at: usize| Line::new(&format!("☁ {at}"), &format!("\"-.{}\"", digits(size, repeating)));
                    check((0..count).map(line).collect());
                }
            }
        }
        let sizes = [5, 20, 3_000, 9, 600, 100_000, 100_000, 1, 1, 511];
        check(sizes.iter().map(|size| Line::new("☁ mixed", &digits(*size, false))).collect());
    }

    #[test]
    fn values_that_cannot_be_counted_as_digits_are_still_packed() {
        check(vec![Line::new("☁ a", &"1e5\u{fffd}x9".repeat(400))]);
        check(vec![Line::new("☁ a", &"\"".repeat(4000))]);
        check(vec![Line::new(&format!("☁ {}", "\"\\é".repeat(400)), "1")]);
    }

    #[test]
    fn both_kinds_of_values_become_much_smaller() {
        let size = |repeating| check(vec![Line::new("☁ a", &format!("\"{}\"", digits(10_000, repeating)))]);
        assert!(size(false) < 4_600);
        assert!(size(true) < 400);
    }

    #[test]
    fn values_that_are_alike_are_packed_together() {
        let noise = digits(2_000, false);
        let line = |at: usize| Line::new(&format!("☁ {at}"), &format!("\"{at}{noise}\""));
        assert!(check((0..40).map(line).collect()) < 6_000);
        let own_start = |at: usize| {
            let start = &digits(at * 100 + 100, false)[at * 100..];
            Line::new(&format!("☁ {at}"), &format!("\"{start}{noise}\""))
        };
        assert!(check((0..60).map(own_start).collect()) < 20_000);
        let sparse = |at: usize| Line::new(&format!("☁ {at}"), &format!("\"{}\"", "0".repeat(520)));
        assert!(check((0..100).map(sparse).collect()) < 1_500);
    }

    #[test]
    fn a_large_value_is_packed_once_for_everyone_and_then_forgotten() {
        let line = Line::new("☁ a", &format!("\"{}\"", digits(10_000, false)));
        let small = Line::new("☁ b", "1");
        let frames = [vec![line.clone()], vec![small.clone(), line.clone()], vec![line.clone(), small]].map(Frame::new);
        let first = line.packed().unwrap();
        for frame in &frames {
            assert!(frame.packed().unwrap().parts.iter().any(|part| Arc::ptr_eq(part, &first)));
        }
        drop((frames, first));
        assert!(locked(&line.packed).upgrade().is_none());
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
