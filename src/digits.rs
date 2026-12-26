pub const SAMPLE: usize = 2048;
const WINDOW: usize = 6;
const SLOTS: usize = 4096;
const END: usize = 13;
const SYMBOLS: usize = END + 1;
const FIRST: u8 = b'-';

struct Bits {
    out: Vec<u8>,
    pending: u64,
    count: u32,
}

impl Bits {
    fn put(&mut self, bits: u32, count: u32) {
        self.pending |= u64::from(bits) << self.count;
        self.count += count;
        while self.count >= 8 {
            self.out.push(self.pending as u8);
            self.pending >>= 8;
            self.count -= 8;
        }
    }

    fn align(&mut self) {
        if self.count > 0 {
            self.put(0, 8 - self.count);
        }
    }
}

pub fn repeats_itself(text: &[u8]) -> bool {
    let start = (text.len() / 2).min(text.len().saturating_sub(SAMPLE));
    let sample = &text[start..][..SAMPLE.min(text.len())];
    let mut seen = [0u32; SLOTS];
    let mut windows = 0;
    let mut repeated = 0;
    let mut key = 0u32;
    for (at, byte) in sample.iter().enumerate() {
        key = (key << 5 | u32::from(byte & 15)) & ((1 << (5 * WINDOW)) - 1);
        if at + 1 < WINDOW {
            continue;
        }
        let slot = &mut seen[(key.wrapping_mul(0x9e37_79b1) >> 20) as usize];
        repeated += usize::from(*slot == key + 1);
        windows += 1;
        *slot = key + 1;
    }
    repeated * 3 > windows
}

fn lengths(counts: [usize; SYMBOLS]) -> [u32; SYMBOLS] {
    let mut lengths = [0; SYMBOLS];
    let mut trees: Vec<(usize, u16)> =
        counts.iter().enumerate().filter(|(_, count)| **count > 0).map(|(at, count)| (*count, 1 << at)).collect();
    while trees.len() > 1 {
        trees.sort_unstable_by(|first, second| second.cmp(first));
        let (Some(first), Some(second)) = (trees.pop(), trees.pop()) else { break };
        let members = first.1 | second.1;
        lengths.iter_mut().enumerate().filter(|(at, _)| members >> at & 1 == 1).for_each(|(_, length)| *length += 1);
        trees.push((first.0 + second.0, members));
    }
    lengths
}

fn codes(lengths: [u32; SYMBOLS]) -> [u32; SYMBOLS] {
    let mut codes = [0; SYMBOLS];
    let mut next = 0u32;
    for length in 1..=SYMBOLS as u32 {
        next <<= 1;
        for (code, _) in codes.iter_mut().zip(lengths).filter(|(_, own)| *own == length) {
            *code = next.reverse_bits() >> (32 - length);
            next += 1;
        }
    }
    codes
}

fn put_lengths(bits: &mut Bits, lengths: [u32; SYMBOLS]) {
    const ORDER: [u32; 19] = [16, 17, 18, 0, 8, 7, 9, 6, 10, 5, 11, 4, 12, 3, 13, 2, 14, 1, 15];
    let used = |symbol: u32| symbol <= 13 || symbol >= 17;
    let rank = |symbol: u32| (0..symbol).filter(|other| used(*other)).count() as u32;
    let put = |bits: &mut Bits, symbol: u32| bits.put(rank(symbol).reverse_bits() >> 28, 4);
    let skip = |bits: &mut Bits, count: u32| {
        put(bits, 18);
        bits.put(count - 11, 7);
    };
    bits.put(0b100, 3);
    bits.put(0, 5);
    bits.put(0, 5);
    bits.put(17 - 4 + 1, 4);
    for symbol in &ORDER[..18] {
        bits.put(if used(*symbol) { 4 } else { 0 }, 3);
    }
    skip(bits, u32::from(FIRST));
    lengths[..END].iter().for_each(|length| put(bits, *length));
    skip(bits, 138);
    skip(bits, 256 - u32::from(FIRST) - END as u32 - 138);
    put(bits, lengths[END]);
    put(bits, 0);
}

fn put_stored(bits: &mut Bits, text: &[u8]) {
    for part in text.chunks(usize::from(u16::MAX)) {
        bits.put(0, 3);
        bits.align();
        let length = part.len() as u16;
        bits.out.extend(length.to_le_bytes());
        bits.out.extend((!length).to_le_bytes());
        bits.out.extend(part);
    }
}

pub fn stored(text: &[u8]) -> Vec<u8> {
    let mut bits = Bits { out: Vec::with_capacity(text.len() + 8), pending: 0, count: 0 };
    put_stored(&mut bits, text);
    bits.put(0, 3);
    bits.align();
    bits.out
}

pub fn pack(before: &[u8], digits: &[u8], after: &[u8]) -> Option<Vec<u8>> {
    let mut seen = [[0u32; 256]; 4];
    let (groups, rest) = digits.as_chunks::<4>();
    for group in groups {
        seen.iter_mut().zip(group).for_each(|(seen, byte)| seen[usize::from(*byte)] += 1);
    }
    rest.iter().for_each(|byte| seen[0][usize::from(*byte)] += 1);
    let mut counts: [usize; SYMBOLS] =
        std::array::from_fn(|at| seen.iter().map(|seen| seen[usize::from(FIRST) + at] as usize).sum());
    counts[END] = 1;
    if digits.is_empty() || counts.iter().sum::<usize>() != digits.len() + 1 {
        return None;
    }
    let lengths = lengths(counts);
    let codes = codes(lengths);
    let size = counts.iter().zip(lengths).map(|(count, length)| count * length as usize).sum::<usize>() / 8;
    let mut bits = Bits { out: Vec::with_capacity(before.len() + size + 256), pending: 0, count: 0 };
    put_stored(&mut bits, before);
    put_lengths(&mut bits, lengths);
    put_digits(&mut bits, digits, codes, lengths, size);
    bits.put(codes[END], lengths[END]);
    put_stored(&mut bits, after);
    bits.put(0, 3);
    bits.align();
    Some(bits.out)
}

fn put_digits(bits: &mut Bits, digits: &[u8], codes: [u32; SYMBOLS], lengths: [u32; SYMBOLS], size: usize) {
    let pairs: [(u32, u32); 256] = std::array::from_fn(|at| {
        let (first, second) = (at % 16, at / 16);
        if first.max(second) < END {
            (codes[first] | codes[second] << lengths[first], lengths[first] + lengths[second])
        } else {
            (0, 0)
        }
    });
    let pair = |first: u8, second: u8| pairs[usize::from((first - FIRST) & 15 | (second - FIRST) << 4)];
    let (groups, rest) = digits.as_chunks::<4>();
    let mut at = bits.out.len();
    bits.out.resize(at + size + 16, 0);
    for [first, second, third, fourth] in groups {
        for (code, length) in [pair(*first, *second), pair(*third, *fourth)] {
            bits.pending |= u64::from(code) << bits.count;
            bits.count += length;
        }
        bits.out[at..at + 8].copy_from_slice(&bits.pending.to_le_bytes());
        let whole = bits.count / 8;
        at += whole as usize;
        bits.pending = bits.pending.checked_shr(whole * 8).unwrap_or(0);
        bits.count %= 8;
    }
    bits.out.truncate(at);
    for byte in rest {
        let symbol = usize::from(byte - FIRST);
        bits.put(codes[symbol], lengths[symbol]);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::frame::unpack;

    fn check(digits: &str) {
        let packed = pack(b"before", digits.as_bytes(), b"after").unwrap();
        assert_eq!(unpack(&packed, 200_000).unwrap(), format!("before{digits}after").as_bytes());
    }

    #[test]
    fn every_mix_of_digits_unpacks_to_itself() {
        for digits in ["0", "-", "-.5", "11", "0123456789", "-0.1234567899"] {
            check(digits);
            check(&digits.repeat(500));
        }
        let mut uneven = String::new();
        let (mut last, mut count) = (1, 1);
        for digit in "0123456789.-".chars() {
            uneven.extend(std::iter::repeat_n(digit, count));
            (last, count) = (count, last + count);
        }
        check(&uneven);
        let mut random = 5u64;
        for length in 1..600 {
            let digits = (0..length).map(|_| {
                random = random.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
                char::from(b'0' + ((random >> 33) % (length % 10 + 1)) as u8)
            });
            check(&digits.collect::<String>());
        }
    }

    #[test]
    fn anything_but_digits_is_left_to_the_general_packer() {
        for text in ["", "1,2", "1:", "1e5", "\u{1f600}", "+1"] {
            assert_eq!(pack(b"", text.as_bytes(), b""), None, "{text}");
        }
    }

    #[test]
    fn repetition_is_told_apart_from_noise() {
        let noise: String = (0..3000u64).map(|at| (at * at * 7919 + at / 3).to_string()).collect();
        assert!(!repeats_itself(noise.as_bytes()));
        assert!(repeats_itself("0010203".repeat(500).as_bytes()));
        for short in ["", "1", "12345", "123456"] {
            assert!(!repeats_itself(short.as_bytes()));
        }
    }
}
