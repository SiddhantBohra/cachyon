//! XXH3, 128 bits: the hash Redis gives an `IDMPAUTO` message its ID with.
//!
//! Only what that needs is here: the unseeded hash with the default secret,
//! of an input of eight bytes or more (the shortest thing hashed is an empty
//! field's eight-byte length). The values are checked against the ones
//! Redis 8.12.2 itself computes, at every length class the algorithm has.

const PRIME32_1: u64 = 0x9E37_79B1;
const PRIME32_2: u64 = 0x85EB_CA77;
const PRIME32_3: u64 = 0xC2B2_AE3D;
const PRIME64_1: u64 = 0x9E37_79B1_85EB_CA87;
const PRIME64_2: u64 = 0xC2B2_AE3D_27D4_EB4F;
const PRIME64_3: u64 = 0x1656_67B1_9E37_79F9;
const PRIME64_4: u64 = 0x85EB_CA77_C2B2_AE63;
const PRIME64_5: u64 = 0x27D4_EB2F_1656_67C5;
const PRIME_MX1: u64 = 0x1656_6791_9E37_79F9;
const PRIME_MX2: u64 = 0x9FB2_1C65_1E98_DF25;

/// The default secret.
const SECRET: [u8; 192] = [
    0xb8, 0xfe, 0x6c, 0x39, 0x23, 0xa4, 0x4b, 0xbe, 0x7c, 0x01, 0x81, 0x2c, 0xf7, 0x21, 0xad, 0x1c,
    0xde, 0xd4, 0x6d, 0xe9, 0x83, 0x90, 0x97, 0xdb, 0x72, 0x40, 0xa4, 0xa4, 0xb7, 0xb3, 0x67, 0x1f,
    0xcb, 0x79, 0xe6, 0x4e, 0xcc, 0xc0, 0xe5, 0x78, 0x82, 0x5a, 0xd0, 0x7d, 0xcc, 0xff, 0x72, 0x21,
    0xb8, 0x08, 0x46, 0x74, 0xf7, 0x43, 0x24, 0x8e, 0xe0, 0x35, 0x90, 0xe6, 0x81, 0x3a, 0x26, 0x4c,
    0x3c, 0x28, 0x52, 0xbb, 0x91, 0xc3, 0x00, 0xcb, 0x88, 0xd0, 0x65, 0x8b, 0x1b, 0x53, 0x2e, 0xa3,
    0x71, 0x64, 0x48, 0x97, 0xa2, 0x0d, 0xf9, 0x4e, 0x38, 0x19, 0xef, 0x46, 0xa9, 0xde, 0xac, 0xd8,
    0xa8, 0xfa, 0x76, 0x3f, 0xe3, 0x9c, 0x34, 0x3f, 0xf9, 0xdc, 0xbb, 0xc7, 0xc7, 0x0b, 0x4f, 0x1d,
    0x8a, 0x51, 0xe0, 0x4b, 0xcd, 0xb4, 0x59, 0x31, 0xc8, 0x9f, 0x7e, 0xc9, 0xd9, 0x78, 0x73, 0x64,
    0xea, 0xc5, 0xac, 0x83, 0x34, 0xd3, 0xeb, 0xc3, 0xc5, 0x81, 0xa0, 0xff, 0xfa, 0x13, 0x63, 0xeb,
    0x17, 0x0d, 0xdd, 0x51, 0xb7, 0xf0, 0xda, 0x49, 0xd3, 0x16, 0x55, 0x26, 0x29, 0xd4, 0x68, 0x9e,
    0x2b, 0x16, 0xbe, 0x58, 0x7d, 0x47, 0xa1, 0xfc, 0x8f, 0xf8, 0xb8, 0xd1, 0x7a, 0xd0, 0x31, 0xce,
    0x45, 0xcb, 0x3a, 0x8f, 0x95, 0x16, 0x04, 0x28, 0xaf, 0xd7, 0xfb, 0xca, 0xbb, 0x4b, 0x40, 0x7e,
];

/// Bytes a stripe of a long input takes.
const STRIPE: usize = 64;
/// Stripes between two scrambles of the accumulators.
const STRIPES_PER_BLOCK: usize = (SECRET.len() - STRIPE) / 8;

fn read64(bytes: &[u8], at: usize) -> u64 {
    let mut word = [0; 8];
    word.copy_from_slice(&bytes[at..at + 8]);
    u64::from_le_bytes(word)
}

fn read32(bytes: &[u8], at: usize) -> u64 {
    let mut word = [0; 4];
    word.copy_from_slice(&bytes[at..at + 4]);
    u64::from(u32::from_le_bytes(word))
}

fn secret64(at: usize) -> u64 {
    read64(&SECRET, at)
}

fn avalanche(mut hash: u64) -> u64 {
    hash ^= hash >> 37;
    hash = hash.wrapping_mul(PRIME_MX1);
    hash ^ (hash >> 32)
}

/// The two halves of a 128-bit product, folded together.
fn fold(a: u64, b: u64) -> u64 {
    let product = u128::from(a) * u128::from(b);
    product as u64 ^ (product >> 64) as u64
}

fn mix16(input: &[u8], at: usize, secret: usize) -> u64 {
    fold(read64(input, at) ^ secret64(secret), read64(input, at + 8) ^ secret64(secret + 8))
}

fn mix32(acc: (u64, u64), input: &[u8], first: usize, second: usize, secret: usize) -> (u64, u64) {
    let (mut low, mut high) = acc;
    low = low.wrapping_add(mix16(input, first, secret));
    low ^= read64(input, second).wrapping_add(read64(input, second + 8));
    high = high.wrapping_add(mix16(input, second, secret + 16));
    high ^= read64(input, first).wrapping_add(read64(input, first + 8));
    (low, high)
}

/// How the hash of an input of 17 to 240 bytes ends.
fn finish_mid(acc: (u64, u64), len: u64) -> (u64, u64) {
    let low = acc.0.wrapping_add(acc.1);
    let high = acc
        .0
        .wrapping_mul(PRIME64_1)
        .wrapping_add(acc.1.wrapping_mul(PRIME64_4))
        .wrapping_add(len.wrapping_mul(PRIME64_2));
    (avalanche(low), 0u64.wrapping_sub(avalanche(high)))
}

fn accumulate(acc: &mut [u64; 8], input: &[u8], at: usize, secret: usize) {
    for lane in 0..8 {
        let value = read64(input, at + 8 * lane);
        let keyed = value ^ secret64(secret + 8 * lane);
        acc[lane ^ 1] = acc[lane ^ 1].wrapping_add(value);
        acc[lane] = acc[lane].wrapping_add((keyed & 0xffff_ffff).wrapping_mul(keyed >> 32));
    }
}

fn merge(acc: &[u64; 8], secret: usize, start: u64) -> u64 {
    let mut result = start;
    for pair in 0..4 {
        result = result.wrapping_add(fold(
            acc[2 * pair] ^ secret64(secret + 16 * pair),
            acc[2 * pair + 1] ^ secret64(secret + 16 * pair + 8),
        ));
    }
    avalanche(result)
}

/// The hash of `input`, as its (low, high) halves. `input` must be at least
/// eight bytes long.
pub fn hash128(input: &[u8]) -> (u64, u64) {
    let len = input.len();
    let length = len as u64;
    assert!(len >= 8, "XXH3 of fewer than eight bytes is not implemented");
    if len == 8 {
        let value = read32(input, 0) | read32(input, 4) << 32;
        let keyed = value ^ secret64(16) ^ secret64(24);
        let product = u128::from(keyed) * u128::from(PRIME64_1.wrapping_add(length << 2));
        let (mut low, mut high) = (product as u64, (product >> 64) as u64);
        high = high.wrapping_add(low << 1);
        low ^= high >> 3;
        low ^= low >> 35;
        low = low.wrapping_mul(PRIME_MX2);
        low ^= low >> 28;
        return (low, avalanche(high));
    }
    if len <= 16 {
        let flip_low = secret64(32) ^ secret64(40);
        let flip_high = secret64(48) ^ secret64(56);
        let first = read64(input, 0);
        let mut last = read64(input, len - 8);
        let product = u128::from(first ^ last ^ flip_low) * u128::from(PRIME64_1);
        let (mut low, mut high) = (product as u64, (product >> 64) as u64);
        low = low.wrapping_add((length - 1) << 54);
        last ^= flip_high;
        high = high
            .wrapping_add(last)
            .wrapping_add((last & 0xffff_ffff).wrapping_mul(PRIME32_2 - 1));
        low ^= high.swap_bytes();
        let product = u128::from(low) * u128::from(PRIME64_2);
        let end_low = product as u64;
        let end_high = ((product >> 64) as u64).wrapping_add(high.wrapping_mul(PRIME64_2));
        return (avalanche(end_low), avalanche(end_high));
    }
    if len <= 128 {
        let mut acc = (length.wrapping_mul(PRIME64_1), 0);
        if len > 32 {
            if len > 64 {
                if len > 96 {
                    acc = mix32(acc, input, 48, len - 64, 96);
                }
                acc = mix32(acc, input, 32, len - 48, 64);
            }
            acc = mix32(acc, input, 16, len - 32, 32);
        }
        acc = mix32(acc, input, 0, len - 16, 0);
        return finish_mid(acc, length);
    }
    if len <= 240 {
        let mut acc = (length.wrapping_mul(PRIME64_1), 0);
        for at in (32..160).step_by(32) {
            acc = mix32(acc, input, at - 32, at - 16, at - 32);
        }
        acc = (avalanche(acc.0), avalanche(acc.1));
        for at in (160..=len).step_by(32) {
            acc = mix32(acc, input, at - 32, at - 16, 3 + at - 160);
        }
        acc = mix32(acc, input, len - 16, len - 32, 136 - 17 - 16);
        return finish_mid(acc, length);
    }

    let mut acc = [
        PRIME32_3, PRIME64_1, PRIME64_2, PRIME64_3, PRIME64_4, PRIME32_2, PRIME64_5, PRIME32_1,
    ];
    let block = STRIPE * STRIPES_PER_BLOCK;
    let blocks = (len - 1) / block;
    for index in 0..blocks {
        for stripe in 0..STRIPES_PER_BLOCK {
            accumulate(&mut acc, input, index * block + stripe * STRIPE, stripe * 8);
        }
        for (lane, value) in acc.iter_mut().enumerate() {
            *value ^= *value >> 47;
            *value ^= secret64(SECRET.len() - STRIPE + 8 * lane);
            *value = value.wrapping_mul(PRIME32_1);
        }
    }
    let stripes = (len - 1 - block * blocks) / STRIPE;
    for stripe in 0..stripes {
        accumulate(&mut acc, input, blocks * block + stripe * STRIPE, stripe * 8);
    }
    accumulate(&mut acc, input, len - STRIPE, SECRET.len() - STRIPE - 7);
    (
        merge(&acc, 11, length.wrapping_mul(PRIME64_1)),
        merge(&acc, SECRET.len() - STRIPE - 11, !length.wrapping_mul(PRIME64_2)),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hashes_are_the_ones_redis_computes() {
        // (length, low, high) of the bytes (7 i + length) mod 256.
        let vectors: [(usize, u64, u64); 20] = [
            (8, 0xed2e15d607e65102, 0xf69a63d1bfe6b421),
            (9, 0x7d29026a8dab645b, 0xe6437f593809a3c5),
            (16, 0x93e2125b8d5e83bd, 0xe8920f24c46d190e),
            (17, 0x9f166f98e8c7d6d8, 0x87a3d4506bedd564),
            (32, 0xa9e5525d1313ef69, 0x948b89cc364a6c14),
            (33, 0x4b450d35e4e4ce40, 0x52690df719c32c55),
            (64, 0xce6033110f0e190c, 0x5914f5995a136fed),
            (65, 0x62635de38a5cecaf, 0x652f0fb569a76797),
            (96, 0x4b4d2855354723da, 0xc975a51745368913),
            (97, 0x62cf4ae63bb12a3e, 0x00a0693ce78ee58a),
            (128, 0xe5ba6e4129933089, 0x6366d7603fd45b4a),
            (129, 0xefe75d0059e9e2d3, 0x29ff8922f1223360),
            (160, 0x9a5e902dbab22008, 0xf981459584c2e445),
            (161, 0xd9baf8fb1776c645, 0xf40f5c29cefa514b),
            (240, 0xfd17fecfdb5c1b45, 0x162f94b689da4e16),
            (241, 0xbd7d29b6ba966d6a, 0x83e91254d35bcf72),
            (256, 0xff5a1cefade75bb9, 0x2f433606b2ebce2d),
            (1024, 0xdc5acf0b043c445b, 0x8bbb9f7af37f2f52),
            (1025, 0xc856c953bbdbc807, 0xf66a602aa3eda73b),
            (3000, 0xb751069dffeae2cf, 0x61e2f15b03f1fcc6),
        ];
        for (len, low, high) in vectors {
            let input: Vec<u8> = (0..len).map(|i| (i * 7 + len) as u8).collect();
            assert_eq!(hash128(&input), (low, high), "length {len}");
        }
    }
}
