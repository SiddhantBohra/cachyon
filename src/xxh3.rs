//! XXH3 hash functions:
//!
//! - [`hash128`]: unseeded 128-bit XXH3 with the default secret (the hash Redis
//!   gives an `IDMPAUTO` message its ID with), for inputs of 8 bytes or more.
//! - [`xxh3_64_with_seed`]: seeded 64-bit XXH3 (`XXH3_64bits_withSeed` from
//!   xxHash 0.8), for inputs of any length, used by the sharded key store.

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
/// Secret offset for the final 16 bytes of a 129..=240 byte 64-bit hash
/// (`XXH3_SECRET_SIZE_MIN - XXH3_MIDSIZE_LASTOFFSET`).
const MIDSIZE_LAST_SECRET: usize = 136 - 17;

#[inline]
fn read64(bytes: &[u8], at: usize) -> u64 {
    let mut word = [0; 8];
    word.copy_from_slice(&bytes[at..at + 8]);
    u64::from_le_bytes(word)
}

#[inline]
fn read32(bytes: &[u8], at: usize) -> u64 {
    let mut word = [0; 4];
    word.copy_from_slice(&bytes[at..at + 4]);
    u64::from(u32::from_le_bytes(word))
}

#[inline]
fn secret64(at: usize) -> u64 {
    read64(&SECRET, at)
}

#[inline]
fn xxh64_avalanche(mut hash: u64) -> u64 {
    hash ^= hash >> 33;
    hash = hash.wrapping_mul(PRIME64_2);
    hash ^= hash >> 29;
    hash = hash.wrapping_mul(PRIME64_3);
    hash ^ (hash >> 32)
}

#[inline]
fn avalanche(mut hash: u64) -> u64 {
    hash ^= hash >> 37;
    hash = hash.wrapping_mul(PRIME_MX1);
    hash ^ (hash >> 32)
}

#[inline]
fn rrmxmx(mut hash: u64, len: u64) -> u64 {
    hash ^= hash.rotate_left(49) ^ hash.rotate_left(24);
    hash = hash.wrapping_mul(PRIME_MX2);
    hash ^= (hash >> 35).wrapping_add(len);
    hash = hash.wrapping_mul(PRIME_MX2);
    hash ^ (hash >> 28)
}

/// The two halves of a 128-bit product, folded together.
#[inline]
fn fold(a: u64, b: u64) -> u64 {
    let product = u128::from(a) * u128::from(b);
    product as u64 ^ (product >> 64) as u64
}

#[inline]
fn mix16(input: &[u8], at: usize, secret: usize) -> u64 {
    fold(read64(input, at) ^ secret64(secret), read64(input, at + 8) ^ secret64(secret + 8))
}

#[inline]
fn mix16_seeded(input: &[u8], at: usize, secret: usize, seed: u64) -> u64 {
    fold(
        read64(input, at) ^ secret64(secret).wrapping_add(seed),
        read64(input, at + 8) ^ secret64(secret + 8).wrapping_sub(seed),
    )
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

fn accumulate_with_secret(
    acc: &mut [u64; 8],
    input: &[u8],
    at: usize,
    secret: &[u8; SECRET.len()],
    secret_at: usize,
) {
    for lane in 0..8 {
        let value = read64(input, at + 8 * lane);
        let keyed = value ^ read64(secret, secret_at + 8 * lane);
        acc[lane ^ 1] = acc[lane ^ 1].wrapping_add(value);
        acc[lane] = acc[lane].wrapping_add((keyed & 0xffff_ffff).wrapping_mul(keyed >> 32));
    }
}

fn accumulate(acc: &mut [u64; 8], input: &[u8], at: usize, secret: usize) {
    accumulate_with_secret(acc, input, at, &SECRET, secret);
}

fn scramble_with_secret(acc: &mut [u64; 8], secret: &[u8; SECRET.len()]) {
    for (lane, value) in acc.iter_mut().enumerate() {
        *value ^= *value >> 47;
        *value ^= read64(secret, SECRET.len() - STRIPE + 8 * lane);
        *value = value.wrapping_mul(PRIME32_1);
    }
}

fn merge_with_secret(
    acc: &[u64; 8],
    secret: &[u8; SECRET.len()],
    secret_at: usize,
    start: u64,
) -> u64 {
    let mut result = start;
    for pair in 0..4 {
        result = result.wrapping_add(fold(
            acc[2 * pair] ^ read64(secret, secret_at + 16 * pair),
            acc[2 * pair + 1] ^ read64(secret, secret_at + 16 * pair + 8),
        ));
    }
    avalanche(result)
}

fn merge(acc: &[u64; 8], secret: usize, start: u64) -> u64 {
    merge_with_secret(acc, &SECRET, secret, start)
}

/// Derive a 192-byte custom secret from `seed` (`XXH3_initCustomSecret_scalar`).
fn init_custom_secret(seed: u64) -> [u8; SECRET.len()] {
    let mut secret = [0u8; SECRET.len()];
    for i in 0..(SECRET.len() / 16) {
        let lo = secret64(16 * i).wrapping_add(seed);
        let hi = secret64(16 * i + 8).wrapping_sub(seed);
        secret[16 * i..16 * i + 8].copy_from_slice(&lo.to_le_bytes());
        secret[16 * i + 8..16 * i + 16].copy_from_slice(&hi.to_le_bytes());
    }
    secret
}

#[inline]
fn hash64_17_to_128(input: &[u8], seed: u64) -> u64 {
    let len = input.len();
    let mut acc = (len as u64).wrapping_mul(PRIME64_1);
    if len > 32 {
        if len > 64 {
            if len > 96 {
                acc = acc.wrapping_add(mix16_seeded(input, 48, 96, seed));
                acc = acc.wrapping_add(mix16_seeded(input, len - 64, 112, seed));
            }
            acc = acc.wrapping_add(mix16_seeded(input, 32, 64, seed));
            acc = acc.wrapping_add(mix16_seeded(input, len - 48, 80, seed));
        }
        acc = acc.wrapping_add(mix16_seeded(input, 16, 32, seed));
        acc = acc.wrapping_add(mix16_seeded(input, len - 32, 48, seed));
    }
    acc = acc.wrapping_add(mix16_seeded(input, 0, 0, seed));
    acc = acc.wrapping_add(mix16_seeded(input, len - 16, 16, seed));
    avalanche(acc)
}

#[inline(never)]
fn hash64_129_to_240(input: &[u8], seed: u64) -> u64 {
    let len = input.len();
    let mut acc = (len as u64).wrapping_mul(PRIME64_1);
    for i in 0..8 {
        acc = acc.wrapping_add(mix16_seeded(input, 16 * i, 16 * i, seed));
    }
    acc = avalanche(acc);
    for i in 8..len / 16 {
        acc = acc.wrapping_add(mix16_seeded(input, 16 * i, 16 * (i - 8) + 3, seed));
    }
    acc = acc.wrapping_add(mix16_seeded(input, len - 16, MIDSIZE_LAST_SECRET, seed));
    avalanche(acc)
}

fn hash64_long(input: &[u8], secret: &[u8; SECRET.len()]) -> u64 {
    let len = input.len();
    let mut acc = [
        PRIME32_3, PRIME64_1, PRIME64_2, PRIME64_3, PRIME64_4, PRIME32_2, PRIME64_5, PRIME32_1,
    ];
    let block = STRIPE * STRIPES_PER_BLOCK;
    let blocks = (len - 1) / block;
    for index in 0..blocks {
        for stripe in 0..STRIPES_PER_BLOCK {
            accumulate_with_secret(
                &mut acc,
                input,
                index * block + stripe * STRIPE,
                secret,
                stripe * 8,
            );
        }
        scramble_with_secret(&mut acc, secret);
    }
    let stripes = (len - 1 - block * blocks) / STRIPE;
    for stripe in 0..stripes {
        accumulate_with_secret(
            &mut acc,
            input,
            blocks * block + stripe * STRIPE,
            secret,
            stripe * 8,
        );
    }
    accumulate_with_secret(&mut acc, input, len - STRIPE, secret, SECRET.len() - STRIPE - 7);
    merge_with_secret(&acc, secret, 11, (len as u64).wrapping_mul(PRIME64_1))
}

#[inline(never)]
fn hash64_long_with_seed(input: &[u8], seed: u64) -> u64 {
    if seed == 0 {
        hash64_long(input, &SECRET)
    } else {
        let custom = init_custom_secret(seed);
        hash64_long(input, &custom)
    }
}

/// Seeded 64-bit XXH3 (`XXH3_64bits_withSeed` from xxHash 0.8).
#[inline]
pub fn xxh3_64_with_seed(input: &[u8], seed: u64) -> u64 {
    let len = input.len();
    if len <= 16 {
        if len > 8 {
            let flip1 = (secret64(24) ^ secret64(32)).wrapping_add(seed);
            let flip2 = (secret64(40) ^ secret64(48)).wrapping_sub(seed);
            let lo = read64(input, 0) ^ flip1;
            let hi = read64(input, len - 8) ^ flip2;
            let acc = (len as u64)
                .wrapping_add(lo.swap_bytes())
                .wrapping_add(hi)
                .wrapping_add(fold(lo, hi));
            avalanche(acc)
        } else if len >= 4 {
            let seed = seed ^ (u64::from((seed as u32).swap_bytes()) << 32);
            let flip = (secret64(8) ^ secret64(16)).wrapping_sub(seed);
            let joined = read32(input, len - 4).wrapping_add(read32(input, 0) << 32);
            rrmxmx(joined ^ flip, len as u64)
        } else if len > 0 {
            let combined = (u64::from(input[0]) << 16)
                | (u64::from(input[len >> 1]) << 24)
                | u64::from(input[len - 1])
                | ((len as u64) << 8);
            let flip = (read32(&SECRET, 0) ^ read32(&SECRET, 4)).wrapping_add(seed);
            xxh64_avalanche(combined ^ flip)
        } else {
            xxh64_avalanche(seed ^ secret64(56) ^ secret64(64))
        }
    } else if len <= 128 {
        hash64_17_to_128(input, seed)
    } else if len <= 240 {
        hash64_129_to_240(input, seed)
    } else {
        hash64_long_with_seed(input, seed)
    }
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

/// Per-process OS-random seed for [`RandomXxh3`], providing hash-flooding
/// resistance without per-collection RNG overhead.
static PROCESS_SEED: std::sync::OnceLock<u64> = std::sync::OnceLock::new();

/// A fast, DoS-resistant [`std::hash::BuildHasher`] backed by
/// [`xxh3_64_with_seed`] with a per-process random 64-bit seed.
#[derive(Clone, Copy, Debug)]
pub struct RandomXxh3 {
    seed: u64,
}

impl RandomXxh3 {
    pub const fn with_seed(seed: u64) -> Self {
        Self { seed }
    }
}

impl Default for RandomXxh3 {
    #[inline]
    fn default() -> Self {
        Self {
            seed: *PROCESS_SEED.get_or_init(rand::random),
        }
    }
}

/// Zero-allocation incremental [`std::hash::Hasher`] for [`RandomXxh3`].
///
/// Short inputs (including `Bytes` / `&[u8]` up to 56 bytes with their 8-byte
/// length prefix, and fixed 20-byte SHA-1 keys) are buffered on the stack and
/// hashed in a single [`xxh3_64_with_seed`] call; longer inputs fold streaming
/// chunks without allocating.
pub struct Xxh3Hasher {
    seed: u64,
    buf: [u8; 64],
    len: usize,
    acc: u64,
    spilled: bool,
}

impl std::hash::BuildHasher for RandomXxh3 {
    type Hasher = Xxh3Hasher;

    #[inline]
    fn build_hasher(&self) -> Self::Hasher {
        Xxh3Hasher {
            seed: self.seed,
            buf: [0u8; 64],
            len: 0,
            acc: 0,
            spilled: false,
        }
    }
}

impl std::hash::Hasher for Xxh3Hasher {
    #[inline]
    fn write(&mut self, bytes: &[u8]) {
        if !self.spilled && self.len + bytes.len() <= self.buf.len() {
            self.buf[self.len..self.len + bytes.len()].copy_from_slice(bytes);
            self.len += bytes.len();
            return;
        }
        if self.len > 0 {
            self.acc = xxh3_64_with_seed(&self.buf[..self.len], self.seed ^ self.acc);
            self.len = 0;
            self.spilled = true;
        } else if !self.spilled {
            self.spilled = true;
        }
        let step_seed = self.seed.wrapping_add(0x9E37_79B9_7F4A_7C15) ^ self.acc;
        self.acc = xxh3_64_with_seed(bytes, step_seed);
    }

    #[inline]
    fn finish(&self) -> u64 {
        if !self.spilled {
            xxh3_64_with_seed(&self.buf[..self.len], self.seed)
        } else if self.len > 0 {
            xxh3_64_with_seed(&self.buf[..self.len], self.seed ^ self.acc)
        } else {
            self.acc
        }
    }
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

    #[test]
    fn xxh3_64_seed_zero_matches_redis_vectors() {
        // Checked against Redis 8.12.2 DIGEST (`XXH3_64bits`, seed 0).
        assert_eq!(xxh3_64_with_seed(b"", 0), 0x2d06_8005_38d3_94c2);
        assert_eq!(xxh3_64_with_seed(b"hello", 0), 0x9555_e855_5c62_dcfd);

        let vectors: [(usize, u64); 34] = [
            (1, 0x13e6_08bc_156d_efed),
            (2, 0x1c90_74b9_3943_b86c),
            (3, 0xa908_8dda_485b_481c),
            (4, 0x6d92_53b1_6c8b_1ed3),
            (5, 0x9986_20e1_0e3a_4b37),
            (8, 0x6053_9db6_3047_1163),
            (9, 0xfeff_6683_61d7_23a8),
            (15, 0x9ec1_69f4_a982_31c1),
            (16, 0xb8c8_59b0_f030_b585),
            (17, 0x714a_0440_8e79_b80f),
            (31, 0xed41_ac28_3d06_74b3),
            (32, 0x19ff_4ee1_d6ba_1a55),
            (33, 0x3e44_983a_d216_79c8),
            (64, 0x287e_b1fa_9e4b_e2c1),
            (65, 0x8292_18de_4d79_8646),
            (96, 0xf084_e7cf_bc62_4743),
            (97, 0x1daa_8327_1a8e_7b7c),
            (127, 0x998f_a063_1fd7_8d0b),
            (128, 0x6742_5a03_6502_61bf),
            (129, 0xc664_bf33_11c6_abc4),
            (130, 0xa620_cbbc_569e_eeab),
            (143, 0x8b31_3780_705a_f3a7),
            (144, 0x606a_17fa_700b_b932),
            (239, 0x1d86_1931_c1f3_cafa),
            (240, 0x6455_6dc6_b462_a6cf),
            (241, 0x8bea_dd3a_8874_fe17),
            (255, 0xb67b_6637_a76e_6c39),
            (256, 0x3c38_817f_6d79_c0da),
            (1023, 0xd269_86a0_b85d_cc44),
            (1024, 0x9b81_661c_641c_72b1),
            (1025, 0x806c_2072_ed71_3576),
            (2048, 0xabe6_0481_3ba6_2ed1),
            (4097, 0xa51e_ad01_8cad_b378),
            (10000, 0xfcd0_ecba_1a48_462d),
        ];
        for (len, expected) in vectors {
            let input: Vec<u8> = (0..len).map(|i| (i * 7 + 3) as u8).collect();
            assert_eq!(xxh3_64_with_seed(&input, 0), expected, "length {len}");
        }
    }

    #[test]
    fn xxh3_64_with_seed_is_deterministic() {
        let lengths = [0, 1, 3, 4, 8, 9, 16, 17, 64, 128, 129, 200, 240, 241, 512, 1024, 2500];
        let seeds = [0u64, 1, PRIME64_1, 0xdead_beef_cafe_babe, u64::MAX];
        for &len in &lengths {
            let input: Vec<u8> = (0..len).map(|i| (i * 13 + 5) as u8).collect();
            for &seed in &seeds {
                let first = xxh3_64_with_seed(&input, seed);
                let second = xxh3_64_with_seed(&input, seed);
                assert_eq!(first, second, "len={len} seed={seed:#x}");
            }
        }
    }

    #[test]
    fn xxh3_64_with_seed_is_seed_sensitive() {
        let lengths = [0, 1, 3, 4, 8, 10, 16, 17, 64, 128, 129, 200, 240, 241, 512, 1200];
        let base_seed = 0x1234_5678_9abc_def0u64;
        for &len in &lengths {
            let input: Vec<u8> = (0..len).map(|i| (i * 17 + 11) as u8).collect();
            let base = xxh3_64_with_seed(&input, base_seed);
            let mut low_flips = 0u32;
            let mut high_flips = 0u32;
            for bit in 0..64 {
                let h = xxh3_64_with_seed(&input, base_seed ^ (1u64 << bit));
                assert_ne!(h, base, "seed bit {bit} had no effect for len={len}");
                let diff = h ^ base;
                low_flips += (diff as u32).count_ones();
                high_flips += ((diff >> 32) as u32).count_ones();
            }
            // Across 64 seed bit flips, each 32-bit half has 2048 bit positions;
            // ideal average is 1024 (50%). Require strong mixing in both halves.
            assert!(
                (800..=1248).contains(&low_flips),
                "weak low-half seed avalanche for len={len}: {low_flips}/2048"
            );
            assert!(
                (800..=1248).contains(&high_flips),
                "weak high-half seed avalanche for len={len}: {high_flips}/2048"
            );
        }
    }

    #[test]
    fn xxh3_64_with_seed_avalanche_low_and_high_halves() {
        let lengths = [1, 3, 4, 8, 10, 16, 17, 64, 128, 129, 200, 240, 241, 512, 1200];
        let seed = 0x9e37_79b9_7f4a_7c15u64;
        for &len in &lengths {
            let base_input: Vec<u8> = (0..len).map(|i| (i * 31 + 7) as u8).collect();
            let base = xxh3_64_with_seed(&base_input, seed);
            let sample_bits = (len * 8).min(256);
            let step = ((len * 8) / sample_bits).max(1);
            let mut tested = 0u32;
            let mut low_flips = 0u32;
            let mut high_flips = 0u32;
            let mut bit = 0;
            while bit < len * 8 && tested < 256 {
                let mut mutated = base_input.clone();
                mutated[bit / 8] ^= 1u8 << (bit % 8);
                let h = xxh3_64_with_seed(&mutated, seed);
                assert_ne!(h, base, "input bit {bit} collision for len={len}");
                let diff = h ^ base;
                low_flips += (diff as u32).count_ones();
                high_flips += ((diff >> 32) as u32).count_ones();
                tested += 1;
                bit += step;
            }
            let total_half_bits = f64::from(tested * 32);
            let low_ratio = f64::from(low_flips) / total_half_bits;
            let high_ratio = f64::from(high_flips) / total_half_bits;
            // Allow wider tolerance for 1-byte keys (only 8 input bits).
            let (lo_bound, hi_bound) = if tested < 32 { (0.30, 0.70) } else { (0.42, 0.58) };
            assert!(
                (lo_bound..=hi_bound).contains(&low_ratio),
                "weak low-half input avalanche for len={len}: {low_ratio:.3}"
            );
            assert!(
                (lo_bound..=hi_bound).contains(&high_ratio),
                "weak high-half input avalanche for len={len}: {high_ratio:.3}"
            );
        }
    }

    #[test]
    fn xxh3_64_with_seed_distribution_low_and_high_bits() {
        const BUCKETS: usize = 64;
        const KEYS: usize = 16_384;
        let expected = KEYS as f64 / BUCKETS as f64;
        let seed = 0x517c_c1b7_2722_0a95u64;

        let classes: [(&str, usize); 3] = [
            ("short", 0),   // 8-10 byte keys: "k:000000"
            ("medium", 64), // 72 byte keys
            ("long", 300),  // 308 byte keys
        ];
        for (name, pad) in classes {
            let prefix = "p".repeat(pad);
            let mut low_counts = [0usize; BUCKETS];
            let mut high_counts = [0usize; BUCKETS];
            for i in 0..KEYS {
                let key = format!("{prefix}k:{i:06}");
                let h = xxh3_64_with_seed(key.as_bytes(), seed);
                low_counts[(h % BUCKETS as u64) as usize] += 1;
                let table_h = ((h >> 32) as u32).max(1);
                let home = ((u64::from(table_h) * BUCKETS as u64) >> 32) as usize;
                high_counts[home] += 1;
            }
            for (half, counts) in [("low", &low_counts), ("high", &high_counts)] {
                let chi2: f64 = counts
                    .iter()
                    .map(|&c| {
                        let d = c as f64 - expected;
                        d * d / expected
                    })
                    .sum();
                // 63 degrees of freedom: critical value at p=1e-6 is ~130.
                assert!(
                    chi2 < 130.0,
                    "skewed {half}-bit distribution for {name} keys: chi2={chi2:.2}"
                );
            }
        }
    }

    #[test]
    fn random_xxh3_bytes_and_slice_lookup_equivalence() {
        use bytes::Bytes;
        use std::collections::HashMap;
        use std::hash::BuildHasher;

        let build = RandomXxh3::with_seed(0x1234_5678_9abc_def0);
        let mut map: HashMap<Bytes, usize, RandomXxh3> =
            HashMap::with_hasher(build);

        let lengths = [0usize, 1, 3, 8, 16, 20, 55, 56, 57, 64, 65, 128, 256, 512, 4096];
        for &len in &lengths {
            let raw: Vec<u8> = (0..len).map(|i| (i * 29 + 13) as u8).collect();
            let b = Bytes::from(raw.clone());
            assert_eq!(
                build.hash_one(&b),
                build.hash_one(raw.as_slice()),
                "hash mismatch for len={len}"
            );
            map.insert(b, len);
        }
        for &len in &lengths {
            let raw: Vec<u8> = (0..len).map(|i| (i * 29 + 13) as u8).collect();
            assert_eq!(map.get(raw.as_slice()), Some(&len), "lookup failed for len={len}");
        }
    }
}
