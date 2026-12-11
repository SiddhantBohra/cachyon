//! A log-linear latency histogram, in the style of HdrHistogram.
//!
//! Values below 256 get a bucket each. Above that, every power of two is
//! split into 128 equal buckets, so a bucket is never wider than 1/128 of
//! its lower bound: a reported percentile is within 0.8% of the true value.
//! The whole `u64` range fits in 7,424 buckets (58 KiB), recording is a few
//! instructions with no allocation, and two histograms merge by adding.

/// Sub-buckets per power of two, as a power of two.
const SUB_BITS: u32 = 7;
const SUB: u64 = 1 << SUB_BITS;
/// Values below this are counted exactly.
const LINEAR: u64 = 2 * SUB;
const BUCKETS: usize = (LINEAR + (64 - SUB_BITS as u64 - 1) * SUB) as usize;

#[derive(Clone)]
pub struct Histogram {
    counts: Box<[u64]>,
    count: u64,
    sum: u128,
    min: u64,
    max: u64,
}

impl Default for Histogram {
    fn default() -> Self {
        Histogram {
            counts: vec![0; BUCKETS].into_boxed_slice(),
            count: 0,
            sum: 0,
            min: u64::MAX,
            max: 0,
        }
    }
}

fn index(value: u64) -> usize {
    if value < LINEAR {
        return value as usize;
    }
    let shift = 63 - value.leading_zeros() - SUB_BITS;
    let sub = value >> shift; // in [SUB, 2 * SUB)
    (LINEAR + (shift as u64 - 1) * SUB + (sub - SUB)) as usize
}

/// The largest value that lands in bucket `index`.
fn highest(index: usize) -> u64 {
    let index = index as u64;
    if index < LINEAR {
        return index;
    }
    let shift = (index - LINEAR) / SUB + 1;
    let sub = (index - LINEAR) % SUB + SUB;
    ((sub + 1) << shift).wrapping_sub(1)
}

impl Histogram {
    pub fn record(&mut self, value: u64) {
        self.counts[index(value)] += 1;
        self.count += 1;
        self.sum += value as u128;
        self.min = self.min.min(value);
        self.max = self.max.max(value);
    }

    pub fn merge(&mut self, other: &Histogram) {
        for (a, b) in self.counts.iter_mut().zip(other.counts.iter()) {
            *a += b;
        }
        self.count += other.count;
        self.sum += other.sum;
        self.min = self.min.min(other.min);
        self.max = self.max.max(other.max);
    }

    pub fn count(&self) -> u64 {
        self.count
    }

    pub fn min(&self) -> u64 {
        if self.count == 0 {
            0
        } else {
            self.min
        }
    }

    pub fn max(&self) -> u64 {
        self.max
    }

    pub fn mean(&self) -> f64 {
        if self.count == 0 {
            0.0
        } else {
            self.sum as f64 / self.count as f64
        }
    }

    /// The value at or below which `q` (0 to 1) of the samples fall,
    /// rounded up to the top of its bucket but never past the largest sample.
    pub fn percentile(&self, q: f64) -> u64 {
        if self.count == 0 {
            return 0;
        }
        let rank = ((q * self.count as f64).ceil() as u64).clamp(1, self.count);
        let mut seen = 0;
        for (i, &n) in self.counts.iter().enumerate() {
            seen += n;
            if seen >= rank {
                return highest(i).clamp(self.min, self.max);
            }
        }
        self.max
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn buckets_cover_every_value_in_order() {
        assert_eq!(index(0), 0);
        assert_eq!(index(255), 255);
        assert_eq!(index(256), 256);
        assert_eq!(index(u64::MAX), BUCKETS - 1);
        assert_eq!(highest(BUCKETS - 1), u64::MAX);
        let mut values: Vec<u64> = (0..64)
            .flat_map(|s| [1u64 << s, (1u64 << s) + 1, (1u64 << s) - 1, (1u64 << s) | (1 << s) >> 1])
            .chain([u64::MAX])
            .collect();
        values.sort_unstable();
        let mut previous = 0;
        for v in values {
            let i = index(v);
            assert!(highest(i) >= v, "{v}");
            assert!(i == 0 || highest(i - 1) < v, "{v}");
            assert!(i >= previous, "{v}");
            previous = i;
        }
    }

    #[test]
    fn percentiles_are_within_one_percent() {
        let mut h = Histogram::default();
        for v in 1..=100_000u64 {
            h.record(v * 1000);
        }
        for q in [0.5, 0.9, 0.99, 0.999] {
            let exact = (q * 100_000.0) * 1000.0;
            let got = h.percentile(q) as f64;
            assert!(got >= exact && got <= exact * 1.008, "q {q}: {got} vs {exact}");
        }
        assert_eq!(h.percentile(1.0), 100_000_000);
        assert_eq!(h.min(), 1000);
        assert_eq!(h.mean(), 50_000.5 * 1000.0);
    }

    #[test]
    fn merging_adds() {
        let mut a = Histogram::default();
        let mut b = Histogram::default();
        a.record(10);
        b.record(1_000_000);
        a.merge(&b);
        assert_eq!(a.count(), 2);
        assert_eq!((a.min(), a.max()), (10, 1_000_000));
        assert_eq!(a.percentile(0.5), 10);
        assert_eq!(Histogram::default().percentile(0.5), 0);
    }
}
