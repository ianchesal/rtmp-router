//! Exponential backoff with full jitter.

use std::time::Duration;

use rand::RngExt;

pub(crate) struct Backoff {
    initial_ms: u64,
    max_ms: u64,
    /// Delays handed out since the last reset.
    attempt: u32,
}

impl Backoff {
    pub(crate) fn new(initial_ms: u64, max_ms: u64) -> Backoff {
        Backoff {
            initial_ms,
            max_ms,
            attempt: 0,
        }
    }

    /// The next delay: random, from zero to a ceiling which doubles each time.
    pub(crate) fn next(&mut self) -> Duration {
        let factor = 1u64.checked_shl(self.attempt).unwrap_or(u64::MAX);
        let ceiling = self.initial_ms.saturating_mul(factor).min(self.max_ms);
        self.attempt = self.attempt.saturating_add(1);
        Duration::from_millis(rand::rng().random_range(0..=ceiling))
    }

    pub(crate) fn reset(&mut self) {
        self.attempt = 0;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The delay after `n` earlier ones.
    fn nth(backoff: &mut Backoff, n: u32) -> u64 {
        backoff.reset();
        for _ in 0..n {
            backoff.next();
        }
        backoff.next().as_millis() as u64
    }

    #[test]
    fn backoff_full_jitter_bounds() {
        let mut backoff = Backoff::new(1000, 30_000);
        let samples: Vec<u64> = (0..1000).map(|_| nth(&mut backoff, 3)).collect();
        assert!(samples.iter().all(|&ms| ms <= 8000));
        // Full jitter spreads over the whole range.
        assert!(samples.iter().any(|&ms| ms < 2000));
        assert!(samples.iter().any(|&ms| ms > 6000));
        for n in [5, 10, 70] {
            assert!((0..100).all(|_| nth(&mut backoff, n) <= 30_000), "{n}");
        }
    }

    #[test]
    fn reset_starts_over() {
        let mut backoff = Backoff::new(10, 1_000_000);
        for _ in 0..200 {
            assert!(nth(&mut backoff, 0) <= 10);
        }
    }

    #[test]
    fn extreme_settings_do_not_overflow() {
        assert_eq!(nth(&mut Backoff::new(0, 0), 3), 0);
        nth(&mut Backoff::new(u64::MAX, u64::MAX), 100);
    }
}
