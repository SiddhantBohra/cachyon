//! `CLIENT PAUSE`: holding the commands of every connection for a while.
//!
//! A pause belongs to one server (see `server::Shared`). While one lasts, a
//! connection that sends a command the pause holds is not answered, and
//! runs the command when the pause is over: when its time is up, or at
//! `CLIENT UNPAUSE`. `ALL` holds every command, `CLIENT UNPAUSE` included,
//! so only time ends it; `WRITE` holds the commands that write or may be
//! replicated, and lets the rest through.
//!
//! As on the reference, a command that does not exist or has the wrong
//! number of arguments is refused at once, pause or no pause; a second
//! `CLIENT PAUSE` can only lengthen a pause and make it stricter; and a
//! connection that was already blocked in a command (`BLPOP`) is left
//! alone: it is served, or times out, as it would have been.
//!
//! A server that is not paused pays one load per command
//! ([`Pause::active`]).
//!
//! # What is not done
//!
//! The reference also stops removing expired keys while it is paused (a key
//! that expires then reads as gone, and stays in `DBSIZE` until the pause
//! is over). Here expired keys are removed as ever.

use crate::commands::command;
use bytes::Bytes;
use parking_lot::Mutex;
use std::sync::atomic::{AtomicU8, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::watch;

/// `CLIENT PAUSE ... WRITE`.
pub(crate) const WRITE: u8 = 1;
/// `CLIENT PAUSE ... ALL`, which is also what no mode means.
pub(crate) const ALL: u8 = 2;

/// The longest a pause is counted to last: a timeout further off than
/// this is this far off.
const FOREVER: Duration = Duration::from_secs(100 * 365 * 24 * 60 * 60);

/// Whether a server is paused, until when, and how.
pub(crate) struct Pause {
    /// 0, [`WRITE`] or [`ALL`]. May still say a pause that has run out of
    /// time: whoever looks closer ([`Pause::current`]) clears it.
    mode: AtomicU8,
    /// When the pause ends.
    until: Mutex<Option<Instant>>,
    /// Told of every change, for the connections that wait for the end.
    changed: watch::Sender<()>,
}

impl Default for Pause {
    fn default() -> Pause {
        Pause {
            mode: AtomicU8::new(0),
            until: Mutex::new(None),
            changed: watch::channel(()).0,
        }
    }
}

impl Pause {
    /// Whether a pause may be on. One load: what a connection asks before
    /// every command.
    #[inline]
    pub(crate) fn active(&self) -> bool {
        self.mode.load(Ordering::Relaxed) != 0
    }

    /// `CLIENT PAUSE timeout mode`: pause for `timeout` milliseconds from
    /// now. A pause that is on is not shortened, nor made less strict.
    pub(crate) fn pause(&self, timeout: u64, mode: u8) {
        let now = Instant::now();
        let end = now + Duration::from_millis(timeout).min(FOREVER);
        let mut until = self.until.lock();
        let (end, mode) = match *until {
            Some(old) if old > now => (old.max(end), self.mode.load(Ordering::Relaxed).max(mode)),
            _ => (end, mode),
        };
        *until = Some(end);
        self.mode.store(mode, Ordering::Relaxed);
        drop(until);
        self.changed.send_replace(());
    }

    /// `CLIENT UNPAUSE`.
    pub(crate) fn resume(&self) {
        let mut until = self.until.lock();
        *until = None;
        self.mode.store(0, Ordering::Relaxed);
        drop(until);
        self.changed.send_replace(());
    }

    /// The pause that is on: its mode and its end. `None` once it is over,
    /// which this is what notices when its time has run out.
    pub(crate) fn current(&self) -> Option<(u8, Instant)> {
        let mut until = self.until.lock();
        match *until {
            Some(end) if end > Instant::now() => Some((self.mode.load(Ordering::Relaxed), end)),
            _ => {
                *until = None;
                self.mode.store(0, Ordering::Relaxed);
                None
            }
        }
    }

    /// Told of every change to the pause from now on.
    pub(crate) fn changes(&self) -> watch::Receiver<()> {
        self.changed.subscribe()
    }
}

/// Whether a pause of `mode` holds the command `args`.
pub(crate) fn holds(mode: u8, args: &[Bytes]) -> bool {
    match command::describe(args) {
        // Refused, which no pause delays.
        Err(_) => false,
        Ok(row) => mode == ALL || command::may_replicate(row),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(line: &str) -> Vec<Bytes> {
        line.split(' ').map(|word| Bytes::copy_from_slice(word.as_bytes())).collect()
    }

    #[test]
    fn a_write_pause_holds_what_writes_or_may_be_replicated() {
        for line in [
            "SET k v", "DEL k", "EXPIRE k 1", "FLUSHALL", "PUBLISH c m", "SPUBLISH c m", "PFCOUNT k",
            "EVAL x 0", "EVALSHA x 0", "FCALL f 0", "BLPOP k 0", "SORT k", "SWAPDB 0 1", "SET a b c d e",
            "FUNCTION FLUSH", "XREADGROUP GROUP g c STREAMS s 0",
        ] {
            assert!(holds(WRITE, &args(line)), "{line}");
            assert!(holds(ALL, &args(line)), "{line}");
        }
        for line in [
            "GET k", "PING", "EVAL_RO x 0", "FCALL_RO f 0", "MULTI", "EXEC", "CLIENT UNPAUSE", "SUBSCRIBE c",
            "SCRIPT FLUSH", "SCRIPT LOAD x", "SORT_RO k", "WATCH k", "SELECT 1", "XREAD STREAMS s 0",
        ] {
            assert!(!holds(WRITE, &args(line)), "{line}");
            assert!(holds(ALL, &args(line)), "{line}");
        }
        // What is refused is refused at once.
        for line in ["NOSUCH", "SET", "GET a b", "CLIENT NOSUCH", "PFCOUNT"] {
            assert!(!holds(WRITE, &args(line)), "{line}");
            assert!(!holds(ALL, &args(line)), "{line}");
        }
    }

    #[test]
    fn a_pause_is_only_lengthened_and_made_stricter() {
        let pause = Pause::default();
        assert!(!pause.active() && pause.current().is_none());
        pause.pause(60_000, WRITE);
        let (mode, first) = pause.current().unwrap();
        assert_eq!(mode, WRITE);
        pause.pause(10, ALL);
        assert_eq!(pause.current(), Some((ALL, first)));
        pause.pause(120_000, WRITE);
        let (mode, second) = pause.current().unwrap();
        assert!(mode == ALL && second > first);
        pause.resume();
        assert!(!pause.active() && pause.current().is_none());
        // One that has run out of time is over, and noticed by whoever looks.
        pause.pause(0, ALL);
        assert!(pause.active());
        assert!(pause.current().is_none() && !pause.active());
        // A timeout too far off to count is still a pause.
        pause.pause(u64::MAX, WRITE);
        assert_eq!(pause.current().map(|(mode, _)| mode), Some(WRITE));
    }
}
