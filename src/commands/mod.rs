//! Command families that live outside the core engine. Each module owns its
//! commands and exposes one `dispatch` function; the engine tries them in
//! turn for any command it does not handle itself.

use crate::engine::Reply;
use crate::store::Store;
use bytes::Bytes;

pub mod arrays;
pub mod bitmaps;
pub mod cluster;
pub mod command;
pub mod config;
pub mod dump;
pub mod geo;
pub mod hashes;
pub mod hll;
pub mod hotkeys;
pub mod info;
pub mod json;
pub mod keyspace;
pub mod lists;
pub mod memory;
pub mod persistence;
pub mod sets;
pub mod sort;
pub mod stats;
pub mod streams;
pub mod table;
pub mod vectors;
pub mod zsets;

/// A copy of `arg` in an allocation of exactly its size, for keeping in the
/// store.
///
/// The server hands commands their arguments as slices of the connection's
/// read buffer (see [`crate::resp::CommandParser::next`]), so storing an
/// argument as it is would keep that whole buffer, often many kilobytes,
/// alive for as long as the stored element lives. Every command that keeps
/// an argument in a collection must keep this copy instead, and copy only
/// when the element is really kept (not for a duplicate member, say).
/// [`crate::store::Shard::set_string`] copies strings itself.
pub(crate) fn owned(arg: &[u8]) -> Bytes {
    Bytes::copy_from_slice(arg)
}

/// Run `name` (already upper-cased) in whichever module owns it; `None` if no
/// module does.
pub(crate) fn dispatch(store: &Store, name: &[u8], args: &[Bytes], now: u64) -> Option<Reply> {
    keyspace::dispatch(store, name, args, now)
        .or_else(|| hashes::dispatch(store, name, args, now))
        .or_else(|| lists::dispatch(store, name, args, now))
        .or_else(|| sets::dispatch(store, name, args, now))
        .or_else(|| zsets::dispatch(store, name, args, now))
        .or_else(|| bitmaps::dispatch(store, name, args, now))
        .or_else(|| hll::dispatch(store, name, args, now))
        .or_else(|| geo::dispatch(store, name, args, now))
        .or_else(|| sort::dispatch(store, name, args, now))
        .or_else(|| dump::dispatch(store, name, args, now))
        .or_else(|| streams::dispatch(store, name, args, now))
        .or_else(|| arrays::dispatch(store, name, args, now))
        .or_else(|| vectors::dispatch(store, name, args, now))
        .or_else(|| json::dispatch(store, name, args, now))
}

/// Helpers shared by the command modules' tests.
#[cfg(test)]
#[allow(dead_code)]
pub(crate) mod testutil {
    use crate::engine::Engine;
    use crate::resp::Resp;
    use crate::store::Store;
    use bytes::Bytes;

    /// The time `run` executes commands at.
    pub const NOW: u64 = 1_000_000;

    pub fn engine() -> Engine {
        Engine::new(Store::new(4))
    }

    /// Run a whitespace-separated command at time `now`.
    pub fn run_at(engine: &Engine, now: u64, line: &str) -> Resp {
        let args: Vec<Bytes> = line
            .split_whitespace()
            .map(|part| Bytes::copy_from_slice(part.as_bytes()))
            .collect();
        engine.execute_at(&args, now)
    }

    /// Run a whitespace-separated command at time [`NOW`].
    pub fn run(engine: &Engine, line: &str) -> Resp {
        run_at(engine, NOW, line)
    }

    pub fn bulk(text: &str) -> Resp {
        Resp::Bulk(Bytes::copy_from_slice(text.as_bytes()))
    }

    /// An array of bulk strings.
    pub fn bulks(items: &[&str]) -> Resp {
        Resp::Array(items.iter().map(|item| bulk(item)).collect())
    }

    pub fn is_error(reply: &Resp, prefix: &str) -> bool {
        matches!(reply, Resp::Error(message) if message.starts_with(prefix.as_bytes()))
    }
}
