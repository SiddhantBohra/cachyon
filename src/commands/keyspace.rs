//! Remaining string and key-space commands.

use crate::engine::Reply;
use crate::store::Store;
use bytes::Bytes;

/// Run `name` (already upper-cased) if it is one of this module's commands;
/// return `None` if it is not.
pub(crate) fn dispatch(_store: &Store, _name: &[u8], _args: &[Bytes], _now: u64) -> Option<Reply> {
    None
}
