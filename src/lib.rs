//! Cachyon — an AI-native, in-memory data store speaking RESP2.

pub(crate) mod acl;
pub mod array;
pub mod blocking;
pub mod cluster;
pub mod commands;
pub mod config_file;
pub mod diagnostics;
pub mod engine;
pub mod journal;
pub mod json;
pub mod lua;
pub mod metrics;
pub(crate) mod pause;
pub mod persist;
pub mod pubsub;
pub mod rdb;
pub mod regex;
pub mod replication;
pub mod resp;
pub mod scripting;
pub mod server;
pub mod store;
pub mod stream;
pub mod tls;
pub(crate) mod tracking;
pub mod transaction;
pub mod value;
pub mod vector;
pub mod vector_filter;
pub mod warden;
pub use warden as sentinel;
pub mod xxh3;

/// Tune `mimalloc` for long-running multi-threaded cache workloads so freed
/// small pages are reclaimed promptly across worker threads and arenas purge
/// at 64 KiB granularity rather than retaining multi-gigabyte RSS after eviction
/// storms. Call before creating worker threads / the Tokio runtime.
pub fn configure_allocator() {
    mimalloc::option_set(mimalloc::sys::mi_option_page_reclaim_on_free, 1);
    mimalloc::option_set(mimalloc::sys::mi_option_arena_purge_min_size, 64);
    mimalloc::option_set(mimalloc::sys::mi_option_purge_delay, 250);
    mimalloc::option_set(mimalloc::sys::mi_option_arena_purge_mult, 1);
}

/// Force `mimalloc` to release unused thread-local caches and purge dirty
/// arena pages back to the OS (`MEMORY PURGE`).
pub fn purge_allocator() {
    mimalloc::collect(true);
    unsafe {
        mimalloc::sys::mi_arenas_purge();
    }
}
