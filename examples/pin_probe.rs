//! Pin probe: does data stored through the server keep read buffers alive?
//!
//! Run with:
//!
//! ```text
//! cargo run --release --example pin_probe [elements]
//! ```
//!
//! Starts a server in-process, then for each scenario pipelines `elements`
//! (default 100 000) writes of small elements over one connection, deletes
//! most of them again, and reports the heap still allocated (counted by a
//! global allocator local to this example) after each step, relative to the
//! heap before the scenario. The survivors are spread evenly over the whole
//! run, so they come from many different read buffers.
//!
//! A server whose stored elements are slices of the connection's read buffer
//! keeps every buffer that still holds a survivor: the heap after deleting
//! is then about (buffers with a survivor) x (buffer size) instead of a few
//! bytes per survivor.

use cachyon::engine::Engine;
use cachyon::server;
use cachyon::store::Store;
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicIsize, Ordering};
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

struct Counting;

static LIVE_BYTES: AtomicIsize = AtomicIsize::new(0);

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        LIVE_BYTES.fetch_add(layout.size() as isize, Ordering::Relaxed);
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        LIVE_BYTES.fetch_sub(layout.size() as isize, Ordering::Relaxed);
        unsafe { System.dealloc(ptr, layout) }
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        LIVE_BYTES.fetch_add(
            new_size as isize - layout.size() as isize,
            Ordering::Relaxed,
        );
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static GLOBAL: Counting = Counting;

fn live() -> isize {
    LIVE_BYTES.load(Ordering::Relaxed)
}

/// Encode `parts` as a RESP command onto `out`.
fn command(out: &mut Vec<u8>, parts: &[&[u8]]) {
    out.extend_from_slice(format!("*{}\r\n", parts.len()).as_bytes());
    for part in parts {
        out.extend_from_slice(format!("${}\r\n", part.len()).as_bytes());
        out.extend_from_slice(part);
        out.extend_from_slice(b"\r\n");
    }
}

/// Send `wire` (holding `replies` commands, each with a one-line reply) and
/// wait for every reply.
async fn pipeline(socket: &mut TcpStream, wire: &[u8], replies: usize) {
    let (mut reader, mut writer) = socket.split();
    let send = async move {
        writer.write_all(wire).await.unwrap();
    };
    let receive = async move {
        let mut seen = 0;
        let mut buf = vec![0u8; 64 * 1024];
        while seen < replies {
            let n = reader.read(&mut buf).await.unwrap();
            assert!(n > 0, "server closed the connection");
            seen += buf[..n].iter().filter(|&&b| b == b'\n').count();
        }
    };
    tokio::join!(send, receive);
}

struct Scenario {
    name: &'static str,
    /// The `i`th write.
    write: fn(usize) -> Vec<Vec<u8>>,
    /// The commands that delete all but the survivors, given the count.
    trim: fn(usize) -> Vec<Vec<Vec<u8>>>,
    /// How many elements survive, given the count.
    survivors: fn(usize) -> usize,
}

/// One survivor every this many elements.
const KEEP_EVERY: usize = 400;

fn element(i: usize) -> Vec<u8> {
    format!("e{i:09}").into_bytes() // 10 bytes
}

fn list(n: usize) -> Vec<u8> {
    format!("list:{n}").into_bytes()
}

fn vset(n: usize) -> Vec<u8> {
    format!("vset:{n}").into_bytes()
}

fn scenarios() -> Vec<Scenario> {
    vec![
        Scenario {
            name: "RPUSH, then LTRIM to 3",
            write: |i| vec![b"RPUSH".to_vec(), b"list".to_vec(), element(i)],
            trim: |_| {
                vec![vec![
                    b"LTRIM".to_vec(),
                    b"list".to_vec(),
                    b"0".to_vec(),
                    b"2".to_vec(),
                ]]
            },
            survivors: |_| 3,
        },
        Scenario {
            name: "RPUSH 400 each to many lists, LTRIM each to 1",
            write: |i| vec![b"RPUSH".to_vec(), list(i / KEEP_EVERY), element(i)],
            trim: |n| {
                (0..n.div_ceil(KEEP_EVERY))
                    .map(|l| vec![b"LTRIM".to_vec(), list(l), b"0".to_vec(), b"0".to_vec()])
                    .collect()
            },
            survivors: |n| n.div_ceil(KEEP_EVERY),
        },
        Scenario {
            name: "HSET, then HDEL all but 1 in 400",
            write: |i| vec![b"HSET".to_vec(), b"hash".to_vec(), element(i), element(i)],
            trim: |n| {
                (0..n)
                    .filter(|i| i % KEEP_EVERY != 0)
                    .map(|i| vec![b"HDEL".to_vec(), b"hash".to_vec(), element(i)])
                    .collect()
            },
            survivors: |n| n.div_ceil(KEEP_EVERY),
        },
        Scenario {
            name: "SADD, then SREM all but 1 in 400",
            write: |i| vec![b"SADD".to_vec(), b"set".to_vec(), element(i)],
            trim: |n| {
                (0..n)
                    .filter(|i| i % KEEP_EVERY != 0)
                    .map(|i| vec![b"SREM".to_vec(), b"set".to_vec(), element(i)])
                    .collect()
            },
            survivors: |n| n.div_ceil(KEEP_EVERY),
        },
        Scenario {
            name: "ZADD, then ZREM all but 1 in 400",
            write: |i| {
                vec![
                    b"ZADD".to_vec(),
                    b"zset".to_vec(),
                    i.to_string().into_bytes(),
                    element(i),
                ]
            },
            trim: |n| {
                (0..n)
                    .filter(|i| i % KEEP_EVERY != 0)
                    .map(|i| vec![b"ZREM".to_vec(), b"zset".to_vec(), element(i)])
                    .collect()
            },
            survivors: |n| n.div_ceil(KEEP_EVERY),
        },
        Scenario {
            name: "SET 600-byte values, then DEL all but 1 in 400",
            write: |i| vec![b"SET".to_vec(), element(i), vec![b'x'; 600]],
            trim: |n| {
                (0..n)
                    .filter(|i| i % KEEP_EVERY != 0)
                    .map(|i| vec![b"DEL".to_vec(), element(i)])
                    .collect()
            },
            survivors: |n| n.div_ceil(KEEP_EVERY),
        },
        Scenario {
            name: "ARSET, then ARDEL all but 1 in 400",
            write: |i| {
                vec![
                    b"ARSET".to_vec(),
                    b"array".to_vec(),
                    (i * 16).to_string().into_bytes(),
                    element(i),
                ]
            },
            trim: |n| {
                (0..n)
                    .filter(|i| i % KEEP_EVERY != 0)
                    .map(|i| {
                        vec![
                            b"ARDEL".to_vec(),
                            b"array".to_vec(),
                            (i * 16).to_string().into_bytes(),
                        ]
                    })
                    .collect()
            },
            survivors: |n| n.div_ceil(KEEP_EVERY),
        },
        Scenario {
            name: "VADD 4 each to vsets, VREM all but 1 in 400",
            write: |i| {
                vec![
                    b"VADD".to_vec(),
                    vset(i / 4),
                    b"VALUES".to_vec(),
                    b"2".to_vec(),
                    b"1".to_vec(),
                    (i % 4).to_string().into_bytes(),
                    element(i),
                    b"SETATTR".to_vec(),
                    element(i),
                ]
            },
            trim: |n| {
                (0..n)
                    .filter(|i| i % KEEP_EVERY != 0)
                    .map(|i| vec![b"VREM".to_vec(), vset(i / 4), element(i)])
                    .collect()
            },
            survivors: |n| n.div_ceil(KEEP_EVERY),
        },
    ]
}

fn encode(commands: impl IntoIterator<Item = Vec<Vec<u8>>>) -> (Vec<u8>, usize) {
    let mut wire = Vec::new();
    let mut count = 0;
    for parts in commands {
        let parts: Vec<&[u8]> = parts.iter().map(Vec::as_slice).collect();
        command(&mut wire, &parts);
        count += 1;
    }
    (wire, count)
}

fn kib(bytes: isize) -> String {
    format!("{:.1} KiB", bytes as f64 / 1024.0)
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let elements: usize = std::env::args()
        .nth(1)
        .map(|n| n.parse().expect("elements must be a number"))
        .unwrap_or(100_000);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let engine = Arc::new(Engine::new(Store::new(4)));
    tokio::spawn(server::serve(listener, engine));
    let mut socket = TcpStream::connect(addr).await.unwrap();
    pipeline(&mut socket, b"*1\r\n$4\r\nPING\r\n", 1).await;

    println!("{elements} elements per scenario; heap relative to before the scenario");
    println!(
        "{:<48} {:>14} {:>14} {:>10}",
        "scenario", "after writes", "after delete", "survivors"
    );
    for scenario in scenarios() {
        let (writes, write_count) = encode((0..elements).map(scenario.write));
        let (trims, trim_count) = encode((scenario.trim)(elements));
        let before = live();
        pipeline(&mut socket, &writes, write_count).await;
        let loaded = live() - before;
        pipeline(&mut socket, &trims, trim_count).await;
        let trimmed = live() - before;
        let survivors = (scenario.survivors)(elements);
        println!(
            "{:<48} {:>14} {:>14} {:>10}",
            scenario.name,
            kib(loaded),
            kib(trimmed),
            survivors
        );
        pipeline(&mut socket, b"*1\r\n$8\r\nFLUSHALL\r\n", 1).await;
    }
}
