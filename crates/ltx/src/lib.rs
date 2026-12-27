// Lines that end in "SHIELD" are new or changed by Reactive Technologies LLC,
// Copyright 2026. What is new in them is under the PolyForm Shield License 1.0.0
// only: see LICENSE at the top of the repository. The other lines stay under the
// licenses that NOTICE and THIRD-PARTY-NOTICES.txt name.

#![warn(clippy::disallowed_methods, clippy::disallowed_types)]

mod codec;
pub mod db;
pub mod error;
pub mod host;
pub mod ltx;
pub mod paged;
pub mod paged_vfs;
mod save_position; // SHIELD
mod sums; // SHIELD
pub mod wal;

#[doc(hidden)]
pub mod internal {
    pub use crate::db::internal as db;
}

pub use error::{Error, Result}; // SHIELD
pub use host::{
    DirectFileSystem, FileSystem, HostDirEntry, HostFile, HostFileIo, HostMetadata, LtxHost, // SHIELD
}; // SHIELD

pub use save_position::SavePosition; // SHIELD

pub use db::Db;

pub use db::CheckpointMode;

pub const META_DIR_SUFFIX: &str = "-litestream";

pub const CHECKPOINT_MODE_PASSIVE: &str = "PASSIVE";
pub const CHECKPOINT_MODE_FULL: &str = "FULL";
pub const CHECKPOINT_MODE_RESTART: &str = "RESTART";
pub const CHECKPOINT_MODE_TRUNCATE: &str = "TRUNCATE";

pub const WAL_HEADER_SIZE: usize = 32;

pub const WAL_FRAME_HEADER_SIZE: usize = 24;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct TXID(pub u64);

impl TXID {
    pub const ZERO: TXID = TXID(0);

    #[inline]
    pub fn get(self) -> u64 {
        self.0
    }
}

impl std::fmt::Display for TXID {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:016x}", self.0)
    }
}

impl From<u64> for TXID {
    fn from(v: u64) -> Self {
        TXID(v)
    }
}

impl From<TXID> for u64 {
    fn from(t: TXID) -> Self {
        t.0
    }
}

pub type Checksum = u64;

pub const CHECKSUM_FLAG: Checksum = 1 << 63;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct Pos {
    pub txid: TXID,
    pub post_apply_checksum: Checksum,
}

impl Pos {
    pub const ZERO: Pos = Pos {
        txid: TXID::ZERO,
        post_apply_checksum: 0,
    };

    pub fn new(txid: TXID, post_apply_checksum: Checksum) -> Self {
        Pos {
            txid,
            post_apply_checksum,
        }
    }
}

impl std::fmt::Display for Pos {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}/{:016x}", self.txid, self.post_apply_checksum)
    }
}

pub fn wal_checksum(big_endian: bool, s0: u32, s1: u32, b: &[u8]) -> (u32, u32) {
    assert!(b.len().is_multiple_of(8), "misaligned checksum byte slice");

    let mut s0 = s0;
    let mut s1 = s1;

    let mut i = 0usize;
    while i < b.len() {
        let w0 = if big_endian {
            u32::from_be_bytes([b[i], b[i + 1], b[i + 2], b[i + 3]])
        } else {
            u32::from_le_bytes([b[i], b[i + 1], b[i + 2], b[i + 3]])
        };
        let w1 = if big_endian {
            u32::from_be_bytes([b[i + 4], b[i + 5], b[i + 6], b[i + 7]])
        } else {
            u32::from_le_bytes([b[i + 4], b[i + 5], b[i + 6], b[i + 7]])
        };
        s0 = s0.wrapping_add(w0).wrapping_add(s1);
        s1 = s1.wrapping_add(w1).wrapping_add(s0);
        i += 8;
    }
    (s0, s1)
}

fn path_clean(path: &str) -> String {
    if path.is_empty() {
        return ".".to_string();
    }

    let bytes = path.as_bytes();
    let rooted = bytes[0] == b'/';
    let n = bytes.len();

    let mut buf: Vec<u8> = vec![0u8; n];
    let mut w = 0usize;
    let mut r = 0usize;
    let mut dotdot = 0usize;
    if rooted {
        buf[w] = b'/';
        w += 1;
        r = 1;
        dotdot = 1;
    }

    while r < n {
        if bytes[r] == b'/' {
            r += 1;
        } else if bytes[r] == b'.' && (r + 1 == n || bytes[r + 1] == b'/') {
            r += 1;
        } else if bytes[r] == b'.'
            && r + 1 < n
            && bytes[r + 1] == b'.'
            && (r + 2 == n || bytes[r + 2] == b'/')
        {
            r += 2;
            if w > dotdot {
                w -= 1;
                while w > dotdot && buf[w] != b'/' {
                    w -= 1;
                }
            } else if !rooted {
                if w > 0 {
                    buf[w] = b'/';
                    w += 1;
                }
                buf[w] = b'.';
                w += 1;
                buf[w] = b'.';
                w += 1;
                dotdot = w;
            }
        } else {
            if (rooted && w != 1) || (!rooted && w != 0) {
                buf[w] = b'/';
                w += 1;
            }
            while r < n && bytes[r] != b'/' {
                buf[w] = bytes[r];
                w += 1;
                r += 1;
            }
        }
    }

    if w == 0 {
        return ".".to_string();
    }
    buf.truncate(w);
    String::from_utf8(buf).expect("path_clean produced valid UTF-8")
}

fn path_join(elem: &[&str]) -> String {
    if elem.iter().all(|e| e.is_empty()) {
        return String::new();
    }
    let mut buf = String::new();
    for &e in elem {
        if !buf.is_empty() || !e.is_empty() {
            if !buf.is_empty() {
                buf.push('/');
            }
            buf.push_str(e);
        }
    }
    path_clean(&buf)
}

pub fn ltx_dir(root: &str) -> String {
    path_join(&[root, "ltx"])
}

pub fn ltx_level_dir(root: &str, level: u32) -> String {
    path_join(&[&ltx_dir(root), &level.to_string()])
}

pub fn ltx_file_path(root: &str, level: u32, min_txid: TXID, max_txid: TXID) -> String {
    let filename = format!("{}-{}.ltx", min_txid, max_txid);
    path_join(&[&ltx_level_dir(root, level), &filename])
}
