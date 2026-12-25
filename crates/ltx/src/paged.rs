// Lines that end in "SHIELD" are new or changed by Reactive Technologies LLC,
// Copyright 2026. What is new in them is under the PolyForm Shield License 1.0.0
// only: see LICENSE at the top of the repository. The other lines stay under the
// licenses that NOTICE and THIRD-PARTY-NOTICES.txt name.

use crate::codec::decode_page_frame_of; // SHIELD
use crate::error::{Error, Result};
use crate::ltx::FileInfo;
use crate::ltx_file_path;
use crate::TXID;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::io::Read;
use std::io::Seek;
use std::sync::Mutex;

pub const READAHEAD_BYTES: u64 = 1024 * 1024;

#[derive(Debug, Clone)]
pub struct PageLocator {
    pub info: FileInfo,
    pub offset: u64,
    pub size: u64,
}

#[derive(Debug)]
pub struct PageMap {
    pub page_size: u32,
    pub commit: u32,
    pub pages: HashMap<u32, PageLocator>,
}

impl PageMap {
    pub fn read_run_sync(
        &self,
        reader: &dyn RangeReader,
        pgno: u32,
        max_bytes: u64,
    ) -> Result<Vec<(u32, Vec<u8>)>> {
        let Some(first) = self.pages.get(&pgno) else {
            return Ok(Vec::new());
        };
        let max_pages = (max_bytes / u64::from(self.page_size)).max(1) as u32;
        let mut end = first.offset + first.size;
        let mut last = pgno;
        while let Some(next) = self.pages.get(&(last + 1)) {
            let adjacent = next.info == first.info && next.offset == end;
            if !adjacent || last + 1 - pgno >= max_pages {
                break;
            }
            end += next.size;
            last += 1;
        }
        let bytes = reader.read_range(&first.info, first.offset, end - first.offset)?;
        let mut run = Vec::with_capacity((last - pgno + 1) as usize);
        let mut at = 0;
        if (bytes.len() as u64) < end - first.offset {
            return Err(Error::LTXCorrupted);
        }
        for pgno_ in pgno..=last {
            let size = self.pages[&pgno_].size as usize;
            let page = decode_page_frame_of(&bytes[at..at + size], self.page_size as usize, pgno_)?;
            run.push((pgno_, page));
            at += size;
        }
        Ok(run)
    }
}

pub fn decode_page_frame_at(bytes: &[u8], page_size: u32) -> Result<(u32, Vec<u8>, usize)> { // SHIELD
    let (header, page, len) = crate::codec::decode_page_frame_at(bytes, page_size as usize)?; // SHIELD
    Ok((header.pgno, page, len)) // SHIELD
}

pub trait RangeReader: Send + Sync {
    fn read_range(&self, info: &FileInfo, offset: u64, len: u64) -> Result<Vec<u8>>;
}

pub struct FileRangeReader {
    root: String,
}

impl FileRangeReader {
    pub fn new(root: impl Into<String>) -> Self {
        Self { root: root.into() }
    }
}

#[allow(clippy::disallowed_methods)]
impl RangeReader for FileRangeReader {
    fn read_range(&self, info: &FileInfo, offset: u64, len: u64) -> Result<Vec<u8>> {
        let path = ltx_file_path(&self.root, info.level as u32, info.min_txid, info.max_txid);
        let mut file = std::fs::File::open(path)?;
        file.seek(std::io::SeekFrom::Start(offset))?;
        let mut out = vec![0; len as usize];
        file.read_exact(&mut out)?;
        Ok(out)
    }
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct Prefetch {
    pub children: Vec<u32>,
}

const SCAN_AHEAD: usize = 64;

const PREFETCH_WORKERS: usize = 64;

pub fn prefetch_plan(pgno: u32, page: &[u8]) -> Prefetch {
    let mut plan = Prefetch::default();
    let base = if pgno == 1 { 100 } else { 0 };
    let Some(head) = page.get(base..base + 12) else {
        return plan;
    };
    if head[0] != 0x05 && head[0] != 0x02 {
        return plan;
    }
    let cells = u16::from_be_bytes([head[3], head[4]]) as usize;
    let ptrs = base + 12;
    for i in 0..cells {
        let Some(at) = page.get(ptrs + 2 * i..ptrs + 2 * i + 2) else {
            break;
        };
        let at = u16::from_be_bytes([at[0], at[1]]) as usize;
        let Some(child) = page.get(at..at + 4) else {
            break;
        };
        plan.children
            .push(u32::from_be_bytes([child[0], child[1], child[2], child[3]]));
    }
    plan.children
        .push(u32::from_be_bytes([head[8], head[9], head[10], head[11]]));
    plan
}

pub struct PageSource {
    map: PageMap,
    reader: Box<dyn RangeReader>,
    scan: Mutex<Scan>,
    faults: std::sync::atomic::AtomicU64,
}

#[derive(Default)]
struct Scan {
    children: BTreeSet<u32>,
    last: Option<u32>,
}

impl PageSource {
    pub fn new(map: PageMap, reader: Box<dyn RangeReader>) -> Self {
        Self {
            map,
            reader,
            scan: Mutex::new(Scan::default()),
            faults: std::sync::atomic::AtomicU64::new(0),
        }
    }

    pub fn faults(&self) -> u64 {
        self.faults.load(std::sync::atomic::Ordering::Relaxed)
    }

    pub fn page_size(&self) -> u32 {
        self.map.page_size
    }

    pub fn commit(&self) -> u32 {
        self.map.commit
    }

    pub fn read_run_blocking(&self, pgno: u32) -> Result<Vec<(u32, Vec<u8>)>> {
        self.faults
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let ahead = {
            let mut scan = self.scan.lock().unwrap();
            scan.children.remove(&pgno).then(|| {
                let sequential = scan.last.is_some_and(|last| {
                    last < pgno && scan.children.range(last + 1..pgno).next().is_none()
                });
                scan.last = Some(pgno);
                let next: Vec<u32> = if sequential {
                    scan.children
                        .range(pgno + 1..)
                        .take(SCAN_AHEAD)
                        .copied()
                        .collect()
                } else {
                    Vec::new()
                };
                for p in &next {
                    scan.children.remove(p);
                }
                next
            })
        };
        let page = u64::from(self.map.page_size);
        let mut run = self.map.read_run_sync(
            &*self.reader,
            pgno,
            if ahead.is_some() {
                page
            } else {
                READAHEAD_BYTES
            },
        )?;
        if run.is_empty() {
            return Ok(run);
        }
        if let Some(wanted) = ahead.filter(|w| !w.is_empty()) {
            let fetched = std::thread::scope(|scope| {
                let workers: Vec<_> = wanted
                    .chunks(wanted.len().div_ceil(PREFETCH_WORKERS).max(1))
                    .map(|chunk| {
                        scope.spawn(move || {
                            let mut pages = Vec::new();
                            let mut i = 0;
                            while i < chunk.len() {
                                let first = chunk[i];
                                let mut len = 1;
                                while i + len < chunk.len() && chunk[i + len] == first + len as u32
                                {
                                    len += 1;
                                }
                                let got = self
                                    .map
                                    .read_run_sync(&*self.reader, first, len as u64 * page)
                                    .unwrap_or_default();
                                i += got.len().max(1);
                                pages.extend(got);
                            }
                            pages
                        })
                    })
                    .collect();
                workers
                    .into_iter()
                    .filter_map(|w| w.join().ok())
                    .flatten()
                    .collect::<Vec<_>>()
            });
            let delivered: std::collections::HashSet<u32> =
                fetched.iter().map(|(p, _)| *p).collect();
            let mut scan = self.scan.lock().unwrap();
            scan.children
                .extend(wanted.iter().copied().filter(|p| !delivered.contains(p)));
            drop(scan);
            run.extend(fetched);
        }
        let mut scan = self.scan.lock().unwrap();
        for (p, page) in &run {
            scan.children.remove(p);
            scan.children.extend(prefetch_plan(*p, page).children);
        }
        Ok(run)
    }

    pub fn read_page_blocking(&self, pgno: u32) -> Result<Option<Vec<u8>>> {
        Ok(self
            .read_run_blocking(pgno)?
            .into_iter()
            .next()
            .map(|(_, page)| page))
    }
}

pub struct EpochChainReader {
    spans: Vec<(TXID, Box<dyn RangeReader>)>,
}

impl EpochChainReader {
    pub fn new(spans: Vec<(TXID, Box<dyn RangeReader>)>) -> Self {
        assert!(!spans.is_empty(), "an epoch chain has a span");
        Self { spans }
    }
}

impl RangeReader for EpochChainReader {
    fn read_range(&self, info: &FileInfo, offset: u64, len: u64) -> Result<Vec<u8>> {
        let (_, reader) = self
            .spans
            .iter()
            .rev()
            .find(|(lo, _)| *lo <= info.min_txid)
            .unwrap_or(&self.spans[0]);
        reader.read_range(info, offset, len)
    }
}
