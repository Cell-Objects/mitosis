// Lines that end in "SHIELD" are new or changed by Reactive Technologies LLC,
// Copyright 2026. What is new in them is under the PolyForm Shield License 1.0.0
// only: see LICENSE at the top of the repository. The other lines stay under the
// licenses that NOTICE and THIRD-PARTY-NOTICES.txt name.

use std::ffi::c_void; // SHIELD
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed}; // SHIELD
use std::sync::Arc;

const IN_THE_HEAP: usize = 64; // SHIELD

const SMALL: usize = 64 << 10; // SHIELD

static SENT: AtomicUsize = AtomicUsize::new(0); // SHIELD

pub fn set_limit(bytes: u64) { // SHIELD
    SENT.store(bytes as usize, Relaxed); // SHIELD
} // SHIELD

pub(super) fn limit() -> usize { // SHIELD
    match SENT.load(Relaxed) { // SHIELD
        0 => super::v8_heap_limit_bytes().saturating_mul(2), // SHIELD
        sent => sent, // SHIELD
    } // SHIELD
} // SHIELD

pub(super) struct Bytes { // SHIELD
    pub(super) used: AtomicUsize, // SHIELD
    pub(super) limit: usize, // SHIELD
    refused: AtomicBool, // SHIELD
} // SHIELD

impl Bytes { // SHIELD
    pub(super) fn new() -> Arc<Self> { // SHIELD
        Arc::new(Self { used: 0.into(), limit: limit(), refused: false.into() }) // SHIELD
    } // SHIELD

    pub(super) fn was_refused(&self) -> bool { // SHIELD
        self.refused.swap(false, Relaxed) // SHIELD
    } // SHIELD

    pub(super) fn allocator(self: &Arc<Self>) -> v8::UniqueRef<v8::Allocator> { // SHIELD
        unsafe { v8::new_rust_allocator(Arc::into_raw(self.clone()), &CALLS) } // SHIELD
    } // SHIELD

    fn take(&self, size: usize, get: impl FnOnce() -> *mut c_void) -> *mut c_void { // SHIELD
        let most = match size { // SHIELD
            0..=IN_THE_HEAP => usize::MAX, // SHIELD
            _ if size < SMALL => self.limit.saturating_mul(2), // SHIELD
            _ => self.limit, // SHIELD
        }; // SHIELD
        let used = self.used.fetch_add(size, Relaxed) + size; // SHIELD
        let block = if used > most { std::ptr::null_mut() } else { get() }; // SHIELD
        if block.is_null() { // SHIELD
            self.used.fetch_sub(size, Relaxed); // SHIELD
        } // SHIELD
        self.refused.store(block.is_null(), Relaxed); // SHIELD
        block // SHIELD
    } // SHIELD
} // SHIELD

static CALLS: v8::RustAllocatorVtable<Bytes> = // SHIELD
    v8::RustAllocatorVtable { allocate, allocate_uninitialized, free, drop: let_go }; // SHIELD

unsafe extern "C" fn allocate(bytes: &Bytes, size: usize) -> *mut c_void { // SHIELD
    bytes.take(size, || libc::calloc(1, size)) // SHIELD
} // SHIELD

unsafe extern "C" fn allocate_uninitialized(bytes: &Bytes, size: usize) -> *mut c_void { // SHIELD
    bytes.take(size, || libc::malloc(size)) // SHIELD
} // SHIELD

unsafe extern "C" fn free(bytes: &Bytes, block: *mut c_void, size: usize) { // SHIELD
    libc::free(block); // SHIELD
    bytes.used.fetch_sub(size, Relaxed); // SHIELD
} // SHIELD

unsafe extern "C" fn let_go(bytes: *const Bytes) { // SHIELD
    drop(Arc::from_raw(bytes)); // SHIELD
} // SHIELD
