// Lines that end in "SHIELD" are new or changed by Reactive Technologies LLC,
// Copyright 2026. What is new in them is under the PolyForm Shield License 1.0.0
// only: see LICENSE at the top of the repository. The other lines stay under the
// licenses that NOTICE and THIRD-PARTY-NOTICES.txt name.

use crate::ltx::lock_pgno;
use crate::paged::PageSource;
use rusqlite::ffi;
use std::collections::HashSet;
use std::ffi::{c_void, CStr, CString};
use std::os::raw::{c_char, c_int};
use std::path::Path;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};

pub trait PageReader: Send + Sync {
    fn page_size(&self) -> u32;
    fn commit(&self) -> u32;
    fn read_run(&self, pgno: u32) -> crate::error::Result<Vec<(u32, Vec<u8>)>>;
    fn faults(&self) -> u64 {
        0
    }
}

impl PageReader for PageSource {
    fn page_size(&self) -> u32 {
        PageSource::page_size(self)
    }
    fn commit(&self) -> u32 {
        PageSource::commit(self)
    }
    fn read_run(&self, pgno: u32) -> crate::error::Result<Vec<(u32, Vec<u8>)>> {
        self.read_run_blocking(pgno)
    }
    fn faults(&self) -> u64 {
        PageSource::faults(self)
    }
}

struct Held {
    pages: HashSet<u32>, // SHIELD
    of_the_cut: u32, // SHIELD
    commit: u32, // SHIELD
    lock: u32, // SHIELD
} // SHIELD

impl Held { // SHIELD
    fn new(commit: u32, lock: u32) -> Self { // SHIELD
        Self { // SHIELD
            pages: HashSet::new(), // SHIELD
            of_the_cut: 0, // SHIELD
            commit, // SHIELD
            lock, // SHIELD
        } // SHIELD
    } // SHIELD

    fn contains(&self, pgno: &u32) -> bool { // SHIELD
        self.pages.contains(pgno) // SHIELD
    } // SHIELD

    fn insert(&mut self, pgno: u32) { // SHIELD
        if self.pages.insert(pgno) && pgno <= self.commit && pgno != self.lock { // SHIELD
            self.of_the_cut += 1; // SHIELD
        } // SHIELD
    } // SHIELD

    fn cut_off(&mut self, last: u32) { // SHIELD
        self.pages.retain(|pgno| *pgno <= last); // SHIELD
        let of_the_cut = |pgno: &&u32| **pgno <= self.commit && **pgno != self.lock; // SHIELD
        self.of_the_cut = self.pages.iter().filter(of_the_cut).count() as u32; // SHIELD
    }
}

struct VfsAppData {
    base: *mut ffi::sqlite3_vfs,
    path: CString,
    reader: Arc<dyn PageReader>,
    open_files: std::sync::atomic::AtomicUsize,
    retired: std::sync::atomic::AtomicBool,
    hydrated: Arc<Mutex<Held>>, // SHIELD
}

#[repr(C)]
struct PagedFile {
    methods: *const ffi::sqlite3_io_methods,
    base: *mut ffi::sqlite3_file,
    state: *mut FileState,
}

struct FileState {
    vfs: *mut ffi::sqlite3_vfs,
    reader: Option<Arc<dyn PageReader>>,
    hydrated: Arc<Mutex<Held>>, // SHIELD
    page_size: u32,
}

unsafe fn base_vfs(vfs: *mut ffi::sqlite3_vfs) -> *mut ffi::sqlite3_vfs {
    (*((*vfs).pAppData as *mut VfsAppData)).base
}

unsafe fn base_methods(file: *mut ffi::sqlite3_file) -> *const ffi::sqlite3_io_methods {
    let paged = file as *mut PagedFile;
    (*(*paged).base).pMethods
}

unsafe extern "C" fn x_read(
    file: *mut ffi::sqlite3_file,
    buf: *mut c_void,
    amt: c_int,
    ofst: ffi::sqlite3_int64,
) -> c_int {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        x_read_inner(file, buf, amt, ofst)
    }))
    .unwrap_or(ffi::SQLITE_IOERR_READ)
}

unsafe fn x_read_inner(
    file: *mut ffi::sqlite3_file,
    buf: *mut c_void,
    amt: c_int,
    ofst: ffi::sqlite3_int64,
) -> c_int {
    let paged = file as *mut PagedFile;
    let state = &*(*paged).state;
    if let Some(reader) = &state.reader {
        let ps = state.page_size.max(1) as i64;
        let first = (ofst / ps) as u32 + 1;
        let last = ((ofst + amt as i64 - 1) / ps) as u32 + 1;
        for pgno in first..=last {
            if state.hydrated.lock().unwrap().contains(&pgno) {
                continue;
            }
            let run = match reader.read_run(pgno) {
                Ok(run) => run,
                Err(_) if state.hydrated.lock().unwrap().contains(&pgno) => continue,
                Err(_) => return ffi::SQLITE_IOERR_READ,
            };
            let mut hydrated = state.hydrated.lock().unwrap();
            if hydrated.contains(&pgno) {
                continue;
            }
            if run.is_empty() {
                if pgno <= reader.commit() && pgno != lock_pgno(ps as u32) {
                    return ffi::SQLITE_IOERR_READ;
                }
                hydrated.insert(pgno);
                continue;
            }
            for (pgno_, page) in run {
                if pgno_ != pgno && hydrated.contains(&pgno_) {
                    continue;
                }
                let base = (*paged).base;
                let write = (*base_methods(file)).xWrite.unwrap();
                let rc = write(
                    base,
                    page.as_ptr() as *const c_void,
                    page.len() as c_int,
                    (pgno_ as i64 - 1) * ps,
                );
                if rc != ffi::SQLITE_OK {
                    return rc;
                }
                hydrated.insert(pgno_);
            }
        }
    }
    let read = (*base_methods(file)).xRead.unwrap();
    read((*paged).base, buf, amt, ofst)
}

unsafe extern "C" fn x_write(
    file: *mut ffi::sqlite3_file,
    buf: *const c_void,
    amt: c_int,
    ofst: ffi::sqlite3_int64,
) -> c_int {
    let paged = file as *mut PagedFile;
    let state = &*(*paged).state;
    if state.reader.is_some() {
        let ps = state.page_size.max(1) as i64;
        let first = (ofst / ps) as u32 + 1;
        let last = ((ofst + amt as i64 - 1) / ps) as u32 + 1;
        let mut hydrated = state.hydrated.lock().unwrap();
        let write = (*base_methods(file)).xWrite.unwrap();
        let rc = write((*paged).base, buf, amt, ofst);
        if rc == ffi::SQLITE_OK {
            (first..=last).for_each(|pgno| hydrated.insert(pgno)); // SHIELD
        }
        return rc;
    }
    let write = (*base_methods(file)).xWrite.unwrap();
    write((*paged).base, buf, amt, ofst)
}

unsafe extern "C" fn x_close(file: *mut ffi::sqlite3_file) -> c_int {
    let paged = file as *mut PagedFile;
    let rc = match (*base_methods(file)).xClose {
        Some(close) => close((*paged).base),
        None => ffi::SQLITE_OK,
    };
    ffi::sqlite3_free((*paged).base as *mut c_void);
    let state = Box::from_raw((*paged).state);
    let vfs = state.vfs;
    drop(state);
    let app = &*((*vfs).pAppData as *mut VfsAppData);
    let last = app.open_files.fetch_sub(1, Ordering::AcqRel) == 1;
    if last && app.retired.load(Ordering::Acquire) {
        free_vfs(vfs);
    }
    rc
}

unsafe fn free_vfs(vfs: *mut ffi::sqlite3_vfs) {
    drop(Box::from_raw((*vfs).pAppData as *mut VfsAppData));
    drop(CString::from_raw((*vfs).zName as *mut c_char));
    drop(Box::from_raw(vfs));
}

macro_rules! forward_io {
    ($name:ident ( $($arg:ident : $ty:ty),* ) $(-> $ret:ty)? => $field:ident) => {
        unsafe extern "C" fn $name(file: *mut ffi::sqlite3_file $(, $arg: $ty)*) $(-> $ret)? {
            let paged = file as *mut PagedFile;
            let m = (*base_methods(file)).$field.unwrap();
            m((*paged).base $(, $arg)*)
        }
    };
}

unsafe extern "C" fn x_truncate(file: *mut ffi::sqlite3_file, size: ffi::sqlite3_int64) -> c_int {
    let paged = file as *mut PagedFile;
    let state = &*(*paged).state;
    if state.reader.is_some() {
        let ps = state.page_size.max(1) as i64;
        let keep = ((size + ps - 1) / ps).max(0) as u32;
        state.hydrated.lock().unwrap().cut_off(keep); // SHIELD
    }
    let truncate = (*base_methods(file)).xTruncate.unwrap();
    truncate((*paged).base, size)
}
forward_io!(x_sync(flags: c_int) -> c_int => xSync);
forward_io!(x_file_size(size: *mut ffi::sqlite3_int64) -> c_int => xFileSize);
forward_io!(x_lock(lock: c_int) -> c_int => xLock);
forward_io!(x_unlock(lock: c_int) -> c_int => xUnlock);
forward_io!(x_check_reserved_lock(out: *mut c_int) -> c_int => xCheckReservedLock);
forward_io!(x_file_control(op: c_int, arg: *mut c_void) -> c_int => xFileControl);
forward_io!(x_sector_size() -> c_int => xSectorSize);
forward_io!(x_device_characteristics() -> c_int => xDeviceCharacteristics);
forward_io!(x_shm_map(pg: c_int, sz: c_int, ext: c_int, out: *mut *mut c_void) -> c_int => xShmMap);
forward_io!(x_shm_lock(ofst: c_int, n: c_int, flags: c_int) -> c_int => xShmLock);
forward_io!(x_shm_unmap(delete: c_int) -> c_int => xShmUnmap);

unsafe extern "C" fn x_shm_barrier(file: *mut ffi::sqlite3_file) {
    if let Some(barrier) = (*base_methods(file)).xShmBarrier {
        let paged = file as *mut PagedFile;
        barrier((*paged).base);
    }
}

static PAGED_IO_METHODS: ffi::sqlite3_io_methods = ffi::sqlite3_io_methods {
    iVersion: 2,
    xClose: Some(x_close),
    xRead: Some(x_read),
    xWrite: Some(x_write),
    xTruncate: Some(x_truncate),
    xSync: Some(x_sync),
    xFileSize: Some(x_file_size),
    xLock: Some(x_lock),
    xUnlock: Some(x_unlock),
    xCheckReservedLock: Some(x_check_reserved_lock),
    xFileControl: Some(x_file_control),
    xSectorSize: Some(x_sector_size),
    xDeviceCharacteristics: Some(x_device_characteristics),
    xShmMap: Some(x_shm_map),
    xShmLock: Some(x_shm_lock),
    xShmBarrier: Some(x_shm_barrier),
    xShmUnmap: Some(x_shm_unmap),
    xFetch: None,
    xUnfetch: None,
};

unsafe fn full_pathname(base: *mut ffi::sqlite3_vfs, path: &Path) -> Option<CString> {
    let raw = CString::new(path.as_os_str().as_encoded_bytes()).ok()?;
    let mut out = vec![0u8; (*base).mxPathname as usize + 1];
    let full = (*base).xFullPathname?;
    let rc = full(
        base,
        raw.as_ptr(),
        out.len() as c_int,
        out.as_mut_ptr().cast(),
    );
    if rc & 0xff != ffi::SQLITE_OK {
        return None;
    }
    CStr::from_bytes_until_nul(&out).ok().map(CStr::to_owned)
}

unsafe extern "C" fn x_open(
    vfs: *mut ffi::sqlite3_vfs,
    name: *const c_char,
    file: *mut ffi::sqlite3_file,
    flags: c_int,
    out_flags: *mut c_int,
) -> c_int {
    let app = &*((*vfs).pAppData as *mut VfsAppData);
    let base = app.base;
    let base_file = ffi::sqlite3_malloc((*base).szOsFile) as *mut ffi::sqlite3_file;
    if base_file.is_null() {
        return ffi::SQLITE_NOMEM;
    }
    std::ptr::write_bytes(base_file as *mut u8, 0, (*base).szOsFile as usize);

    let open = (*base).xOpen.unwrap();
    let rc = open(base, name, base_file, flags, out_flags);
    if rc != ffi::SQLITE_OK {
        ffi::sqlite3_free(base_file as *mut c_void);
        return rc;
    }

    let is_cell = flags & ffi::SQLITE_OPEN_MAIN_DB != 0
        && !name.is_null()
        && CStr::from_ptr(name) == app.path.as_c_str();
    let (reader, page_size) = if is_cell {
        (Some(app.reader.clone()), app.reader.page_size())
    } else {
        (None, 0)
    };
    let state = Box::into_raw(Box::new(FileState {
        vfs,
        reader,
        hydrated: app.hydrated.clone(),
        page_size,
    }));
    app.open_files.fetch_add(1, Ordering::AcqRel);

    let paged = file as *mut PagedFile;
    (*paged).methods = &PAGED_IO_METHODS;
    (*paged).base = base_file;
    (*paged).state = state;

    if is_cell {
        let methods = &*base_methods(file);
        let mut size: ffi::sqlite3_int64 = 0;
        let rc = (methods.xFileSize.unwrap())(base_file, &mut size);
        if rc != ffi::SQLITE_OK {
            return rc;
        }
        if size == 0 {
            let bytes = i64::from(app.reader.page_size()) * i64::from(app.reader.commit());
            let rc = (methods.xTruncate.unwrap())(base_file, bytes);
            if rc != ffi::SQLITE_OK {
                return rc;
            }
        }
    }
    ffi::SQLITE_OK
}

macro_rules! forward_vfs {
    ($name:ident ( $($arg:ident : $ty:ty),* ) $(-> $ret:ty)? => $field:ident) => {
        unsafe extern "C" fn $name(vfs: *mut ffi::sqlite3_vfs $(, $arg: $ty)*) $(-> $ret)? {
            let base = base_vfs(vfs);
            let m = (*base).$field.unwrap();
            m(base $(, $arg)*)
        }
    };
}

forward_vfs!(x_delete(name: *const c_char, sync: c_int) -> c_int => xDelete);
forward_vfs!(x_access(name: *const c_char, flags: c_int, out: *mut c_int) -> c_int => xAccess);
forward_vfs!(x_full_pathname(name: *const c_char, n: c_int, out: *mut c_char) -> c_int => xFullPathname);
forward_vfs!(x_randomness(n: c_int, out: *mut c_char) -> c_int => xRandomness);
forward_vfs!(x_sleep(micros: c_int) -> c_int => xSleep);
forward_vfs!(x_current_time(out: *mut f64) -> c_int => xCurrentTime);
forward_vfs!(x_get_last_error(n: c_int, out: *mut c_char) -> c_int => xGetLastError);

static REGISTRATION_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

pub fn next_registration_name() -> String {
    format!(
        "cellobjects-paged-{}",
        REGISTRATION_SEQ.fetch_add(1, Ordering::SeqCst)
    )
}

pub fn register_paged_vfs(
    name: &str,
    base: Option<&str>,
    path: &Path,
    reader: Arc<dyn PageReader>,
) -> crate::error::Result<()> {
    let cname = CString::new(name).map_err(|_| crate::error::Error::LTXCorrupted)?;
    let base_name = base
        .map(CString::new)
        .transpose()
        .map_err(|_| crate::error::Error::LTXCorrupted)?;
    unsafe {
        let base =
            ffi::sqlite3_vfs_find(base_name.as_ref().map_or(std::ptr::null(), |n| n.as_ptr()));
        if base.is_null() {
            return Err(crate::error::Error::Other("no base sqlite VFS".into()));
        }
        let Some(path) = full_pathname(base, path) else {
            return Err(crate::error::Error::Other("paged vfs path".into()));
        };
        let held = Held::new(reader.commit(), lock_pgno(reader.page_size())); // SHIELD
        let app = Box::into_raw(Box::new(VfsAppData {
            base,
            path,
            reader,
            hydrated: Arc::new(Mutex::new(held)), // SHIELD
            open_files: std::sync::atomic::AtomicUsize::new(0),
            retired: std::sync::atomic::AtomicBool::new(false),
        }));
        let vfs = Box::into_raw(Box::new(ffi::sqlite3_vfs {
            iVersion: 2,
            szOsFile: std::mem::size_of::<PagedFile>() as c_int,
            mxPathname: (*base).mxPathname,
            pNext: std::ptr::null_mut(),
            zName: cname.into_raw(),
            pAppData: app as *mut c_void,
            xOpen: Some(x_open),
            xDelete: Some(x_delete),
            xAccess: Some(x_access),
            xFullPathname: Some(x_full_pathname),
            xDlOpen: (*base).xDlOpen,
            xDlError: (*base).xDlError,
            xDlSym: (*base).xDlSym,
            xDlClose: (*base).xDlClose,
            xRandomness: Some(x_randomness),
            xSleep: Some(x_sleep),
            xCurrentTime: Some(x_current_time),
            xGetLastError: Some(x_get_last_error),
            xCurrentTimeInt64: None,
            xSetSystemCall: None,
            xGetSystemCall: None,
            xNextSystemCall: None,
        }));
        let rc = ffi::sqlite3_vfs_register(vfs, 0);
        if rc != ffi::SQLITE_OK {
            return Err(crate::error::Error::Other(
                format!("register vfs {name}: {rc}").into(),
            ));
        }
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Hydration {
    pub hydrated: u32,
    pub total: u32,
    pub faults: u64,
}

impl Hydration {
    pub fn complete(&self) -> bool {
        self.hydrated >= self.total
    }
}

pub fn hydration(name: &str) -> Option<Hydration> {
    let cname = CString::new(name).ok()?;
    unsafe {
        let vfs = ffi::sqlite3_vfs_find(cname.as_ptr());
        if vfs.is_null() {
            return None;
        }
        let app = &*((*vfs).pAppData as *mut VfsAppData);
        let commit = app.reader.commit();
        let lock = lock_pgno(app.reader.page_size());
        let hydrated = app.hydrated.lock().unwrap();
        Some(Hydration {
            hydrated: hydrated.of_the_cut, // SHIELD
            total: commit - u32::from(lock <= commit),
            faults: app.reader.faults(),
        })
    }
}

pub struct Hydrator {
    conn: rusqlite::Connection,
    name: String,
    cursor: u32,
}

impl Hydrator {
    pub fn open(name: &str, path: &Path) -> crate::error::Result<Self> {
        let conn = rusqlite::Connection::open_with_flags_and_vfs(
            path,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
            name,
        )
        .map_err(|error| crate::error::Error::Other(format!("hydrator open: {error}").into()))?;
        Ok(Self {
            conn,
            name: name.to_string(),
            cursor: 1,
        })
    }

    pub fn step(&mut self, pages: u32) -> crate::error::Result<Hydration> {
        let cname =
            CString::new(self.name.as_str()).map_err(|_| crate::error::Error::LTXCorrupted)?;
        let (page_size, commit, lock) = unsafe {
            let vfs = ffi::sqlite3_vfs_find(cname.as_ptr());
            if vfs.is_null() {
                return Err(crate::error::Error::Other("hydrator: vfs is gone".into()));
            }
            let app = &*((*vfs).pAppData as *mut VfsAppData);
            let page_size = app.reader.page_size();
            let commit = app.reader.commit();
            (page_size, commit, lock_pgno(page_size))
        };
        let mut file: *mut ffi::sqlite3_file = std::ptr::null_mut();
        let rc = unsafe {
            ffi::sqlite3_file_control(
                self.conn.handle(),
                c"main".as_ptr(),
                ffi::SQLITE_FCNTL_FILE_POINTER,
                (&mut file as *mut *mut ffi::sqlite3_file).cast(),
            )
        };
        if rc != ffi::SQLITE_OK || file.is_null() {
            return Err(crate::error::Error::Other("hydrator: no main file".into()));
        }
        let mut page = vec![0u8; page_size as usize];
        let gone = || crate::error::Error::Other("hydrator: vfs is gone".into());
        let start = hydration(&self.name).ok_or_else(gone)?.hydrated;
        while self.cursor <= commit {
            let pgno = self.cursor;
            self.cursor += 1;
            if pgno == lock {
                continue;
            }
            let held = unsafe {
                let app = &*((*ffi::sqlite3_vfs_find(cname.as_ptr())).pAppData as *mut VfsAppData);
                let hydrated = app.hydrated.lock().unwrap();
                hydrated.contains(&pgno)
            };
            if held {
                continue;
            }
            let rc = unsafe {
                let read = (*(*file).pMethods).xRead.expect("xRead");
                read(
                    file,
                    page.as_mut_ptr().cast(),
                    page_size as c_int,
                    (i64::from(pgno) - 1) * i64::from(page_size),
                )
            };
            if rc != ffi::SQLITE_OK {
                return Err(crate::error::Error::Other(
                    format!("hydrate page {pgno}: sqlite rc {rc}").into(),
                ));
            }
            if hydration(&self.name).ok_or_else(gone)?.hydrated - start >= pages {
                break;
            }
        }
        hydration(&self.name).ok_or_else(gone)
    }
}

pub fn unregister_paged_vfs(name: &str) -> crate::error::Result<()> {
    let cname = CString::new(name).map_err(|_| crate::error::Error::LTXCorrupted)?;
    unsafe {
        let vfs = ffi::sqlite3_vfs_find(cname.as_ptr());
        if vfs.is_null() {
            return Ok(());
        }
        ffi::sqlite3_vfs_unregister(vfs);
        let app = &*((*vfs).pAppData as *mut VfsAppData);
        app.retired.store(true, Ordering::Release);
        if app.open_files.load(Ordering::Acquire) == 0 {
            free_vfs(vfs);
        }
    }
    Ok(())
}
