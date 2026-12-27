// Lines that end in "SHIELD" are new or changed by Reactive Technologies LLC,
// Copyright 2026. What is new in them is under the PolyForm Shield License 1.0.0
// only: see LICENSE at the top of the repository. The other lines stay under the
// licenses that NOTICE and THIRD-PARTY-NOTICES.txt name.

use std::ffi::OsString;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

type NowUnixMillis = dyn Fn() -> i64 + Send + Sync;
type FileAge = dyn Fn(&Path) -> io::Result<Duration> + Send + Sync;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HostMetadata {
    pub len: u64,
    pub is_dir: bool,
    pub is_file: bool,
    pub modified_unix_millis: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HostDirEntry {
    pub path: PathBuf,
    pub file_name: OsString,
    pub is_dir: bool,
}

pub trait HostFileIo: Send {
    fn write_all(&mut self, bytes: &[u8]) -> io::Result<()>;
    fn read_exact_at(&mut self, offset: u64, len: usize) -> io::Result<Vec<u8>>;
    fn sync_all(&mut self) -> io::Result<()>;
    fn file_len(&mut self) -> io::Result<u64>;
}

pub struct HostFile {
    inner: Box<dyn HostFileIo>,
}

impl HostFile {
    pub fn write_all(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.inner.write_all(bytes)
    }

    pub fn read_exact_at(&mut self, offset: u64, len: usize) -> io::Result<Vec<u8>> {
        self.inner.read_exact_at(offset, len)
    }

    pub fn sync_all(&mut self) -> io::Result<()> {
        self.inner.sync_all()
    }

    pub fn file_len(&mut self) -> io::Result<u64> {
        self.inner.file_len()
    }

    pub fn from_io(inner: impl HostFileIo + 'static) -> Self {
        Self {
            inner: Box::new(inner),
        }
    }
}

pub trait FileSystem: Send + Sync {
    fn read(&self, path: &Path) -> io::Result<Vec<u8>>;
    fn read_dir(&self, path: &Path) -> io::Result<Vec<HostDirEntry>>;
    fn metadata(&self, path: &Path) -> io::Result<HostMetadata>;
    fn create(&self, path: &Path) -> io::Result<HostFile>;
    fn open(&self, path: &Path) -> io::Result<HostFile>;
    fn write(&self, path: &Path, bytes: &[u8]) -> io::Result<()>;
    fn sync_all(&self, path: &Path) -> io::Result<()>;
    fn rename(&self, from: &Path, to: &Path) -> io::Result<()>;
    fn remove_file(&self, path: &Path) -> io::Result<()>;
    fn remove_dir_all(&self, path: &Path) -> io::Result<()>;
    fn create_dir_all(&self, path: &Path) -> io::Result<()>;
}

#[allow(clippy::disallowed_methods)]
pub(crate) fn telemetry_us() -> u64 {
    use std::sync::OnceLock;
    static EPOCH: OnceLock<std::time::Instant> = OnceLock::new();
    EPOCH
        .get_or_init(std::time::Instant::now)
        .elapsed()
        .as_micros() as u64
}

#[derive(Default)]
pub struct DirectFileSystem;

struct DirectFile {
    file: std::fs::File,
}

#[allow(clippy::disallowed_methods)]
impl HostFileIo for DirectFile {
    fn write_all(&mut self, bytes: &[u8]) -> io::Result<()> {
        std::io::Write::write_all(&mut self.file, bytes)
    }

    fn read_exact_at(&mut self, offset: u64, len: usize) -> io::Result<Vec<u8>> {
        use std::io::{Read as _, Seek as _, SeekFrom};
        self.file.seek(SeekFrom::Start(offset))?;
        let mut bytes = vec![0; len];
        self.file.read_exact(&mut bytes)?;
        Ok(bytes)
    }

    fn sync_all(&mut self) -> io::Result<()> {
        self.file.sync_all()
    }

    fn file_len(&mut self) -> io::Result<u64> {
        Ok(self.file.metadata()?.len())
    }
}

#[allow(clippy::disallowed_methods)]
impl FileSystem for DirectFileSystem {
    fn read(&self, path: &Path) -> io::Result<Vec<u8>> {
        std::fs::read(path)
    }

    fn read_dir(&self, path: &Path) -> io::Result<Vec<HostDirEntry>> {
        std::fs::read_dir(path)?
            .map(|entry| {
                let entry = entry?;
                let file_type = entry.file_type()?;
                Ok(HostDirEntry {
                    path: entry.path(),
                    file_name: entry.file_name(),
                    is_dir: file_type.is_dir(),
                })
            })
            .collect()
    }

    fn metadata(&self, path: &Path) -> io::Result<HostMetadata> {
        let metadata = std::fs::metadata(path)?;
        let modified_unix_millis = metadata
            .modified()
            .ok()
            .and_then(|time| time.duration_since(UNIX_EPOCH).ok())
            .map(|duration| duration.as_millis() as i64)
            .unwrap_or(0);
        Ok(HostMetadata {
            len: metadata.len(),
            is_dir: metadata.is_dir(),
            is_file: metadata.is_file(),
            modified_unix_millis,
        })
    }

    fn create(&self, path: &Path) -> io::Result<HostFile> {
        Ok(HostFile::from_io(DirectFile {
            file: std::fs::File::create(path)?,
        }))
    }

    fn open(&self, path: &Path) -> io::Result<HostFile> {
        Ok(HostFile::from_io(DirectFile {
            file: std::fs::File::open(path)?,
        }))
    }

    fn write(&self, path: &Path, bytes: &[u8]) -> io::Result<()> {
        std::fs::write(path, bytes)
    }

    fn sync_all(&self, path: &Path) -> io::Result<()> {
        std::fs::File::open(path)?.sync_all()
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        std::fs::rename(from, to)
    }

    fn remove_file(&self, path: &Path) -> io::Result<()> {
        std::fs::remove_file(path)
    }

    fn remove_dir_all(&self, path: &Path) -> io::Result<()> {
        std::fs::remove_dir_all(path)
    }

    fn create_dir_all(&self, path: &Path) -> io::Result<()> {
        std::fs::create_dir_all(path)
    }
}

struct Inner {
    now_unix_millis: Arc<NowUnixMillis>,
    file_age: Arc<FileAge>,
    filesystem: Arc<dyn FileSystem>,
}

#[derive(Clone)]
pub struct LtxHost {
    inner: Arc<Inner>,
}

impl LtxHost {
    pub fn new<N, A>(now: N, age: A) -> Self // SHIELD
    where
        N: Fn() -> i64 + Send + Sync + 'static,
        A: Fn(&Path) -> io::Result<Duration> + Send + Sync + 'static,
    {
        Self {
            inner: Arc::new(Inner {
                now_unix_millis: Arc::new(now),
                file_age: Arc::new(age),
                filesystem: Arc::new(DirectFileSystem),
            }),
        }
    }

    pub fn with_filesystem(mut self, filesystem: Arc<dyn FileSystem>) -> Self {
        Arc::get_mut(&mut self.inner)
            .expect("a fresh LtxHost has one owner")
            .filesystem = filesystem;
        self
    }

    pub fn filesystem(&self) -> Arc<dyn FileSystem> {
        self.inner.filesystem.clone()
    }

    pub fn read(&self, path: &Path) -> io::Result<Vec<u8>> {
        self.inner.filesystem.read(path)
    }

    pub fn read_dir(&self, path: &Path) -> io::Result<Vec<HostDirEntry>> {
        self.inner.filesystem.read_dir(path)
    }

    pub fn metadata(&self, path: &Path) -> io::Result<HostMetadata> {
        self.inner.filesystem.metadata(path)
    }

    pub fn create(&self, path: &Path) -> io::Result<HostFile> {
        self.inner.filesystem.create(path)
    }

    pub fn open(&self, path: &Path) -> io::Result<HostFile> {
        self.inner.filesystem.open(path)
    }

    pub fn write(&self, path: &Path, bytes: &[u8]) -> io::Result<()> {
        self.inner.filesystem.write(path, bytes)
    }

    pub fn sync_all(&self, path: &Path) -> io::Result<()> {
        self.inner.filesystem.sync_all(path)
    }

    pub fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        self.inner.filesystem.rename(from, to)
    }

    pub fn remove_file(&self, path: &Path) -> io::Result<()> {
        self.inner.filesystem.remove_file(path)
    }

    pub fn remove_dir_all(&self, path: &Path) -> io::Result<()> {
        self.inner.filesystem.remove_dir_all(path)
    }

    pub fn create_dir_all(&self, path: &Path) -> io::Result<()> {
        self.inner.filesystem.create_dir_all(path)
    }

    pub fn now_unix_millis(&self) -> i64 {
        (self.inner.now_unix_millis)()
    }

    pub fn file_age(&self, path: &Path) -> io::Result<Duration> {
        (self.inner.file_age)(path)
    }
}

#[allow(clippy::disallowed_methods)]
impl Default for LtxHost {
    fn default() -> Self {
        Self::new(
            || {
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map(|duration| duration.as_millis() as i64)
                    .unwrap_or(0)
            },
            |path| {
                let modified = std::fs::metadata(path)?.modified()?;
                Ok(SystemTime::now()
                    .duration_since(modified)
                    .unwrap_or(Duration::ZERO))
            },
        )
    }
}
