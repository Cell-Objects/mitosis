use std::io;
use thiserror::Error;

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, Error)]
pub enum Error {
    #[error("no snapshots available")]
    NoSnapshots,

    #[error("invalid replica, checksum mismatch")]
    ChecksumMismatch,

    #[error("ltx file corrupted")]
    LTXCorrupted,

    #[error("ltx file missing")]
    LTXMissing,

    #[error("transaction not available")]
    TxNotAvailable,

    #[error("{0}")]
    Ltx(#[from] Box<LTXError>),

    #[error("io error: {0}")]
    Io(#[from] io::Error),
    #[error("the object store refused the credential")]
    Forbidden,

    #[error("{0}")]
    Other(#[from] Box<dyn std::error::Error + Send + Sync>),
}

#[derive(Debug)]
pub struct LTXError {
    pub op: String,
    pub path: String,
    pub level: i32,
    pub min_txid: u64,
    pub max_txid: u64,
    pub err: Box<dyn std::error::Error + Send + Sync>,
    pub hint: String,
}

impl std::fmt::Display for LTXError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.path.is_empty() {
            write!(f, "{} ltx file: {}", self.op, self.err)
        } else {
            write!(f, "{} ltx file {}: {}", self.op, self.path, self.err)
        }
    }
}

impl std::error::Error for LTXError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.err.as_ref())
    }
}

impl LTXError {
    pub fn is_auto_recoverable(&self) -> bool {
        let err_ref: &dyn std::error::Error = self.err.as_ref();
        if chain_contains_not_found(err_ref) {
            return true;
        }
        if chain_contains::<LTXMissingMarker>(err_ref)
            || chain_contains_error_variant(err_ref, ErrorVariantKind::LTXMissing)
        {
            return true;
        }
        if chain_contains::<LTXCorruptedMarker>(err_ref)
            || chain_contains_error_variant(err_ref, ErrorVariantKind::LTXCorrupted)
            || chain_contains::<ChecksumMismatchMarker>(err_ref)
            || chain_contains_error_variant(err_ref, ErrorVariantKind::ChecksumMismatch)
        {
            return true;
        }
        false
    }
}

fn chain_contains<E: std::error::Error + 'static>(err: &(dyn std::error::Error + 'static)) -> bool {
    if err.downcast_ref::<E>().is_some() {
        return true;
    }
    if let Some(src) = err.source() {
        return chain_contains::<E>(src);
    }
    false
}

fn chain_contains_not_found(err: &(dyn std::error::Error + 'static)) -> bool {
    if let Some(io_err) = err.downcast_ref::<io::Error>() {
        if io_err.kind() == io::ErrorKind::NotFound {
            return true;
        }
    }
    if let Some(src) = err.source() {
        return chain_contains_not_found(src);
    }
    false
}

#[derive(Clone, Copy)]
enum ErrorVariantKind {
    LTXCorrupted,
    LTXMissing,
    ChecksumMismatch,
}

fn chain_contains_error_variant(
    err: &(dyn std::error::Error + 'static),
    kind: ErrorVariantKind,
) -> bool {
    if let Some(e) = err.downcast_ref::<Error>() {
        let matches = match kind {
            ErrorVariantKind::LTXCorrupted => matches!(e, Error::LTXCorrupted),
            ErrorVariantKind::LTXMissing => matches!(e, Error::LTXMissing),
            ErrorVariantKind::ChecksumMismatch => matches!(e, Error::ChecksumMismatch),
        };
        if matches {
            return true;
        }
    }
    if let Some(src) = err.source() {
        return chain_contains_error_variant(src, kind);
    }
    false
}

#[derive(Debug)]
struct LTXMissingMarker;
impl std::fmt::Display for LTXMissingMarker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ltx file missing")
    }
}
impl std::error::Error for LTXMissingMarker {}

#[derive(Debug)]
struct LTXCorruptedMarker;
impl std::fmt::Display for LTXCorruptedMarker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ltx file corrupted")
    }
}
impl std::error::Error for LTXCorruptedMarker {}

#[derive(Debug)]
struct ChecksumMismatchMarker;
impl std::fmt::Display for ChecksumMismatchMarker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("invalid replica, checksum mismatch")
    }
}
impl std::error::Error for ChecksumMismatchMarker {}

pub fn new_ltx_error(
    op: impl Into<String>,
    path: impl Into<String>,
    level: i32,
    min_txid: u64,
    max_txid: u64,
    err: Error,
) -> LTXError {
    let op = op.into();
    let path = path.into();

    let err_as_std: &dyn std::error::Error = &err;

    let (inner, hint): (Box<dyn std::error::Error + Send + Sync>, String) =
        if chain_contains_not_found(err_as_std) {
            let hint = "LTX file is missing. This can happen after VACUUM, manual checkpoint, \
                        or state corruption. Run 'litestream reset <db>' or delete the \
                        .sqlite-litestream directory and restart."
                .to_string();
            (
                Box::new(io::Error::new(io::ErrorKind::NotFound, err.to_string())),
                hint,
            )
        } else if matches!(&err, Error::LTXMissing)
            || chain_contains::<LTXMissingMarker>(err_as_std)
            || chain_contains_error_variant(err_as_std, ErrorVariantKind::LTXMissing)
        {
            let hint = "LTX file is missing. This can happen after VACUUM, manual checkpoint, \
                        or state corruption. Run 'litestream reset <db>' or delete the \
                        .sqlite-litestream directory and restart."
                .to_string();
            (Box::new(LTXMissingMarker), hint)
        } else if matches!(&err, Error::LTXCorrupted)
            || chain_contains::<LTXCorruptedMarker>(err_as_std)
            || chain_contains_error_variant(err_as_std, ErrorVariantKind::LTXCorrupted)
        {
            let hint = "LTX file is corrupted. Delete the .sqlite-litestream directory and \
                        restart to recover from replica."
                .to_string();
            (Box::new(LTXCorruptedMarker), hint)
        } else if matches!(&err, Error::ChecksumMismatch)
            || chain_contains::<ChecksumMismatchMarker>(err_as_std)
            || chain_contains_error_variant(err_as_std, ErrorVariantKind::ChecksumMismatch)
        {
            let hint = "LTX file is corrupted. Delete the .sqlite-litestream directory and \
                        restart to recover from replica."
                .to_string();
            (Box::new(ChecksumMismatchMarker), hint)
        } else {
            (Box::new(OpaqueError(err.to_string())), String::new())
        };

    LTXError {
        op,
        path,
        level,
        min_txid,
        max_txid,
        err: inner,
        hint,
    }
}

#[derive(Debug)]
struct OpaqueError(String);
impl std::fmt::Display for OpaqueError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for OpaqueError {}
