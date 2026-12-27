// Lines that end in "SHIELD" are new or changed by Reactive Technologies LLC,
// Copyright 2026. What is new in them is under the PolyForm Shield License 1.0.0
// only: see LICENSE at the top of the repository. The other lines stay under the
// licenses that NOTICE and THIRD-PARTY-NOTICES.txt name.

use std::io;
use thiserror::Error;

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, Error)]
pub enum Error {
    #[error("invalid replica, checksum mismatch")]
    ChecksumMismatch,

    #[error("ltx file corrupted")]
    LTXCorrupted,

    #[error("{0}")]
    Ltx(#[from] Box<LTXError>),

    #[error("io error: {0}")]
    Io(#[from] io::Error),

    #[error("{0}")]
    Other(#[from] Box<dyn std::error::Error + Send + Sync>),
}

#[derive(Debug, Error)]
#[error("{op} ltx file {path}: {err}")] // SHIELD
pub struct LTXError {
    pub op: &'static str, // SHIELD
    pub path: String,
    #[source]
    pub err: Error, // SHIELD
} // SHIELD

impl LTXError {
    pub(crate) fn error(op: &'static str, path: &str, err: impl Into<Error>) -> Error { // SHIELD
        Error::Ltx(Box::new(LTXError { // SHIELD
            op, // SHIELD
            path: path.to_string(),
            err: err.into(), // SHIELD
        })) // SHIELD
    } // SHIELD
} // SHIELD
