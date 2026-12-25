pub const RESERVED_CLASS: &str = "__KvNamespace";

pub const MAX_KEY_BYTES: usize = 512;
pub const MAX_VALUE_BYTES: usize = 25 * 1024 * 1024;

pub const MAX_INLINE_VALUE_BYTES: usize = 1024 * 1024;
pub const MAX_METADATA_BYTES: usize = 1024;
pub const MIN_EXPIRATION_TTL_MS: i64 = 60_000;
pub const MAX_BULK_KEYS: usize = 100;
pub const MAX_LIST_LIMIT: usize = 1000;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BlobRef<'a> {
    Legacy { digest: &'a str },
    V2 { epoch: u64, digest: &'a str },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BlobRefError {
    Shape,
    Version,
    Epoch,
    Digest,
}

impl std::fmt::Display for BlobRefError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            BlobRefError::Shape => "the KV blob reference has an invalid shape",
            BlobRefError::Version => "the KV blob reference has an unknown version",
            BlobRefError::Epoch => "the KV blob reference has an invalid epoch",
            BlobRefError::Digest => "the KV blob reference has an invalid digest",
        })
    }
}

impl std::error::Error for BlobRefError {}

impl<'a> BlobRef<'a> {
    pub fn parse(reference: &'a str) -> Result<Self, BlobRefError> {
        if !reference.contains(':') {
            validate_blob_digest(reference)?;
            return Ok(Self::Legacy { digest: reference });
        }
        let mut parts = reference.split(':');
        let version = parts.next();
        let epoch = parts.next();
        let digest = parts.next();
        if parts.next().is_some() {
            return Err(BlobRefError::Shape);
        }
        if version != Some("v2") {
            return Err(BlobRefError::Version);
        }
        let (Some(epoch), Some(digest)) = (epoch, digest) else {
            return Err(BlobRefError::Shape);
        };
        Ok(Self::V2 {
            epoch: parse_blob_epoch(epoch)?,
            digest: validate_blob_digest(digest)?,
        })
    }

    pub fn v2(epoch: u64, digest: &'a str) -> Result<Self, BlobRefError> {
        if epoch == 0 {
            return Err(BlobRefError::Epoch);
        }
        Ok(Self::V2 {
            epoch,
            digest: validate_blob_digest(digest)?,
        })
    }

    pub fn parse_object_suffix(suffix: &'a str) -> Result<Self, BlobRefError> {
        let mut parts = suffix.split('/');
        let epoch = parts.next();
        let digest = parts.next();
        if parts.next().is_some() {
            return Err(BlobRefError::Shape);
        }
        let (Some(epoch), Some(digest)) = (epoch, digest) else {
            return Err(BlobRefError::Shape);
        };
        Ok(Self::V2 {
            epoch: parse_blob_epoch(epoch)?,
            digest: validate_blob_digest(digest)?,
        })
    }

    pub fn digest(self) -> &'a str {
        match self {
            Self::Legacy { digest } | Self::V2 { digest, .. } => digest,
        }
    }

    pub fn epoch(self) -> Option<u64> {
        match self {
            Self::Legacy { .. } => None,
            Self::V2 { epoch, .. } => Some(epoch),
        }
    }

    pub fn encode(self) -> String {
        match self {
            Self::Legacy { digest } => digest.to_string(),
            Self::V2 { epoch, digest } => format!("v2:e{epoch}:{digest}"),
        }
    }

    pub fn object_key(self, cell: &str) -> String {
        match self {
            Self::Legacy { digest } => format!("kv/blobs/{cell}/{digest}"),
            Self::V2 { epoch, digest } => {
                format!("kv/blobs-v2/{cell}/e{epoch}/{digest}")
            }
        }
    }

    pub fn v2_object_prefix(cell: &str) -> String {
        format!("kv/blobs-v2/{cell}/")
    }

    pub fn readable_by(self, activation_epoch: u64) -> bool {
        self.epoch().is_none_or(|epoch| epoch <= activation_epoch)
    }

    pub fn writable_by(self, activation_epoch: u64) -> bool {
        self.epoch() == Some(activation_epoch)
    }

    pub fn collectable_by(self, collector_epoch: u64) -> bool {
        self.epoch().is_some_and(|epoch| epoch <= collector_epoch)
    }
}

fn validate_blob_digest(digest: &str) -> Result<&str, BlobRefError> {
    (digest.len() == 64
        && digest
            .as_bytes()
            .iter()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase()))
    .then_some(digest)
    .ok_or(BlobRefError::Digest)
}

fn parse_blob_epoch(epoch: &str) -> Result<u64, BlobRefError> {
    let digits = epoch.strip_prefix('e').ok_or(BlobRefError::Epoch)?;
    if digits.is_empty() || digits.starts_with('0') {
        return Err(BlobRefError::Epoch);
    }
    digits
        .parse::<u64>()
        .ok()
        .filter(|epoch| *epoch > 0)
        .ok_or(BlobRefError::Epoch)
}

pub const SHARDS: u32 = 1;

pub fn shard_of(key: &str, shards: u32) -> u32 {
    debug_assert!(shards > 0, "a namespace has at least one shard");
    const OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
    const PRIME: u64 = 0x0000_0100_0000_01b3;
    let mut hash = OFFSET;
    for byte in key.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(PRIME);
    }
    (hash % u64::from(shards.max(1))) as u32
}

pub fn cell_name(namespace_id: &str, shard: u32) -> String {
    format!("{namespace_id}/{shard}")
}

pub fn list_limit(requested: Option<i64>) -> usize {
    match requested {
        Some(limit) if limit > 0 => (limit as usize).min(MAX_LIST_LIMIT),
        _ => MAX_LIST_LIMIT,
    }
}
