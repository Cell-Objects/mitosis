pub const RESERVED_CLASS: &str = "__KvNamespace";

pub const MAX_KEY_BYTES: usize = 512;
pub const MAX_VALUE_BYTES: usize = 25 * 1024 * 1024;

pub const MAX_INLINE_VALUE_BYTES: usize = 1024 * 1024;
pub const MAX_METADATA_BYTES: usize = 1024;
pub const MIN_EXPIRATION_TTL_MS: i64 = 60_000;
pub const MAX_BULK_KEYS: usize = 100;
pub const MAX_LIST_LIMIT: usize = 1000;

pub fn cell_name(namespace_id: &str, shard: u32) -> String {
    format!("{namespace_id}/{shard}")
}
