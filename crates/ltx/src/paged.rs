// Lines that end in "SHIELD" are new or changed by Reactive Technologies LLC,
// Copyright 2026. What is new in them is under the PolyForm Shield License 1.0.0
// only: see LICENSE at the top of the repository. The other lines stay under the
// licenses that NOTICE and THIRD-PARTY-NOTICES.txt name.

use crate::error::Result;

pub fn decode_page_frame_at(bytes: &[u8], page_size: u32) -> Result<(u32, Vec<u8>, usize)> { // SHIELD
    let (header, page, len) = crate::codec::decode_page_frame_at(bytes, page_size as usize)?; // SHIELD
    Ok((header.pgno, page, len)) // SHIELD
} // SHIELD
