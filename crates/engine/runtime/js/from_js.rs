// Lines that end in "SHIELD" are new or changed by Reactive Technologies LLC,
// Copyright 2026. What is new in them is under the PolyForm Shield License 1.0.0
// only: see LICENSE at the top of the repository. The other lines stay under the
// licenses that NOTICE and THIRD-PARTY-NOTICES.txt name.

use serde::de::DeserializeOwned; // SHIELD

pub(crate) fn value<T: DeserializeOwned>( // SHIELD
    scope: &mut v8::PinScope,
    json: v8::Local<v8::Value>, // SHIELD
) -> serde_json::Result<T> { // SHIELD
    text(&json.to_rust_string_lossy(scope)) // SHIELD
} // SHIELD

pub(crate) fn text<T: DeserializeOwned>(json: &str) -> serde_json::Result<T> { // SHIELD
    serde_json::from_str(json).or_else(|error| match whole_characters(json) { // SHIELD
        Some(whole) => serde_json::from_str(&whole), // SHIELD
        None => Err(error), // SHIELD
    }) // SHIELD
} // SHIELD

fn whole_characters(json: &str) -> Option<String> { // SHIELD
    let unit = |at: usize| u16::from_str_radix(json.get(at..at + 6)?.strip_prefix("\\u")?, 16).ok(); // SHIELD
    let mut whole = String::new(); // SHIELD
    let (mut copied, mut at) = (0, 0); // SHIELD
    while let Some(next) = json.as_bytes().get(at..).and_then(|rest| rest.iter().position(|byte| *byte == b'\\')) { // SHIELD
        at += next; // SHIELD
        match unit(at) { // SHIELD
            Some(0xd800..=0xdbff) if matches!(unit(at + 6), Some(0xdc00..=0xdfff)) => at += 12, // SHIELD
            Some(0xd800..=0xdfff) => { // SHIELD
                whole.push_str(&json[copied..at]); // SHIELD
                whole.push_str("\\ufffd"); // SHIELD
                at += 6; // SHIELD
                copied = at; // SHIELD
            } // SHIELD
            _ => at += 2, // SHIELD
        } // SHIELD
    } // SHIELD
    (copied > 0).then(|| whole + &json[copied..]) // SHIELD
} // SHIELD
