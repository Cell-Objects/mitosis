// Lines that end in "SHIELD" are new or changed by Reactive Technologies LLC,
// Copyright 2026. What is new in them is under the PolyForm Shield License 1.0.0
// only: see LICENSE at the top of the repository. The other lines stay under the
// licenses that NOTICE and THIRD-PARTY-NOTICES.txt name.

use super::*;

const MAX_OUTPUT: usize = 32 * 1024 * 1024; // SHIELD

#[derive(Debug)]
struct TooLarge(usize); // SHIELD

impl std::fmt::Display for TooLarge { // SHIELD
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Cannot create a Buffer larger than {} bytes", self.0)?; // SHIELD
        if self.0 == MAX_OUTPUT { // SHIELD
            write!( // SHIELD
                f, // SHIELD
                ": one call of node:zlib decompresses at most 32 MiB, a DecompressionStream more" // SHIELD
            )?; // SHIELD
        } // SHIELD
        Ok(()) // SHIELD
    }
}

impl std::error::Error for TooLarge {} // SHIELD

fn read_capped(mut decoder: impl std::io::Read, limit: usize) -> Result<Vec<u8>> { // SHIELD
    let mut out = Vec::new();
    let mut chunk = [0; 16 * 1024]; // SHIELD
    loop { // SHIELD
        let n = decoder.read(&mut chunk)?; // SHIELD
        if n == 0 { // SHIELD
            return Ok(out);
        }
        let room = limit - out.len(); // SHIELD
        if n > room { // SHIELD
            return Err(TooLarge(limit).into()); // SHIELD
        } // SHIELD
        if n > out.capacity() - out.len() { // SHIELD
            out.reserve_exact(out.len().max(n).min(room)); // SHIELD
        } // SHIELD
        out.extend_from_slice(&chunk[..n]); // SHIELD
    } // SHIELD
} // SHIELD

fn one_shot(mode: &str, bytes: &[u8], limit: usize) -> Result<Vec<u8>> { // SHIELD
    use std::io::Write;
    match mode {
        "gzip" => {
            let mut encoder =
                flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
            encoder.write_all(bytes)?;
            Ok(encoder.finish()?)
        }
        "gunzip" => read_capped(flate2::read::GzDecoder::new(bytes), limit), // SHIELD
        "deflate" => {
            let mut encoder =
                flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::default());
            encoder.write_all(bytes)?;
            Ok(encoder.finish()?)
        }
        "inflate" => read_capped(flate2::read::ZlibDecoder::new(bytes), limit), // SHIELD
        "deflateRaw" => {
            let mut encoder =
                flate2::write::DeflateEncoder::new(Vec::new(), flate2::Compression::default());
            encoder.write_all(bytes)?;
            Ok(encoder.finish()?)
        }
        "inflateRaw" => read_capped(flate2::read::DeflateDecoder::new(bytes), limit), // SHIELD
        _ => Err(anyhow!("unsupported zlib operation")),
    }
}

pub(super) fn op_zlib(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    rv: v8::ReturnValue<v8::Value>,
) {
    let mode = args.get(0).to_rust_string_lossy(scope);
    let bytes = view_bytes(args.get(1)).unwrap_or_default();
    let limit = match v8::Local::<v8::Number>::try_from(args.get(2)) { // SHIELD
        Ok(asked) if asked.value() >= 1.0 => MAX_OUTPUT.min(asked.value() as usize), // SHIELD
        _ => MAX_OUTPUT, // SHIELD
    }; // SHIELD
    match one_shot(&mode, &bytes, limit) { // SHIELD
        Ok(bytes) => webcrypto_return_bytes(scope, rv, &bytes),
        Err(error) if error.is::<TooLarge>() => { // SHIELD
            let message = v8::String::new(scope, &error.to_string()).unwrap();
            let exception = v8::Exception::range_error(scope, message); // SHIELD
            let name = v8::String::new(scope, "code").unwrap(); // SHIELD
            let code = v8::String::new(scope, "ERR_BUFFER_TOO_LARGE").unwrap(); // SHIELD
            if let Ok(object) = v8::Local::<v8::Object>::try_from(exception) { // SHIELD
                object.set(scope, name.into(), code.into()); // SHIELD
            } // SHIELD
            scope.throw_exception(exception);
        }
        Err(error) => {
            let message = v8_strings::words(scope, &format!("zlib: {error}")); // SHIELD
            let exception = v8::Exception::error(scope, message);
            scope.throw_exception(exception);
        }
    }
}

enum ZlibStream {
    GzipEncode(flate2::write::GzEncoder<Vec<u8>>),
    GzipDecode(flate2::write::GzDecoder<Vec<u8>>),
    ZlibEncode(flate2::write::ZlibEncoder<Vec<u8>>),
    ZlibDecode(flate2::write::ZlibDecoder<Vec<u8>>),
    RawEncode(flate2::write::DeflateEncoder<Vec<u8>>),
    RawDecode(flate2::write::DeflateDecoder<Vec<u8>>),
}

macro_rules! zlib_each {
    ($stream:expr, $w:ident => $body:expr) => {
        match $stream {
            ZlibStream::GzipEncode($w) => $body,
            ZlibStream::GzipDecode($w) => $body,
            ZlibStream::ZlibEncode($w) => $body,
            ZlibStream::ZlibDecode($w) => $body,
            ZlibStream::RawEncode($w) => $body,
            ZlibStream::RawDecode($w) => $body,
        }
    };
}

const PIECE: usize = MAX_OUTPUT / 2; // SHIELD

impl ZlibStream {
    fn new(format: &str, decompress: bool) -> Option<ZlibStream> {
        use flate2::write as z;
        let level = flate2::Compression::default();
        let sink = Vec::new;
        Some(match (format, decompress) {
            ("gzip", false) => Self::GzipEncode(z::GzEncoder::new(sink(), level)),
            ("gzip", true) => Self::GzipDecode(z::GzDecoder::new(sink())),
            ("deflate", false) => Self::ZlibEncode(z::ZlibEncoder::new(sink(), level)),
            ("deflate", true) => Self::ZlibDecode(z::ZlibDecoder::new(sink())),
            ("deflate-raw", false) => Self::RawEncode(z::DeflateEncoder::new(sink(), level)),
            ("deflate-raw", true) => Self::RawDecode(z::DeflateDecoder::new(sink())),
            _ => return None,
        })
    }

    fn native_bytes(&self) -> i64 { // SHIELD
        const ENCODER: i64 = 256 * 1024; // SHIELD
        const DECODER: i64 = 48 * 1024; // SHIELD
        if self.decompress() {
            DECODER
        } else {
            ENCODER
        }
    }

    fn decompress(&self) -> bool {
        matches!(
            self,
            Self::GzipDecode(_) | Self::ZlibDecode(_) | Self::RawDecode(_)
        )
    }

    fn failure(&self) -> &'static str {
        if self.decompress() {
            "Decompression failed."
        } else {
            "Compression failed."
        }
    }

    fn push(&mut self, input: &[u8]) -> Result<(Vec<u8>, usize)> { // SHIELD
        use std::io::Write;
        const ENCODER_CHUNK: usize = 32 * 1024;
        let failure = self.failure();
        let (held, piece) = if self.decompress() { // SHIELD
            (0, PIECE) // SHIELD
        } else { // SHIELD
            (ENCODER_CHUNK, usize::MAX) // SHIELD
        }; // SHIELD
        let mut taken = 0; // SHIELD
        zlib_each!(self, w => {
            while taken < input.len() && w.get_ref().len() < piece { // SHIELD
                let n = w.write(&input[taken..]).map_err(|_| anyhow!(failure))?; // SHIELD
                if n == 0 { return Err(anyhow!(failure)); }
                taken += n;
            }
            if w.get_ref().len() < held { return Ok((Vec::new(), taken)); } // SHIELD
            Ok((std::mem::take(w.get_mut()), taken)) // SHIELD
        })
    }

    fn finish(self) -> Result<Vec<u8>> {
        let failure = self.failure();
        zlib_each!(self, w => w.finish().map_err(|_| anyhow!(failure)))
    }
}

#[derive(Default)]
struct ZlibStreams(HashMap<u64, ZlibStream>); // SHIELD

static ZLIB_STREAM_NEXT: AtomicU64 = AtomicU64::new(1);

fn zlib_streams<'a>(scope: &'a mut v8::PinScope) -> &'a mut HashMap<u64, ZlibStream> { // SHIELD
    if scope.get_slot::<ZlibStreams>().is_none() { // SHIELD
        scope.set_slot(ZlibStreams::default()); // SHIELD
    }
    &mut scope.get_slot_mut::<ZlibStreams>().expect("just set").0 // SHIELD
}

fn zlib_stream_id(scope: &mut v8::PinScope, id: v8::Local<v8::Value>) -> u64 { // SHIELD
    id.integer_value(scope).unwrap_or(0) as u64 // SHIELD
} // SHIELD


fn zlib_stream_take(scope: &mut v8::PinScope, id: u64) -> Option<ZlibStream> { // SHIELD
    let stream = zlib_streams(scope).remove(&id)?; // SHIELD
    scope.adjust_amount_of_external_allocated_memory(-stream.native_bytes()); // SHIELD
    Some(stream) // SHIELD
} // SHIELD

fn zlib_stream_throw(scope: &mut v8::PinScope, error: &anyhow::Error) { // SHIELD
    let message = v8_strings::words(scope, &error.to_string()); // SHIELD
    let exception = v8::Exception::type_error(scope, message);
    scope.throw_exception(exception);
}

pub(super) fn op_zlib_stream_new(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let format = args.get(0).to_rust_string_lossy(scope);
    let decompress = args.get(1).boolean_value(scope);
    let Some(stream) = ZlibStream::new(&format, decompress) else { // SHIELD
        return super::loader_throw(scope, "the compression format is not supported"); // SHIELD
    }; // SHIELD
    let id = ZLIB_STREAM_NEXT.fetch_add(1, Ordering::Relaxed);
    scope.adjust_amount_of_external_allocated_memory(stream.native_bytes()); // SHIELD
    zlib_streams(scope).insert(id, stream); // SHIELD
    rv.set(v8::Number::new(scope, id as f64).into());
}

pub(super) fn op_zlib_stream_push(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let id = zlib_stream_id(scope, args.get(0)); // SHIELD
    let bytes = view_bytes(args.get(1)).unwrap_or_default();
    let result = match zlib_streams(scope).get_mut(&id) { // SHIELD
        Some(stream) => stream.push(&bytes), // SHIELD
        None => Err(anyhow!("zlib stream already closed")), // SHIELD
    }; // SHIELD
    if result.is_err() {
        zlib_stream_take(scope, id); // SHIELD
    } // SHIELD
    match result {
        Ok((out, taken)) => { // SHIELD
            let out = bytes_value(scope, out); // SHIELD
            let taken = v8::Number::new(scope, taken as f64).into(); // SHIELD
            rv.set(v8::Array::new_with_elements(scope, &[out, taken]).into()); // SHIELD
        }
        Err(error) => zlib_stream_throw(scope, &error), // SHIELD
    } // SHIELD
}

pub(super) fn op_zlib_stream_end(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    rv: v8::ReturnValue<v8::Value>,
) {
    let id = zlib_stream_id(scope, args.get(0)); // SHIELD
    let result = zlib_stream_take(scope, id) // SHIELD
        .ok_or_else(|| anyhow!("zlib stream already closed"));
    match result.and_then(ZlibStream::finish) { // SHIELD
        Ok(bytes) => webcrypto_return_bytes(scope, rv, &bytes),
        Err(error) => zlib_stream_throw(scope, &error), // SHIELD
    } // SHIELD
}

pub(super) fn op_zlib_stream_drop(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let id = zlib_stream_id(scope, args.get(0)); // SHIELD
    zlib_stream_take(scope, id); // SHIELD
} // SHIELD
