// Lines that end in "SHIELD" are new or changed by Reactive Technologies LLC,
// Copyright 2026. What is new in them is under the PolyForm Shield License 1.0.0
// only: see LICENSE at the top of the repository. The other lines stay under the
// licenses that NOTICE and THIRD-PARTY-NOTICES.txt name.

return (() => {

const abandoned = new FinalizationRegistry(__zlib_stream_drop); // SHIELD

function bytes(chunk) {
  if (ArrayBuffer.isView(chunk))
    return new Uint8Array(chunk.buffer, chunk.byteOffset,
                          chunk.byteLength);
  if (chunk instanceof ArrayBuffer) return new Uint8Array(chunk);
  throw new TypeError(
    'The provided value is not of type (ArrayBuffer or ' +
    'ArrayBufferView).');
}

function make(format, decompress) {
  format = String(format);
  if (format !== 'gzip' && format !== 'deflate' &&
      format !== 'deflate-raw')
    throw new TypeError(
      `Unsupported compression format: '${format}'`);
  const native = { id: __zlib_stream_new(format, decompress) }; // SHIELD
  abandoned.register(native, native.id); // SHIELD
  const push = (input, controller) => { // SHIELD
    const [out, taken] = __zlib_stream_push(native.id, input); // SHIELD
    if (out.byteLength) controller.enqueue(out);
    return input.subarray(taken); // SHIELD
  }; // SHIELD
  let wake = null; // SHIELD
  let cancelled = false;
  const pushRest = async (rest, controller) => { // SHIELD
    const { signal } = ts.writable._controller; // SHIELD
    signal.onabort = () => wake(); // SHIELD
    while (rest.byteLength) { // SHIELD
      await new Promise((resolve) => {
        wake = resolve; // SHIELD
        ts.readable._maybePull(); // SHIELD
      }); // SHIELD
      if (cancelled || signal.aborted) return; // SHIELD
      rest = push(rest, controller); // SHIELD
    } // SHIELD
  }; // SHIELD
  const ts = new TransformStream({
    transform(chunk, controller) {
      const rest = push(bytes(chunk), controller); // SHIELD
      if (rest.byteLength) // SHIELD
        return pushRest(rest.slice(), controller); // SHIELD
    },
    flush(controller) {
      const out = __zlib_stream_end(native.id); // SHIELD
      if (out.byteLength) controller.enqueue(out);
    },
    cancel() {
      __zlib_stream_drop(native.id); // SHIELD
      cancelled = true;
      wake?.();
    },
  });
  ts.readable._pullFn = () => wake?.(); // SHIELD
  ts.readable._cancelRejectsReads = true;
  return ts;
}

class CompressionStream {
  constructor(format) {
    const ts = make(format, false);
    this.readable = ts.readable;
    this.writable = ts.writable;
  }
}

class DecompressionStream {
  constructor(format) {
    const ts = make(format, true);
    this.readable = ts.readable;
    this.writable = ts.writable;
  }
}

for (const [cls, name] of [
  [CompressionStream, 'CompressionStream'],
  [DecompressionStream, 'DecompressionStream'],
])
  Object.defineProperty(cls.prototype, Symbol.toStringTag,
                        { value: name, configurable: true });

return { CompressionStream, DecompressionStream };
})()
