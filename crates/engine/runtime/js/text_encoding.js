(function () {
    const _tdLabel = $$textDecoderLabel;
    const _tdNew = $$textDecoderNew;
    const _tdDecode = $$textDecoderDecode;
    const _tdDecodeOnce = $$textDecoderDecodeOnce;
    const _tdFree = $$textDecoderFree;
    let _tdRegistry;
    const _tdTrack = (target, id) => {
        if (_tdRegistry === undefined) {
            _tdRegistry =
                typeof FinalizationRegistry === 'function'
                    ? new FinalizationRegistry(_tdFree)
                    : null;
        }
        _tdRegistry?.register(target, id);
    };
    globalThis.TextEncoder = class TextEncoder {
        get encoding() { return 'utf-8'; }
        encode(s = '') {
            s = String(s);
            const buf = new Uint8Array(s.length * 4);
            let w = 0;
            for (let i = 0; i < s.length; ) {
                let c = s.charCodeAt(i);
                if (c >= 0xD800 && c <= 0xDBFF &&
                    i + 1 < s.length) {
                    const trail = s.charCodeAt(i + 1);
                    if (trail >= 0xDC00 &&
                        trail <= 0xDFFF) {
                        c = ((c - 0xD800) << 10) +
                            (trail - 0xDC00) + 0x10000;
                    } else { c = 0xFFFD; }
                } else if (c >= 0xD800 && c <= 0xDFFF) {
                    c = 0xFFFD;
                }
                if (c < 0x80) {
                    buf[w++] = c;
                } else if (c < 0x800) {
                    buf[w++] = 0xc0 | (c >> 6);
                    buf[w++] = 0x80 | (c & 0x3f);
                } else if (c < 0x10000) {
                    buf[w++] = 0xe0 | (c >> 12);
                    buf[w++] = 0x80 | ((c>>6) & 0x3f);
                    buf[w++] = 0x80 | (c & 0x3f);
                } else {
                    buf[w++] = 0xf0 | (c >> 18);
                    buf[w++] = 0x80|((c>>12) & 0x3f);
                    buf[w++] = 0x80|((c>>6) & 0x3f);
                    buf[w++] = 0x80 | (c & 0x3f);
                }
                i += c > 0xffff ? 2 : 1;
            }
            return buf.slice(0, w);
        }
        encodeInto(source, destination) {
            if (!(destination instanceof Uint8Array))
                throw new TypeError(
                    'encodeInto requires Uint8Array');
            source = String(source);
            let read = 0, written = 0;
            for (let i = 0; i < source.length; ) {
                let c = source.charCodeAt(i);
                if (c >= 0xD800 && c <= 0xDBFF &&
                    i + 1 < source.length) {
                    const trail =
                        source.charCodeAt(i + 1);
                    if (trail >= 0xDC00 &&
                        trail <= 0xDFFF) {
                        c = ((c - 0xD800) << 10) +
                            (trail - 0xDC00) + 0x10000;
                    } else {
                        c = 0xFFFD;
                    }
                } else if (c >= 0xD800 && c <= 0xDFFF) {
                    c = 0xFFFD;
                }
                let bytes;
                if (c < 0x80) bytes = 1;
                else if (c < 0x800) bytes = 2;
                else if (c < 0x10000) bytes = 3;
                else bytes = 4;
                if (written + bytes > destination.length)
                    break;
                if (bytes === 1) {
                    destination[written++] = c;
                } else if (bytes === 2) {
                    destination[written++] =
                        0xc0 | (c >> 6);
                    destination[written++] =
                        0x80 | (c & 0x3f);
                } else if (bytes === 3) {
                    destination[written++] =
                        0xe0 | (c >> 12);
                    destination[written++] =
                        0x80 | ((c >> 6) & 0x3f);
                    destination[written++] =
                        0x80 | (c & 0x3f);
                } else {
                    destination[written++] =
                        0xf0 | (c >> 18);
                    destination[written++] =
                        0x80 | ((c >> 12) & 0x3f);
                    destination[written++] =
                        0x80 | ((c >> 6) & 0x3f);
                    destination[written++] =
                        0x80 | (c & 0x3f);
                }
                i += c > 0xffff ? 2 : 1;
                read = i;
            }
            return { read, written };
        }
    };
    globalThis.TextDecoder = class TextDecoder {
        #encoding;
        #fatal;
        #ignoreBOM;
        #nativeId;
        constructor(label = 'utf-8', options = {}) {
            label = String(label)
                .replace(/^[\t\n\f\r ]+|[\t\n\f\r ]+$/g, '')
                .toLowerCase();
            const aliases = {
                'utf-8': 'utf-8', 'utf8': 'utf-8',
                'unicode-1-1-utf-8': 'utf-8',
                'unicode11utf8': 'utf-8',
                'unicode20utf8': 'utf-8',
                'x-unicode20utf8': 'utf-8',
                'utf-16le': 'utf-16le',
                'utf-16': 'utf-16le',
                'ucs-2': 'utf-16le',
                'unicode': 'utf-16le',
                'unicodefeff': 'utf-16le',
                'iso-10646-ucs-2': 'utf-16le',
                'csunicode': 'utf-16le',
                'utf-16be': 'utf-16be',
                'unicodefffe': 'utf-16be',
            };
            let enc = aliases[label];
            if (!enc) {
                const name = _tdLabel(label);
                if (name === undefined) throw new RangeError(
                    `The encoding label` +
                    ` '${label}' is invalid.`
                );
                enc = aliases[name] ?? name;
            }
            this.#encoding = enc;
            this.#fatal = !!options.fatal;
            this.#ignoreBOM = !!options.ignoreBOM;
        }
        get encoding() { return this.#encoding; }
        get fatal() { return this.#fatal; }
        get ignoreBOM() { return this.#ignoreBOM; }
        decode(input, options = {}) {
            const stream = !!options.stream;
            let b;
            if (input == null) {
                b = new Uint8Array(0);
            } else if (input instanceof ArrayBuffer) {
                b = new Uint8Array(input);
            } else if (ArrayBuffer.isView(input)) {
                b = new Uint8Array(
                    input.buffer,
                    input.byteOffset,
                    input.byteLength,
                );
            } else {
                throw new TypeError(
                    "TextDecoder.decode: input must be"
                    + " a BufferSource",
                );
            }
            return this._decodeNative(b, stream);
        }
        _decodeNative(b, stream) {
            let id = this.#nativeId;
            if (id === undefined && !stream) {
                return _tdDecodeOnce(
                    this.#encoding, b, this.#fatal,
                    this.#ignoreBOM);
            }
            if (id === undefined) {
                id = _tdNew(this.#encoding, this.#ignoreBOM);
                this.#nativeId = id;
                _tdTrack(this, id);
            } else if (!stream) {
                this.#nativeId = undefined;
            }
            try {
                return _tdDecode(id, b, this.#fatal, !stream);
            } catch (e) {
                this.#nativeId = undefined;
                throw e;
            }
        }
    };
    Object.defineProperty(globalThis.TextEncoder.prototype,
      Symbol.toStringTag,
      { value: 'TextEncoder', configurable: true });
    Object.defineProperty(globalThis.TextDecoder.prototype,
      Symbol.toStringTag,
      { value: 'TextDecoder', configurable: true });
})();
