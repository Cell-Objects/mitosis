// Lines that end in "SHIELD" are new or changed by Reactive Technologies LLC,
// Copyright 2026. What is new in them is under the PolyForm Shield License 1.0.0
// only: see LICENSE at the top of the repository. The other lines stay under the
// licenses that NOTICE and THIRD-PARTY-NOTICES.txt name.

function __bodyBytes(body) {
  if (body == null) return new Uint8Array();
  if (body && body.__cellobjectsBodyBytes instanceof Uint8Array)
    return body.__cellobjectsBodyBytes.slice();
  if (body instanceof ArrayBuffer) return new Uint8Array(body.slice(0));
  if (ArrayBuffer.isView(body))
    return new Uint8Array(body.buffer, body.byteOffset, body.byteLength).slice();
  return new TextEncoder().encode(String(body));
}
function __typedBody(body) {
  if (body == null || typeof body !== "object") return null;
  if (globalThis.Blob && body instanceof Blob)
    return { bytes: body._bytes.slice(), type: body.type };
  if (globalThis.FormData && body instanceof FormData)
    return __multipartBody(body);
  if (globalThis.URLSearchParams && body instanceof URLSearchParams)
    return {
      bytes: new TextEncoder().encode(String(body)),
      type: "application/x-www-form-urlencoded;charset=UTF-8",
    };
  return null;
}
function __mimeEscape(value) {
  value = String(value);
  if (value.endsWith("\\"))
    throw new TypeError("Name or filename can't end with backslash");
  return value
    .replace(/\n/g, "%0A").replace(/\r/g, "%0D").replace(/"/g, "%22");
}
function __multipartBody(form) {
  const random = new Uint8Array(16);
  if (globalThis.crypto && crypto.getRandomValues) crypto.getRandomValues(random);
  else for (let i = 0; i < random.length; i++)
    random[i] = Math.floor(Math.random() * 256);
  const boundary = "----cellobjectsFormBoundary" +
    Array.from(random, (byte) => byte.toString(16).padStart(2, "0")).join("");
  const encoder = new TextEncoder();
  const chunks = [];
  for (const [name, value] of form) {
    let header = `--${boundary}\r\nContent-Disposition: form-data; name="${
      __mimeEscape(name)
    }"`;
    if (value instanceof Blob) {
      header += `; filename="${__mimeEscape(value.name)}"`;
      header += `\r\nContent-Type: ${value.type || "application/octet-stream"}`;
    }
    chunks.push(encoder.encode(`${header}\r\n\r\n`));
    chunks.push(value instanceof Blob ? value._bytes : encoder.encode(value));
    chunks.push(encoder.encode("\r\n"));
  }
  chunks.push(encoder.encode(`--${boundary}--\r\n`));
  let total = 0;
  for (const chunk of chunks) total += chunk.byteLength;
  const bytes = new Uint8Array(total);
  let offset = 0;
  for (const chunk of chunks) {
    bytes.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return { bytes, type: `multipart/form-data; boundary=${boundary}` };
}
function __chunkBytes(chunk) {
  if (chunk instanceof ArrayBuffer) return new Uint8Array(chunk);
  if (ArrayBuffer.isView(chunk))
    return new Uint8Array(
      chunk.buffer, chunk.byteOffset, chunk.byteLength);
  throw new TypeError(
    "Iterable bodies must produce ArrayBuffer or " +
    "ArrayBufferView chunks");
}
function __iterableBody(body) {
  if (body instanceof ArrayBuffer || ArrayBuffer.isView(body))
    return null;
  const asyncIter = body[Symbol.asyncIterator];
  if (typeof asyncIter === "function") {
    const iterator = asyncIter.call(body);
    return new ReadableStream({
      async pull(controller) {
        const result = await iterator.next();
        if (result.done) { controller.close(); return; }
        controller.enqueue(__chunkBytes(result.value));
      },
      cancel(reason) {
        if (typeof iterator.return === "function")
          iterator.return(reason);
      },
    }, { highWaterMark: 0 });
  }
  if (!Array.isArray(body) &&
      (body.toString !== Object.prototype.toString ||
       body[Symbol.toPrimitive] !== undefined))
    return null;
  if (typeof body[Symbol.iterator] !== "function") return null;
  const chunks = [];
  let length = 0;
  for (const chunk of body) {
    if (!(chunk instanceof ArrayBuffer) && !ArrayBuffer.isView(chunk))
      return null;
    const view = __chunkBytes(chunk);
    chunks.push(view);
    length += view.byteLength;
  }
  const bytes = new Uint8Array(length);
  let offset = 0;
  for (const view of chunks) {
    bytes.set(view, offset);
    offset += view.byteLength;
  }
  return bytes;
}
async function __drainBody(target) {
  const chunks = [];
  let length = 0;
  const reader = target.body.getReader();
  for (;;) {
    const result = await reader.read();
    if (result.done) break;
    chunks.push(result.value);
    length += result.value.byteLength;
  }
  const bytes = new Uint8Array(length);
  let offset = 0;
  for (const chunk of chunks) {
    bytes.set(chunk, offset);
    offset += chunk.byteLength;
  }
  target._bodyBytes = bytes;
  target._body = undefined;
  return bytes;
}
class CellObjectsBodyStream extends ReadableStream {
  constructor(owner) {
    if (!(owner instanceof globalThis.Request) &&
        !__isResponse(owner)) // SHIELD
      throw new TypeError("CellObjectsBodyStream requires a buffered body owner");
    const bytes = owner._bodyBytes;
    if (!(bytes instanceof Uint8Array))
      throw new TypeError("CellObjectsBodyStream owner requires buffered body bytes");
    const st = { bytes, off: 0 };
    super({
      pull(controller) {
        if (st.off >= st.bytes.byteLength) {
          controller.close();
          return;
        }
        const end = Math.min(st.off + 64 * 1024, st.bytes.byteLength);
        controller.enqueue(st.bytes.subarray(st.off, end));
        st.off = end;
      },
    }, { highWaterMark: 0 });
    this._st = st;
    this.__cellobjectsBodyBytes = bytes;
    this._expectedLength = bytes.byteLength;
  }
  get __cellobjectsBodyText() { return new TextDecoder().decode(this.__cellobjectsBodyBytes); }
  getReader(options) {
    if (options !== undefined && options !== null &&
        options.mode !== undefined) {
      if (String(options.mode) !== "byob")
        throw new TypeError(`Invalid reader mode '${options.mode}'`);
      if (this._ictl === undefined)
        this._ictl = ReadableStreamBYOBReader._buffered(this._st);
      return new ReadableStreamBYOBReader(this);
    }
    return super.getReader(options);
  }
  _cancel(reason) {
    this._cancelled = true;
    return super._cancel(reason);
  }
}
class CellObjectsHttpBodyStream extends ReadableStream {
  constructor(streamId, abort) { // SHIELD
    const id = Number(streamId);
    let unwatch;
    super({
      async pull(controller) {
        let chunk;
        try {
          chunk = await __http_stream_read(id); // SHIELD
        } catch (error) {
          unwatch?.(); // SHIELD
          throw error; // SHIELD
        } // SHIELD
        if (typeof chunk === "string") {
          unwatch?.(); // SHIELD
          controller.close();
        } else controller.enqueue(chunk); // SHIELD
      },
      cancel() {
        unwatch?.(); // SHIELD
        __http_stream_cancel(id);
      },
    }, { highWaterMark: 0 });
    this.__cellobjectsStreamId = id;
    if (abort == null) return; // SHIELD
    const { signal, withdraw } = abort; // SHIELD
    const onAbort = () => {
      unwatch = undefined; // SHIELD
      withdraw(); // SHIELD
      __http_stream_cancel(id); // SHIELD
      this._controller.error(signal.reason); // SHIELD
    };
    if (signal.aborted) {
      onAbort();
      return;
    }
    signal.addEventListener("abort", onAbort, { once: true });
    unwatch = () => { // SHIELD
      unwatch = undefined; // SHIELD
      signal.removeEventListener("abort", onAbort);
    };
  }
  tee() {
    if (this.locked) throw new TypeError("ReadableStream is locked");
    this._locked = true;
    this._disturbed = true;
    const [left, right] = JSON.parse(
      __http_stream_tee(this.__cellobjectsStreamId),
    );
    return [
      new CellObjectsHttpBodyStream(left),
      new CellObjectsHttpBodyStream(right),
    ];
  }
}
for (const bodyStream of [CellObjectsBodyStream, CellObjectsHttpBodyStream]) {
  Object.defineProperty(bodyStream.prototype, "constructor", {
    value: ReadableStream, writable: true, configurable: true,
  });
}
let __responseTarget, __setResponseTarget; // SHIELD
const __jsonParse = JSON.parse; // SHIELD
const __jsonStringify = JSON.stringify; // SHIELD
const __target = (id, scope, tunnel) => ({ __proto__: null, id, scope, tunnel }); // SHIELD
const __setPrototypeOf = Object.setPrototypeOf; // SHIELD
const __hostAnswer = (text) => { // SHIELD
  const answer = __setPrototypeOf(__jsonParse(text), null); // SHIELD
  if (answer.wsTarget) __setPrototypeOf(answer.wsTarget, null); // SHIELD
  return answer; // SHIELD
}; // SHIELD
const __isResponse = __cellobjects.__isResponse = (value) => // SHIELD
  value instanceof __Response || value instanceof globalThis.Response; // SHIELD
const __Response = globalThis.Response = class Response { // SHIELD
  #wsTarget = null; // SHIELD
  static { // SHIELD
    __responseTarget = (response) => // SHIELD
      response !== null && typeof response === "object" && #wsTarget in response // SHIELD
        ? response.#wsTarget : null; // SHIELD
    __setResponseTarget = (response, target) => { // SHIELD
      response.#wsTarget = target // SHIELD
        ? __target(target.id, target.scope, target.tunnel) // SHIELD
        : null; // SHIELD
      return response;
    };
  }
  constructor(body, init = {}) {
    let stream = null;
    let typed = null;
    if (body !== null && typeof body === "object") {
      if (body instanceof ReadableStream) stream = body;
      else if ((typed = __typedBody(body)) !== null) {   }
      else {
        const iterable = __iterableBody(body);
        if (iterable instanceof ReadableStream) stream = iterable;
        else if (iterable !== null) body = iterable;
      }
    }
    this._bodyBytes = stream !== null
      ? null
      : typed ? typed.bytes : __bodyBytes(body);
    this._body = undefined;
    this.body = body == null
      ? null
      : stream !== null
        ? stream
        : new CellObjectsBodyStream(this);
    this.status = init.status === undefined ? 200 : Number(init.status);
    this.statusText = init.statusText === undefined ? "" : String(init.statusText);
    this.headers = new Headers(init.headers);
    const nullBodyStatus = [101, 204, 205, 304].includes(this.status);
    if (typed && typed.type && !nullBodyStatus && !this.headers.has("content-type"))
      this.headers.set("content-type", typed.type);
    this.webSocket = init.webSocket ?? null;
    this.#wsTarget = __responseTarget(init); // SHIELD
    this.ok = this.status >= 200 && this.status <= 299;
    this.redirected = false;
    this.type = "default";
    this.url = "";
    this.bodyUsed = false;
    if (init.cf !== undefined) this.cf = init.cf;
  }
  static json(data, init = {}) {
    const headers = new Headers(init.headers || {});
    if (!headers.has("content-type"))
      headers.set("content-type", "application/json");
    return new Response(JSON.stringify(data), { ...init, headers });
  }
  static redirect(url, status = 302) {
    const input = String(url);
    const statusCode = Number(status) | 0;
    if (![301, 302, 303, 307, 308].includes(statusCode)) {
      throw new RangeError(
        `${statusCode} is not a redirect status code. ` +
        "It must be one of: 301, 302, 303, 307, or 308.");
    }
    const response = new Response(null, {
      status: statusCode,
      headers: { Location: new URL(input).href },
    });
    Object.defineProperty(response.headers, "_immutable", { value: true });
    return response;
  }
  static error() {
    const response = new Response(null);
    response.status = 0;
    response.ok = false;
    response.type = "error";
    return response;
  }
  async _consume() {
    if (this._bodyBytes !== null) {
      if (this.body !== null && this.body._cancelled)
        throw new TypeError(
          "Body has already been used. It can only be used once. " +
          "Use tee() first if you need to read it multiple times.");
      return this._bodyBytes;
    }
    return __drainBody(this);
  }
  async text() {
    this.bodyUsed = true;
    return new TextDecoder().decode(await this._consume());
  }
  async json() { return JSON.parse(await this.text()); }
  async formData() {
    this.bodyUsed = true;
    return __cellobjects.__parseFormData(
      await this._consume(), this.headers.get('content-type'));
  }
  async arrayBuffer() {
    this.bodyUsed = true;
    return (await this._consume()).slice().buffer;
  }
  async blob() {
    return new Blob([await this.arrayBuffer()],
      { type: this.headers.get("content-type") || "" });
  }
  clone() {
    if (this.bodyUsed) throw new TypeError("Body has already been consumed");
    let clonedBody;
    if (this.body === null) clonedBody = null;
    else if (this._bodyBytes === null) {
      const [left, right] = this.body.tee();
      this.body = left;
      clonedBody = right;
    } else clonedBody = this._bodyBytes;
    const response = new Response(
      clonedBody,
      {
        status: this.status, statusText: this.statusText, headers: this.headers,
        webSocket: this.webSocket, cf: this.cf, // SHIELD
      }, // SHIELD
    ); // SHIELD
    if (__responseTarget(this) !== null) // SHIELD
      __setResponseTarget(response, this.#wsTarget); // SHIELD
    response.type = this.type;
    return response;
  }
};
const __HTTP_METHODS = new Set(
  ["GET", "HEAD", "POST", "PUT", "DELETE", "PATCH", "OPTIONS"]);
const __FETCH_REDIRECT_MODES = new Set(["follow", "manual", "error"]);
globalThis.Request = class Request {
  constructor(input, init = {}) {
    const prior = input instanceof Request ? input : null;
    const suppliedSignal = init.signal !== undefined;
    if (init.cache !== undefined)
      throw new Error("The 'cache' field on 'RequestInitializerDict' " +
        "is not implemented.");
    this.url = prior ? prior.url : String(input);
    {
      const raw = String(init.method === undefined
        ? (prior ? prior.method : "GET") : init.method);
      const upper = raw.toUpperCase();
      if (!__HTTP_METHODS.has(upper))
        throw new TypeError(`Invalid HTTP method string: ${raw}`);
      this.method = upper;
    }
    const hasBody =
      Object.prototype.hasOwnProperty.call(init, "body");
    let body = hasBody ? init.body : null;
    let stream = null;
    let typed = null;
    if (hasBody && body !== null && typeof body === "object") {
      if (body instanceof ReadableStream) stream = body;
      else if ((typed = __typedBody(body)) !== null) {   }
      else {
        const iterable = __iterableBody(body);
        if (iterable instanceof ReadableStream) stream = iterable;
        else if (iterable !== null) body = iterable;
      }
    }
    if (!hasBody && prior && prior._bodyBytes === null) {
      stream = prior.body;
      prior.bodyUsed = true;
    }
    this._bodyBytes = stream !== null
      ? null
      : hasBody
        ? (typed ? typed.bytes : __bodyBytes(body))
        : (prior ? prior._bodyBytes.slice() : new Uint8Array());
    this._body = undefined;
    if (init.__headersJson !== undefined) {
      this._headersJson = init.__headersJson;
      this._headersInit = undefined;
    } else if (init.headers === undefined && prior) {
      this._headersJson = prior._headersJson;
      this._headersInit = prior._headers
        ? prior._headers.__cellobjectsHeaderList
        : prior._headersInit;
    } else {
      this._headersJson = undefined;
      this._headersInit = init.headers;
    }
    this._headers = null;
    if (typed && typed.type && !this.headers.has("content-type")) {
      this.headers.set("content-type", typed.type);
    }
    this.bodyUsed = false;
    this.body = stream !== null
      ? stream
      : ["GET", "HEAD"].includes(this.method)
        ? null : new CellObjectsBodyStream(this);
    this.redirect = String(init.redirect === undefined
      ? (prior ? prior.redirect : "follow")
      : init.redirect);
    if (!__FETCH_REDIRECT_MODES.has(this.redirect)) {
      throw new TypeError(`Invalid redirect mode: ${this.redirect}`);
    }
    const cf = init.cf === undefined
      ? (prior ? prior.cf : undefined) : init.cf;
    if (cf !== undefined) this.cf = cf;
    this.signal = suppliedSignal
      ? init.signal
      : (prior ? prior.signal : new AbortController().signal);
    this._signalForSubrequests = init.__cellobjectsIncomingSignal
      ? null
      : suppliedSignal
        ? this.signal
        : (prior ? prior._signalForSubrequests : null);
  }
  get headers() {
    if (this._headers === null) {
      const src = this._headersJson !== undefined
        ? JSON.parse(this._headersJson)
        : this._headersInit;
      this._headers = new Headers(src);
      this._headersJson = undefined;
      this._headersInit = undefined;
    }
    return this._headers;
  }
  set headers(value) {
    this._headers = value instanceof Headers ? value : new Headers(value);
    this._headersJson = undefined;
    this._headersInit = undefined;
  }
  async _consume() {
    if (this._bodyBytes !== null) return this._bodyBytes;
    return __drainBody(this);
  }
  async text() {
    this.bodyUsed = true;
    const bytes = await this._consume();
    return this._body ??= new TextDecoder().decode(bytes);
  }
  async json() { return JSON.parse(await this.text()); }
  async formData() {
    this.bodyUsed = true;
    return __cellobjects.__parseFormData(
      await this._consume(), this.headers.get('content-type'));
  }
  async arrayBuffer() {
    this.bodyUsed = true;
    return (await this._consume()).slice().buffer;
  }
  async blob() {
    return new Blob([await this.arrayBuffer()],
      { type: this.headers.get("content-type") || "" });
  }
  clone() {
    if (this.bodyUsed) throw new TypeError("Body has already been consumed");
    if (this._bodyBytes === null) {
      const [left, right] = this.body.tee();
      this.body = left;
      return new Request(this, { body: right });
    }
    return new Request(this);
  }
};
const __makeRequest = __cellobjects.__makeRequest = (
  url, method, body, headersJson = "[]", signal = undefined,
  incomingSignal = false,
) => new Request(url, {
  method, body, __headersJson: headersJson, signal, cf: {},
  redirect: "manual",
  __cellobjectsIncomingSignal: incomingSignal,
});
const __fmt = (a) => a.map((x) => {
  if (typeof x === "string") return x;
  if (x instanceof Error) return x.stack || (x.name + ": " + x.message);
  try { return JSON.stringify(x); } catch { return String(x); }
}).join(" ");
const __consoleNoop = () => {};
globalThis.console = {
  debug: (...a) => __log("debug", __fmt(a)),
  error: (...a) => __log("error", __fmt(a)),
  info: (...a) => __log("info", __fmt(a)),
  log: (...a) => __log("log", __fmt(a)),
  warn: (...a) => __log("warn", __fmt(a)),
  clear: __consoleNoop,
  count: __consoleNoop,
  group: __consoleNoop,
  table: __consoleNoop,
  trace: __consoleNoop,
  assert: __consoleNoop,
  countReset: __consoleNoop,
  dir: __consoleNoop,
  dirxml: __consoleNoop,
  groupCollapsed: __consoleNoop,
  groupEnd: __consoleNoop,
  profile: __consoleNoop,
  profileEnd: __consoleNoop,
  time: __consoleNoop,
  timeEnd: __consoleNoop,
  timeLog: __consoleNoop,
  timeStamp: __consoleNoop,
  createTask: () => {
    throw new Error("console.createTask() is not implemented");
  },
};

const __subrequestBody = async (req, absent = false, upload = false) => { // SHIELD
  if (absent) return { body: undefined, streamId: undefined };
  if (req._bodyBytes !== null)
    return { body: req._bodyBytes, streamId: undefined };
  const streamId = req.body?.__cellobjectsStreamId;
  if (streamId === undefined) {
    if (upload && req.body) return __streamingUpload(req); // SHIELD
    req.bodyUsed = true;
    return { body: await req._consume(), streamId: undefined };
  }
  req.bodyUsed = true;
  req.body.getReader();
  return {
    body: new Uint8Array(), streamId, expectedLength: __streamLength(req.body), // SHIELD
  }; // SHIELD
}; // SHIELD
const __streamLength = (stream) => { // SHIELD
  if (stream._disturbed) return undefined; // SHIELD
  const length = stream._expectedLength ?? stream.__cellobjectsDeclaredLength; // SHIELD
  return Number.isSafeInteger(length) && length >= 0 ? length : undefined; // SHIELD
}; // SHIELD
const __streamingUpload = (req) => { // SHIELD
  const expectedLength = __streamLength(req.body); // SHIELD
  const streamId = __request_stream_create(); // SHIELD
  req.bodyUsed = true;
  const reader = req.body.getReader(); // SHIELD
  const upload = { body: new Uint8Array(), streamId, expectedLength }; // SHIELD
  let stopped = false; // SHIELD
  const stop = upload.cancel = (reason) => { // SHIELD
    if (stopped) return; // SHIELD
    stopped = true; // SHIELD
    __http_stream_cancel(streamId); // SHIELD
    try { reader.cancel(reason).catch(() => {}); } catch {} // SHIELD
  }; // SHIELD
  __response_stream_closed(streamId).then((status) => { // SHIELD
    if (status === "cancelled") // SHIELD
      stop(new Error("The request body is no longer being sent")); // SHIELD
  }, () => {});
  const fail = async (error) => { // SHIELD
    stopped = true; // SHIELD
    upload.sourceError = error; // SHIELD
    try { reader.cancel(error).catch(() => {}); } catch {} // SHIELD
    try { // SHIELD
      await __response_stream_close(streamId, // SHIELD
        "the request body stream failed: " + (error?.message ?? String(error))); // SHIELD
    } catch {} // SHIELD
  }; // SHIELD
  (async () => { // SHIELD
    for (;;) { // SHIELD
      let read; // SHIELD
      try { // SHIELD
        read = await reader.read(); // SHIELD
      } catch (error) {
        if (!stopped) await fail(error); // SHIELD
        return; // SHIELD
      } // SHIELD
      if (stopped) return; // SHIELD
      if (read.done) { // SHIELD
        try { await __response_stream_close(streamId, ""); } catch {} // SHIELD
        return; // SHIELD
      } // SHIELD
      const value = read.value; // SHIELD
      let bytes; // SHIELD
      if (ArrayBuffer.isView(value)) // SHIELD
        bytes = new Uint8Array(value.buffer, value.byteOffset, value.byteLength);
      else if (value instanceof ArrayBuffer) bytes = new Uint8Array(value); // SHIELD
      else { // SHIELD
        await fail(new TypeError("This ReadableStream did not return bytes.")); // SHIELD
        return; // SHIELD
      } // SHIELD
      for (let offset = 0; offset < bytes.byteLength; offset += 64 * 1024) {
        try {
          await __request_stream_write( // SHIELD
            streamId, bytes.subarray(offset, offset + 64 * 1024)); // SHIELD
        } catch (error) {
          stop(error); // SHIELD
          return; // SHIELD
        } // SHIELD
        if (stopped) return; // SHIELD
      } // SHIELD
    } // SHIELD
  })(); // SHIELD
  return upload; // SHIELD
};
const __dataUrlResponse = (url) => {
  url = url.replace(/^[\x00-\x20]+/, "").replace(/[\x00-\x20]+$/, "");
  const match = /^data:([^,]*),([\s\S]*)$/.exec(url);
  if (!match) throw new TypeError("Invalid data: URL");
  let [, meta, payload] = match;
  const base64 = /;base64$/i.test(meta);
  if (base64) meta = meta.replace(/;base64$/i, "");
  let bytes;
  if (base64) {
    payload = payload.replace(
      /%([0-9a-f]{2})/gi,
      (_, hex) => String.fromCharCode(parseInt(hex, 16)),
    );
    const bin = atob(payload);
    bytes = Uint8Array.from(bin, (c) => c.charCodeAt(0));
  } else {
    const out = [];
    for (let i = 0; i < payload.length; i++) {
      const c = payload[i];
      if (c === "%" && /^[0-9A-Fa-f]{2}$/.test(payload.slice(i + 1, i + 3))) {
        out.push(parseInt(payload.slice(i + 1, i + 3), 16));
        i += 2;
      } else {
        out.push(payload.charCodeAt(i) & 0xff);
      }
    }
    bytes = Uint8Array.from(out);
  }
  return new Response(bytes, {
    headers: { "content-type": meta || "text/plain;charset=US-ASCII" },
  });
};
const __EGRESS_REFUSAL_MARKER = "CELLOBJECTS_EGRESS_REFUSED:"; // SHIELD
globalThis.fetch = async (input, init) => {
  const rawUrl = typeof input === "string" ? input : input?.url;
  if (typeof rawUrl === "string" && rawUrl.startsWith("data:")) {
    return __dataUrlResponse(rawUrl);
  }
  const req = new Request(input, init);
  if ((req.headers.get("upgrade") ?? "").toLowerCase() === "websocket") {
    return await __fetchWebSocketUpgrade(req);
  }
  const signal = req._signalForSubrequests;
  if (signal?.aborted) throw signal.reason;
  const upload = await __subrequestBody( // SHIELD
    req, ["GET", "HEAD"].includes(req.method), true); // SHIELD
  const { body, streamId } = upload; // SHIELD
  let raw;
  try {
    const dispatch = __op_fetch(
      req.method, req.url, body,
      JSON.stringify(req.headers.__cellobjectsHeaderList), req.redirect,
      streamId, signal != null, upload.expectedLength, // SHIELD
    );
    if (signal) {
      dispatch.then((late) => {
        if (!signal.aborted) return;
        const abandoned = JSON.parse(late).streamId;
        if (abandoned !== undefined) __http_stream_cancel(abandoned);
      }, () => {}).catch(() => {});
    }
    raw = await (signal ? __awaitCancellableDoCall(dispatch, signal) : dispatch);
  } catch (error) {
    upload.cancel?.(error); // SHIELD
    if (signal?.aborted && error === signal.reason) throw error;
    if (upload.sourceError !== undefined) throw upload.sourceError; // SHIELD
    const refusal = error?.message ?? String(error); // SHIELD
    if (typeof refusal === "string" && refusal.startsWith(__EGRESS_REFUSAL_MARKER)) { // SHIELD
      throw new TypeError(refusal.slice(__EGRESS_REFUSAL_MARKER.length)); // SHIELD
    } // SHIELD
    if (req.redirect === "error") {
      throw new TypeError(error?.message ?? String(error));
    }
    throw error;
  }
  const r = JSON.parse(raw);
  const responseBody = r.streamId !== undefined
    ? new CellObjectsHttpBodyStream(r.streamId)
    : r.body !== undefined ? r.body : Uint8Array.from(r.bodyBytes || []);
  const response = new Response(
    responseBody,
    { status: r.status, headers: r.headers },
  );
  response.url = req.url;
  return response;
};
const __fetchWebSocketUpgrade = __cellobjects.__fetchWebSocketUpgrade =
  async (req) => {
  const scope = __dialScope(); // SHIELD
  const id = __ws_alloc();
  const socket = __makeSocket(id);
  socket._outbound = true;
  socket._polled = !scope;
  socket.url = req.url;
  socket.readyState = WebSocket.READY_STATE_CONNECTING;
  __sockets.set(id, socket);
  let raw;
  try {
    raw = JSON.parse(await __ws_upgrade(
      id,
      scope,
      req.url,
      JSON.stringify(Array.from(req.headers)),
    ));
  } catch (error) {
    __sockets.delete(id);
    throw error;
  }
  if (!raw.upgraded) {
    __sockets.delete(id);
    const r = JSON.parse(raw.response); // SHIELD
    const responseBody = r.streamId !== undefined
      ? new CellObjectsHttpBodyStream(r.streamId)
      : r.body !== undefined ? r.body : Uint8Array.from(r.bodyBytes || []);
    const response = new Response(responseBody, { status: r.status, headers: r.headers });
    response.url = req.url;
    return response;
  }
  socket.protocol = raw.protocol ?? "";
  const response = new Response(null, { status: 101 });
  response.webSocket = socket;
  response.url = req.url;
  return response;
};
__cellobjects.__makeAssetsBinding = (script) => {
  const sendOnce = async (req) => {
    const r = __hostAnswer(await __asset_fetch( // SHIELD
      script,
      req.method,
      req.url,
      JSON.stringify(req.headers.__cellobjectsHeaderList),
    ));
    const bodiless = req.method === "HEAD" || // SHIELD
      r.status === 204 || r.status === 205 || r.status === 304; // SHIELD
    if (bodiless && r.streamId !== undefined) __http_stream_cancel(r.streamId); // SHIELD
    const responseBody = bodiless ? null // SHIELD
      : r.streamId !== undefined ? new CellObjectsHttpBodyStream(r.streamId) // SHIELD
      : r.body !== undefined ? r.body : Uint8Array.from(r.bodyBytes || []);
    return new __Response(responseBody, { status: r.status, headers: r.headers }); // SHIELD
  }; // SHIELD
  return { // SHIELD
    async fetch(input, init) {
      const req = new Request(input, init);
      const signal = req._signalForSubrequests;
      if (signal?.aborted) throw signal.reason;
      return __followThrough(await sendOnce(req), req, __lazyRedirectState(req), // SHIELD
        (url, next) => sendOnce(new Request(url, next)));
    },
  };
};
const __r2Reject = (bucket, method, detail) => {
  throw new Error(
    `R2 ${method} is not implemented in cellobjects (binding ${bucket})` +
      (detail ? `: ${detail}` : ""),
  );
};
const __r2Key = (binding, method, key) => {
  const text = String(key);
  const length = new TextEncoder().encode(text).length;
  if (length === 0 || length > 1024) {
    throw new Error(
      `R2 ${method} (binding ${binding}): a key is 1 to 1024 bytes, not ${length}`,
    );
  }
  return text;
};
const __r2Hex = (value) => {
  if (typeof value === "string") return value.trim().toLowerCase();
  const bytes = value instanceof ArrayBuffer
    ? new Uint8Array(value)
    : ArrayBuffer.isView(value)
    ? new Uint8Array(value.buffer, value.byteOffset, value.byteLength)
    : null;
  if (!bytes) return null;
  let out = "";
  for (const byte of bytes) out += byte.toString(16).padStart(2, "0");
  return out;
};
const __r2Bytes = (hex) => {
  const out = new Uint8Array(hex.length >> 1);
  for (let at = 0; at < out.length; at++) {
    out[at] = parseInt(hex.substr(at * 2, 2), 16);
  }
  return out.buffer;
};
const __r2Drain = async (stream) => {
  const reader = stream.getReader();
  const chunks = [];
  let total = 0;
  for (;;) {
    const { done, value } = await reader.read();
    if (done) break;
    chunks.push(value);
    total += value.length;
  }
  const out = new Uint8Array(total);
  let at = 0;
  for (const chunk of chunks) {
    out.set(chunk, at);
    at += chunk.length;
  }
  return out;
};
const __r2Ms = (value) => {
  if (value === undefined || value === null) return undefined;
  const ms = value instanceof Date ? value.getTime() : Number(value);
  return Number.isFinite(ms) ? ms : undefined;
};
const __r2Http = (value) => {
  if (value === undefined || value === null) return {};
  const from = (name, key) =>
    typeof value.get === "function" ? value.get(name) ?? undefined : value[key];
  const http = {
    contentType: from("content-type", "contentType"),
    contentLanguage: from("content-language", "contentLanguage"),
    contentDisposition: from("content-disposition", "contentDisposition"),
    contentEncoding: from("content-encoding", "contentEncoding"),
    cacheControl: from("cache-control", "cacheControl"),
    cacheExpiry: __r2Ms(
      typeof value.get === "function" ? value.get("expires") : value.cacheExpiry,
    ),
  };
  for (const [name, entry] of Object.entries(http)) {
    if (entry === undefined || entry === null) delete http[name];
    else if (name !== "cacheExpiry") http[name] = String(entry);
  }
  return http;
};
const __r2OnlyIf = (value) => {
  if (value === undefined || value === null) return undefined;
  const only = typeof value.get === "function"
    ? {
      etagMatches: value.get("if-match") ?? undefined,
      etagDoesNotMatch: value.get("if-none-match") ?? undefined,
      uploadedAfter: __r2Ms(Date.parse(value.get("if-modified-since") ?? "")),
      uploadedBefore: __r2Ms(Date.parse(value.get("if-unmodified-since") ?? "")),
    }
    : {
      etagMatches: value.etagMatches,
      etagDoesNotMatch: value.etagDoesNotMatch,
      uploadedAfter: __r2Ms(value.uploadedAfter),
      uploadedBefore: __r2Ms(value.uploadedBefore),
    };
  for (const [name, entry] of Object.entries(only)) {
    if (entry === undefined || entry === null || Number.isNaN(entry)) {
      delete only[name];
    } else if (name.startsWith("etag")) only[name] = String(entry);
  }
  return Object.keys(only).length ? only : undefined;
};
const __r2Range = (binding, value) => {
  if (value === undefined || value === null) return undefined;
  if (typeof value.get === "function") {
    const header = value.get("range");
    if (!header) return undefined;
    const parsed = /^bytes=(\d*)-(\d*)$/.exec(header.trim());
    if (!parsed) {
      __r2Reject(binding, "get(range)", `cellobjects cannot parse ${header}`);
    }
    const [, first, last] = parsed;
    if (first === "") return { suffix: Number(last) };
    if (last === "") return { offset: Number(first) };
    return { offset: Number(first), length: Number(last) - Number(first) + 1 };
  }
  const range = {};
  if (value.suffix !== undefined && value.suffix !== null) {
    range.suffix = Number(value.suffix);
  }
  if (value.offset !== undefined && value.offset !== null) {
    range.offset = Number(value.offset);
  }
  if (value.length !== undefined && value.length !== null) {
    range.length = Number(value.length);
  }
  for (const [name, entry] of Object.entries(range)) {
    if (!Number.isFinite(entry) || entry < 0) {
      __r2Reject(binding, "get(range)", `\`${name}\` must be a whole number`);
    }
  }
  return Object.keys(range).length ? range : undefined;
};
const __r2Checksums = (hex) => {
  const checksums = {
    toJSON() {
      const json = {};
      for (const [name, digest] of Object.entries(hex)) json[name] = digest;
      return json;
    },
  };
  for (const [name, digest] of Object.entries(hex)) {
    checksums[name] = __r2Bytes(digest);
  }
  return checksums;
};
const __r2Object = (object, body) => {
  const http = { ...object.http };
  if (http.cacheExpiry !== undefined) {
    http.cacheExpiry = new Date(http.cacheExpiry);
  }
  const etag = object.etag ? String(object.etag).replace(/^"|"$/g, "") : "";
  const r2 = {
    key: object.key,
    version: object.version ?? etag,
    size: object.size,
    etag,
    httpEtag: etag ? `"${etag}"` : "",
    uploaded: new Date(object.uploaded),
    httpMetadata: http,
    customMetadata: object.custom ?? {},
    checksums: __r2Checksums(object.checksums ?? {}),
    storageClass: object.storageClass ?? "Standard",
    writeHttpMetadata(headers) {
      const write = (name, value) => {
        if (value !== undefined && value !== null) headers.set(name, value);
      };
      write("content-type", http.contentType);
      write("content-language", http.contentLanguage);
      write("content-disposition", http.contentDisposition);
      write("content-encoding", http.contentEncoding);
      write("cache-control", http.cacheControl);
      if (http.cacheExpiry !== undefined) {
        headers.set("expires", http.cacheExpiry.toUTCString());
      }
    },
  };
  if (object.range) r2.range = { ...object.range };
  if (!body) return r2;
  const drain = () => __r2Drain(body);
  r2.body = body;
  Object.defineProperty(r2, "bodyUsed", {
    get: () => body.locked || body._disturbed === true,
  });
  r2.arrayBuffer = async () => (await drain()).buffer;
  r2.bytes = drain;
  r2.text = async () => new TextDecoder().decode(await drain());
  r2.json = async () => JSON.parse(new TextDecoder().decode(await drain()));
  r2.blob = async () => new Blob([await drain()]);
  return r2;
};
const __r2WriteOptions = (binding, method, options) => {
  const o = options ?? {};
  if (o.ssecKey !== undefined) {
    __r2Reject(
      binding,
      `${method}(ssecKey)`,
      "cellobjects has no customer-key encryption",
    );
  }
  const custom = {};
  for (const [name, value] of Object.entries(o.customMetadata ?? {})) {
    custom[name] = String(value);
  }
  const verify = {};
  for (const name of ["md5", "sha1", "sha256", "sha384", "sha512"]) {
    if (o[name] === undefined || o[name] === null) continue;
    const hex = __r2Hex(o[name]);
    if (hex === null) {
      __r2Reject(
        binding,
        `${method}(${name})`,
        "a checksum is hex or an ArrayBuffer",
      );
    }
    verify[name] = hex;
  }
  const storageClass = o.storageClass === undefined || o.storageClass === null
    ? undefined
    : String(o.storageClass);
  if (storageClass !== undefined &&
    !["Standard", "InfrequentAccess"].includes(storageClass)
  ) {
    __r2Reject(
      binding,
      `${method}(storageClass)`,
      `${storageClass} is not an R2 storage class`,
    );
  }
  return {
    http: __r2Http(o.httpMetadata),
    custom,
    storageClass,
    onlyIf: __r2OnlyIf(o.onlyIf),
    verify,
  };
};
const __r2Value = async (binding, value) => {
  if (value === undefined || value === null) return new Uint8Array(0);
  if (typeof value === "string") return new TextEncoder().encode(value);
  if (value instanceof Uint8Array) return value;
  if (ArrayBuffer.isView(value)) {
    return new Uint8Array(value.buffer, value.byteOffset, value.byteLength);
  }
  if (value instanceof ArrayBuffer) return new Uint8Array(value);
  if (typeof Blob !== "undefined" && value instanceof Blob) {
    return new Uint8Array(await value.arrayBuffer());
  }
  if (value && typeof value.getReader === "function") return value;
  return __r2Reject(
    binding,
    "put",
    "a body is a string, an ArrayBuffer, a view, a Blob, a ReadableStream, or null",
  );
};
const __r2PutStream = async (bucketName, key, stream, options) => {
  const id = Number(await __r2_put_begin(bucketName, key, JSON.stringify(options)));
  const reader = stream.getReader();
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      if (!value || value.length === 0) continue;
      await __r2_put_chunk(
        id,
        value instanceof Uint8Array
          ? value
          : new Uint8Array(value.buffer, value.byteOffset, value.byteLength),
      );
    }
  } catch (error) {
    await __r2_put_end(id, true);
    throw error;
  }
  return JSON.parse(await __r2_put_end(id, false));
};
const __r2Multipart = (binding, bucketName, key, id) => ({
  key,
  get uploadId() {
    return String(id.value ?? "");
  },
  async uploadPart(partNumber, value, options) {
    if (options?.ssecKey !== undefined) {
      __r2Reject(binding, "uploadPart(ssecKey)", "cellobjects has no customer-key encryption");
    }
    const body = await __r2Value(binding, value);
    const bytes = body instanceof Uint8Array ? body : await __r2Drain(body);
    const r = JSON.parse(await __r2_mp_part(await id.host, partNumber | 0, bytes));
    return { partNumber: r.partNumber, etag: "" };
  },
  async complete(parts) {
    const numbers = (parts ?? []).map((part) => part.partNumber | 0);
    return __r2Object(JSON.parse(
      await __r2_mp_complete(await id.host, JSON.stringify(numbers)),
    ));
  },
  async abort() {
    await __r2_mp_abort(await id.host);
  },
});
__cellobjects.__makeR2Bucket = (binding, bucketName) => ({
  async head(key) {
    const name = __r2Key(binding, "head", key);
    const r = JSON.parse(await __r2_head(bucketName, name));
    return r.state === "miss" ? null : __r2Object(r.object);
  },
  async get(key, options) {
    const name = __r2Key(binding, "get", key);
    const o = options ?? {};
    if (o.ssecKey !== undefined) {
      __r2Reject(binding, "get(ssecKey)", "cellobjects has no customer-key encryption");
    }
    const request = {
      range: __r2Range(binding, o.range),
      onlyIf: __r2OnlyIf(o.onlyIf),
    };
    const r = JSON.parse(await __r2_get(bucketName, name, JSON.stringify(request)));
    if (r.state === "miss") return null;
    if (r.state === "unmet") return __r2Object(r.object);
    return __r2Object(r.object, new CellObjectsHttpBodyStream(r.streamId));
  },
  async put(key, value, options) {
    const name = __r2Key(binding, "put", key);
    const write = __r2WriteOptions(binding, "put", options);
    const body = await __r2Value(binding, value);
    const r = body instanceof Uint8Array
      ? JSON.parse(await __r2_put(bucketName, name, body, JSON.stringify(write)))
      : await __r2PutStream(bucketName, name, body, write);
    return r.stored ? __r2Object(r.object) : null;
  },
  async delete(keys) {
    const list = (Array.isArray(keys) ? keys : [keys]).map((key) =>
      __r2Key(binding, "delete", key)
    );
    if (list.length > 1000) {
      throw new Error(
        `R2 delete (binding ${binding}) takes at most 1000 keys, not ${list.length}`,
      );
    }
    if (list.length) await __r2_delete(bucketName, JSON.stringify(list));
  },
  async list(options) {
    const o = options ?? {};
    const include = Array.isArray(o.include) ? o.include : [];
    for (const entry of include) {
      if (!["httpMetadata", "customMetadata"].includes(entry)) {
        __r2Reject(binding, "list(include)", `${entry} is not an R2 listing extra`);
      }
    }
    const request = {
      prefix: o.prefix === undefined || o.prefix === null ? "" : String(o.prefix),
      cursor: o.cursor === undefined || o.cursor === null ? null : String(o.cursor),
      startAfter: o.startAfter === undefined || o.startAfter === null
        ? null
        : String(o.startAfter),
      limit: o.limit === undefined || o.limit === null ? 0 : o.limit | 0,
      delimiter: o.delimiter === undefined || o.delimiter === null
        ? null
        : String(o.delimiter),
      include: include.length > 0,
    };
    const r = JSON.parse(await __r2_list(bucketName, JSON.stringify(request)));
    const objects = r.objects.map((object) => {
      if (!include.includes("httpMetadata")) object.http = {};
      if (!include.includes("customMetadata")) object.custom = {};
      return __r2Object(object);
    });
    const page = { objects, truncated: r.truncated, delimitedPrefixes: r.prefixes };
    if (r.truncated && r.cursor) page.cursor = r.cursor;
    return page;
  },
  async createMultipartUpload(key, options) {
    const name = __r2Key(binding, "createMultipartUpload", key);
    const write = __r2WriteOptions(binding, "createMultipartUpload", options);
    if (write.onlyIf) {
      __r2Reject(
        binding,
        "createMultipartUpload(onlyIf)",
        "a multipart completion takes no precondition",
      );
    }
    for (const name of Object.keys(write.verify)) {
      __r2Reject(binding, `createMultipartUpload(${name})`, "R2 takes a checksum on `put`");
    }
    const uploadId = await __r2_mp_begin(bucketName, name, JSON.stringify(write));
    return __r2Multipart(binding, bucketName, name, {
      value: uploadId,
      host: Promise.resolve(Number(uploadId)),
    });
  },
  resumeMultipartUpload(key, uploadId) {
    const name = __r2Key(binding, "resumeMultipartUpload", key);
    const id = String(uploadId);
    const host = __r2_mp_resume(bucketName, name, id).then(Number);
    host.catch(() => {});
    return __r2Multipart(binding, bucketName, name, { value: id, host });
  },
});
const __R2_OPEN_FIELDS = ["binding", "endpoint", "bucket", "region", "access_key_id", "secret_access_key"]; // SHIELD
class R2RemoteBucketOpener { // SHIELD
  constructor(binding) { // SHIELD
    Object.defineProperty(this, "_binding", { value: binding }); // SHIELD
  } // SHIELD
  open(settings) { // SHIELD
    if (settings === null || typeof settings !== "object" || Array.isArray(settings)) { // SHIELD
      throw new TypeError(`${this._binding}.open(): the settings are an object`); // SHIELD
    } // SHIELD
    for (const key of Object.keys(settings)) { // SHIELD
      if (!__R2_OPEN_FIELDS.includes(key)) { // SHIELD
        throw new TypeError(`${this._binding}.open(): unknown setting \`${key}\` (${__R2_OPEN_FIELDS.join(", ")})`); // SHIELD
      } // SHIELD
    } // SHIELD
    const request = {}; // SHIELD
    for (const field of __R2_OPEN_FIELDS) { // SHIELD
      const value = settings[field]; // SHIELD
      if (value === undefined && field === "region") continue; // SHIELD
      if (typeof value !== "string") {
        throw new TypeError(`${this._binding}.open(): \`${field}\` must be a string`); // SHIELD
      } // SHIELD
      request[field] = value; // SHIELD
    } // SHIELD
    let bucketName; // SHIELD
    try { // SHIELD
      bucketName = __r2_remote_open(this._binding, JSON.stringify(request)); // SHIELD
    } catch (error) {
      throw new TypeError(`${this._binding}.${error && error.message}`); // SHIELD
    } // SHIELD
    return __cellobjects.__makeR2Bucket(request.binding, bucketName); // SHIELD
  } // SHIELD
} // SHIELD
__cellobjects.__makeR2RemoteOpener = (binding) => Object.freeze(new R2RemoteBucketOpener(binding)); // SHIELD
const __timers = new Map();
const __clearTimer = (id) => {
  const armed = __timers.get(id);
  if (armed === undefined) return;
  __timers.delete(id);
  __timer_cancel(armed);
};
globalThis.setTimeout = (cb, ms, ...a) => {
  const id = __timer_alloc();
  __timers.set(id, id);
  __op_timer(id, ms | 0).then(() => {
    if (!__timers.delete(id)) return;
    cb(...a);
  });
  return id;
};
globalThis.setInterval = (cb, ms, ...a) => {
  const id = __timer_alloc();
  const delay = ms | 0;
  const arm = (armed) => {
    __timers.set(id, armed);
    __op_timer(armed, delay).then(() => {
      if (__timers.get(id) !== armed) return;
      arm(__timer_alloc());
      cb(...a);
    });
  };
  arm(id);
  return id;
};
globalThis.clearTimeout = __clearTimer;
globalThis.clearInterval = __clearTimer;

const __sqlCursorFinalizer = typeof FinalizationRegistry === "function"
  ? new FinalizationRegistry((cursorId) => __sql_cursor_close(cursorId))
  : null;

class SqlCursor {
  constructor(res) {
    this.columns = res.columns;
    this.rowsWritten = Number(res.rowsWritten || 0);
    this.reusedCachedQueryForTest = Boolean(res.reusedCachedQuery);
    this._deferredError = null;
    this._cursorId = Number(res.cursorId || 0);
    this._prefetched = res.row;
    this.rowsRead = this._prefetched === null ? 0 : 1;
    this._finalizerToken = null;
    if (this._cursorId && __sqlCursorFinalizer) {
      this._finalizerToken = {};
      __sqlCursorFinalizer.register(
        this, this._cursorId, this._finalizerToken,
      );
    }
  }
  _obj(r) { const o = {}; for (let i = 0; i < this.columns.length; i++) o[this.columns[i]] = r[i]; return o; }
  _finishNative() {
    if (this._finalizerToken && __sqlCursorFinalizer)
      __sqlCursorFinalizer.unregister(this._finalizerToken);
    this._finalizerToken = null;
    this._cursorId = 0;
  }
  _advanceNative() {
    if (!this._cursorId) {
      this._prefetched = null;
      return;
    }
    let result;
    try {
      result = __sql_cursor_next(this._cursorId);
    } catch (error) {
      this._deferredError = error;
      this._prefetched = null;
      this._finishNative();
      return;
    }
    if (Array.isArray(result)) {
      this._prefetched = result;
      this.rowsRead++;
      return;
    }
    this.rowsWritten = Number(result || this.rowsWritten);
    this._prefetched = null;
    this._finishNative();
  }
  _nextRaw() {
    if (this._deferredError) {
      const error = this._deferredError;
      this._deferredError = null;
      throw error;
    }
    if (this._prefetched === null) return { done: true };
    const value = this._prefetched;
    this._advanceNative();
    return { done: false, value };
  }
  toArray() {
    const rows = [];
    while (true) {
      const result = this.next();
      if (result.done) return rows;
      rows.push(result.value);
      if (__heap_limit_excessively_exceeded())
        throw new Error(
          "the isolate is over its V8 heap limit, so it stopped " +
          "materializing a result set (see CELLOBJECTS_V8_HEAP_LIMIT_MB)");
    }
  }
  one() {
    const first = this.next();
    if (first.done)
      throw new Error("Expected exactly one result from SQL query, but got no results");
    if (!this.next().done)
      throw new Error("Expected exactly one result from SQL query, but got multiple results");
    return first.value;
  }
  *raw() {
    while (true) {
      const result = this._nextRaw();
      if (result.done) return;
      yield result.value;
    }
  }
  get columnNames() { return this.columns; }
  next() {
    const result = this._nextRaw();
    return result.done ? result : { done: false, value: this._obj(result.value) };
  }
  [Symbol.iterator]() { return this; }
}
let __stateScope, __storageScope, __sqlScope; // SHIELD
const __OWN = {}; // SHIELD
const __constructible = (key) => { // SHIELD
  if (key !== __OWN) throw new TypeError("Illegal constructor"); // SHIELD
}; // SHIELD
class SqlStorage {
  #cell;
  get #scope() { // SHIELD
    this._storage._assertNotReset(); // SHIELD
    return this.#cell; // SHIELD
  } // SHIELD
  static { __sqlScope = (sql) => sql.#scope; } // SHIELD
  constructor(key, scope, state, storage) { // SHIELD
    __constructible(key); // SHIELD
    if (!state) throw new TypeError("SqlStorage requires its DurableObjectState");
    this.#cell = scope; // SHIELD
    this._state = state;
    this._storage = storage;
  }
  prepare(query) {
    this._storage._assertTransactionActive("sql.prepare");
    const storage = this;
    const source = String(query);
    return (...binds) => storage.exec(source, ...binds);
  }
  exec(query, ...binds) {
    this._storage._assertTransactionActive("sql.exec");
    const jsonBinds = [];
    const byteBinds = [];
    for (let index = 0; index < binds.length; index++) {
      const value = binds[index];
      let bytes;
      if (value instanceof ArrayBuffer) {
        bytes = new Uint8Array(value);
      } else if (ArrayBuffer.isView(value)) {
        bytes = new Uint8Array(
          value.buffer, value.byteOffset, value.byteLength,
        );
      }
      if (bytes === undefined) {
        jsonBinds.push(value);
      } else {
        byteBinds.push([index, new Uint8Array(bytes)]);
        jsonBinds.push(null);
      }
    }
    const json = JSON.stringify(jsonBinds);
    return new SqlCursor(byteBinds.length === 0
      ? __sql_cursor_start(this.#scope, query, json) // SHIELD
      : __sql_cursor_start(this.#scope, query, json, byteBinds)); // SHIELD
  }
  ingest(input) {
    this._storage._assertTransactionActive("sql.ingest");
    const result = JSON.parse(__sql_ingest(this.#scope, String(input))); // SHIELD
    if (result.error) throw new Error("SQL error: " + result.error);
    return result;
  }
  get databaseSize() {
    this._storage._assertTransactionActive("sql.databaseSize");
    return __sql_database_size(this.#scope); // SHIELD
  }
  setMaxPageCountForTest(pages) {
    if (typeof __sql_set_max_page_count_for_test !== "function")
      throw new Error("setMaxPageCountForTest is only available in tests");
    __sql_set_max_page_count_for_test(this.#scope, Number(pages)); // SHIELD
  }
  setWriteFaultForTest(enabled) {
    if (typeof __sql_set_write_fault_for_test !== "function")
      throw new Error("setWriteFaultForTest is only available in tests");
    __sql_set_write_fault_for_test(!!enabled);
  }
  setCacheSizeForTest(pages) {
    if (typeof __sql_set_cache_size_for_test !== "function")
      throw new Error("setCacheSizeForTest is only available in tests");
    __sql_set_cache_size_for_test(this.#scope, Number(pages)); // SHIELD
  }
  setInterruptFaultForTest(enabled) {
    if (typeof __sql_set_interrupt_fault_for_test !== "function")
      throw new Error(
        "setInterruptFaultForTest is only available in tests");
    __sql_set_interrupt_fault_for_test(this.#scope, !!enabled); // SHIELD
  }
  registerNomemFunctionForTest() {
    if (typeof __sql_register_nomem_function_for_test !== "function")
      throw new Error(
        "registerNomemFunctionForTest is only available in tests");
    __sql_register_nomem_function_for_test(this.#scope); // SHIELD
  }
}
function __readStoredValue(scope, key, read) {
  try {
    return read();
  } catch (error) {
    const message = String(error && error.message || error);
    if (!message.toLowerCase().includes("deserialize cloned data"))
      throw error;
    const contextual = new Error(
      "actor storage deserialization failed; actorId = " +
      scope + "; key = " + key + "; " + message,
    );
    contextual.cause = error;
    throw contextual;
  }
}
function __storageListOptionsJson(options) {
  const { start, startAfter, end, prefix, reverse, limit } = options;
  return JSON.stringify({ start, startAfter, end, prefix, reverse, limit });
}
class SyncKvListIterator {
  constructor(root, generation, cursor) {
    this._root = root;
    this._generation = generation;
    this._cursor = cursor;
  }
  [Symbol.iterator]() { return this; }
  next() {
    this._root._assertNotReset(); // SHIELD
    if (this._generation !== this._root._syncKvListGeneration) {
      throw new Error(
        "kv.list() iterator was invalidated because a new call to kv.list() was started. " +
        "Only one kv.list() iterator can exist at a time.",
      );
    }
    const value =
      __storage_sync_list_next(this._cursor, __storedSentinel);
    if (value === null) return { done: true, value: undefined };
    value[1] = __unwrapStored(value[1]);
    return { done: false, value };
  }
}
class SyncKvStorage {
  constructor(storage) {
    this._storage = storage;
    this._root = storage._transactionRoot;
  }
  get(key) {
    this._storage._assertTransactionActive("kv.get");
    key = String(key);
    return __unwrapStored(__readStoredValue(
      __storageScope(this._storage), key, // SHIELD
      () => __storage_get(__storageScope(this._storage), key, // SHIELD
                          __storedSentinel),
    ));
  }
  put(key, value) {
    this._storage._assertTransactionActive("kv.put");
    key = String(key);
    try {
      __storage_put(__storageScope(this._storage), key, value); // SHIELD
    } catch (error) {
      __storage_put_serialized(__storageScope(this._storage), key, // SHIELD
                               __storedBytes(value, error));
    }
  }
  delete(key) {
    this._storage._assertTransactionActive("kv.delete");
    return __storage_delete(__storageScope(this._storage), String(key)); // SHIELD
  }
  list(options = {}) {
    this._storage._assertTransactionActive("kv.list");
    const generation = ++this._root._syncKvListGeneration;
    const cursor = __storage_sync_list_start(
      __storageScope(this._storage), __storageListOptionsJson(options), // SHIELD
    );
    return new SyncKvListIterator(
      this._root, generation, cursor,
    );
  }
}
class DurableObjectStorage {
  #cell;
  get #scope() { // SHIELD
    this._assertNotReset(); // SHIELD
    return this.#cell; // SHIELD
  } // SHIELD
  static { __storageScope = (storage) => storage.#scope; } // SHIELD
  constructor(
    key,
    scope,
    state = null,
    transactionRoot = null,
    transactionDepth = 0,
    transactionControl = null,
  ) {
    __constructible(key); // SHIELD
    this.#cell = scope; // SHIELD
    this._state = state;
    this.sql = new SqlStorage(__OWN, scope, state, this); // SHIELD
    this._transactionRoot = transactionRoot || this;
    this._transactionDepth = transactionDepth;
    this._transactionControl = transactionControl;
    if (!transactionRoot) {
      this._transactionSerial = 0;
      this._activeTransaction = null;
      this._activeSyncTransaction = null;
      this._syncKvListGeneration = 0;
    }
    this._kv = new SyncKvStorage(this);
  }
  get kv() { return this._kv; }
  _transactionStatus() {
    let status = null;
    for (let control = this._transactionControl; control; control = control.parent) {
      if (control.rolledBack) return "rolled back";
      if (control.committed) status = "committed";
    }
    return status;
  }
  _assertTransactionActive(operation) {
    this._assertNotReset(); // SHIELD
    const status = this._transactionStatus();
    if (status === "committed")
      throw new Error(
        "Cannot call " + operation + "() on transaction that has already committed: " +
          "did you move `txn` outside of the closure?",
      );
    if (status) throw new Error("Cannot " + operation + "() on " + status + " transaction");
  }
  _flushPendingPuts() {
    if (this._transactionStatus()) return false;
    __storage_flush_pending_puts(this.#scope); // SHIELD
    return true;
  }
  async get(k) {
    this._assertTransactionActive("get");
    if (!this._transactionControl) await Promise.resolve();
    if (!this._flushPendingPuts()) return;
    const key = Array.isArray(k) ? JSON.stringify(k) : String(k);
    return __readStoredValue(this.#scope, key, () => { // SHIELD
      if (Array.isArray(k))
        return __unwrapStoredMap(
          __storage_get_many(this.#scope, k, __storedSentinel)); // SHIELD
      return __unwrapStored(
        __storage_get(this.#scope, k, __storedSentinel)); // SHIELD
    });
  }
  async put(k, val) {
    this._assertTransactionActive("put");
    if (typeof k === "string") {
      try {
        __storage_queue_put(this.#scope, k, val); // SHIELD
      } catch (error) {
        __storage_queue_put_serialized(this.#scope, k, // SHIELD
                                       __storedBytes(val, error));
      }
      await Promise.resolve();
      this._flushPendingPuts();
      return;
    }
    const source = k instanceof Map ? Array.from(k) : Object.entries(k);
    if (source.length === 0) return;
    const entries =
      source.map(([key, value]) => [String(key), value]);
    try {
      __storage_queue_put_many(this.#scope, entries); // SHIELD
    } catch (error) {
      const encoded = entries.map(([key, value]) => {
        try {
          return [key, __sc_encode(value)];
        } catch (error_) {
          return [key, __storedBytes(value, error_)];
        }
      });
      for (const [key, bytes] of encoded)
        __storage_queue_put_serialized(this.#scope, key, bytes); // SHIELD
    }
    await Promise.resolve();
    this._flushPendingPuts();
  }
  async delete(k) {
    this._assertTransactionActive("delete");
    if (!this._transactionControl) await Promise.resolve();
    if (!this._flushPendingPuts()) return;
    if (Array.isArray(k)) {
      if (k.length === 0) return 0;
      return __storage_delete_many(this.#scope, k); // SHIELD
    } // SHIELD
    return __storage_delete(this.#scope, k); // SHIELD
  }
  async list(options = {}) {
    this._assertTransactionActive("list");
    if (!this._transactionControl) await Promise.resolve();
    if (!this._flushPendingPuts()) return new Map();
    return __unwrapStoredMap(__storage_list(
      this.#scope, __storageListOptionsJson(options), __storedSentinel)); // SHIELD
  }
  async deleteAll() {
    this._assertTransactionActive("deleteAll");
    if (!this._transactionControl) await Promise.resolve();
    if (!this._flushPendingPuts()) return;
    __storage_delete_all(this.#scope, __cell.deleteAllDeletesAlarm); // SHIELD
  }
  async sync() {
    this._assertTransactionActive("sync");
    await Promise.resolve();
    const status = this._transactionStatus();
    if (status === null) this._flushPendingPuts(); // SHIELD
    await __storage_sync(this.#scope); // SHIELD
  }
  async setAlarm(t) {
    this._assertTransactionActive("setAlarm");
    if (!this._transactionControl) await Promise.resolve();
    if (!this._flushPendingPuts()) return;
    if (this._state?._facetDepth > 0)
      throw new Error("Facets currently cannot set alarms.");
    __alarm_set(this.#scope, t instanceof Date ? t.getTime() : Number(t)); // SHIELD
  }
  async getAlarm() {
    this._assertTransactionActive("getAlarm");
    if (!this._transactionControl) await Promise.resolve();
    if (!this._flushPendingPuts()) return null;
    const v = __alarm_get(this.#scope); // SHIELD
    return v === null ? null : v;
  }
  async deleteAlarm() {
    this._assertTransactionActive("deleteAlarm");
    if (!this._transactionControl) await Promise.resolve();
    if (!this._flushPendingPuts()) return;
    __alarm_delete(this.#scope); // SHIELD
  } // SHIELD
  _assertNotReset() { // SHIELD
    if (this._state?._aborted) // SHIELD
      throw new Error("the Durable Object was reset; this event's storage is closed");
  }
  _transactionStart() {
    this._assertNotReset(); // SHIELD
    const root = this._transactionRoot;
    const savepoint = "cells_tx_" + (++root._transactionSerial);
    __storage_transaction_control(
      this.#scope, "start", this._transactionDepth > 0, savepoint, // SHIELD
    );
    return savepoint;
  }
  _transactionCommit(savepoint) {
    this._assertNotReset(); // SHIELD
    __storage_transaction_control(
      this.#scope, "commit", this._transactionDepth > 0, savepoint, // SHIELD
    );
  }
  _transactionRollback(savepoint, explicit = false) {
    if (this._state?._aborted) return; // SHIELD
    __storage_transaction_control(
      this.#scope, // SHIELD
      explicit ? "rollback_explicit" : "rollback",
      this._transactionDepth > 0,
      savepoint,
    );
  }
  _transactionView(transactionControl) {
    return new DurableObjectStorage(
      __OWN,
      this.#scope, // SHIELD
      this._state,
      this._transactionRoot,
      this._transactionDepth + 1,
      transactionControl,
    );
  }
  rollback() {
    const control = this._transactionControl;
    if (!control)
      throw new TypeError("rollback() must be called on a transaction");
    if (control.rolledBack) return;
    this._assertTransactionActive("rollback");
    if (control.pending.size === 0) control.rollback();
    control.rolledBack = true;
  }
  transactionSync(f) {
    this._assertTransactionActive("transactionSync");
    const root = this._transactionRoot;
    if (this._transactionDepth === 0) {
      const open = root._activeSyncTransaction ?? root._activeTransaction; // SHIELD
      if (open !== null) return open.transactionSync(f); // SHIELD
    }
    const savepoint = this._transactionStart();
    const control = this._newTransactionControl(savepoint);
    const view = this._transactionView(control);
    const previousSync = root._activeSyncTransaction;
    root._activeSyncTransaction = view;
    __transaction_sync(this.#scope, true); // SHIELD
    try {
      const value = f();
      if (!control.rolledBack) {
        this._transactionCommit(savepoint);
        control.committed = true;
      }
      return value;
    } catch (error) {
      if (!control.rolledBack) {
        try {
          this._transactionRollback(savepoint);
          control.rolledBack = true;
        } catch (rollbackError) {
          this._abortAfterFailedRollback(rollbackError, error);
        }
      }
      throw error;
    } finally {
      __transaction_sync(this.#scope, false); // SHIELD
      root._activeSyncTransaction = previousSync;
    }
  }
  _newTransactionControl(savepoint) {
    const control = {
      rolledBack: false,
      rollbackPerformed: false,
      committed: false,
      parent: this._transactionControl,
      pending: new Set(),
      rollback: () => {
        this._transactionRollback(savepoint, true);
        control.rollbackPerformed = true;
      },
    };
    return control;
  }
  async _drainNestedTransactions(control) {
    while (control.pending.size !== 0)
      await Promise.allSettled(Array.from(control.pending));
  }
  async _runTransactionWith(f, savepoint, control) {
    const view = this._transactionView(control);
    const root = this._transactionRoot;
    const previousActive = root._activeTransaction;
    root._activeTransaction = view;
    try {
      const value = await f(view);
      await this._drainNestedTransactions(control);
      if (!control.rolledBack) {
        this._transactionCommit(savepoint);
        control.committed = true;
      } else if (!control.rollbackPerformed) {
        control.rollback();
      }
      return value;
    } catch (error) {
      await this._drainNestedTransactions(control);
      if (!control.rollbackPerformed) {
        try {
          this._transactionRollback(savepoint);
          control.rolledBack = true;
          control.rollbackPerformed = true;
        } catch (rollbackError) {
          this._abortAfterFailedRollback(rollbackError, error);
        }
      }
      throw error;
    } finally {
      if (root._activeTransaction === view) root._activeTransaction = previousActive;
    }
  }
  _abortAfterFailedRollback(rollbackError, cause) {
    try { console.error("transaction rollback failed", rollbackError); } catch {}
    const state = this._transactionRoot._state;
    if (state && !state._aborted) {
      state.abort(
        new Error(
          "a transaction rollback failed: " + __describeFailure(rollbackError),
          { cause },
        ),
      );
    }
  }
  async transaction(f) {
    this._assertTransactionActive("transaction");
    const root = this._transactionRoot;
    let control = null;
    let abandoned = null;
    const guarded = async () => {
      if (abandoned !== null) return { error: abandoned };
      if (root._state._aborted) {
        return { error: new Error("the Durable Object was reset before the transaction started") };
      }
      try {
        this._assertTransactionActive("transaction");
        const outer = root._activeTransaction; // SHIELD
        const storage = outer ?? root; // SHIELD
        const savepoint = storage._transactionStart(); // SHIELD
        control = storage._newTransactionControl(savepoint); // SHIELD
        const running = storage._runTransactionWith(f, savepoint, control); // SHIELD
        if (outer !== null) { // SHIELD
          const pending = outer._transactionControl.pending; // SHIELD
          pending.add(running); // SHIELD
          const settled = () => pending.delete(running); // SHIELD
          running.then(settled, settled); // SHIELD
        } // SHIELD
        return { value: await running }; // SHIELD
      } catch (error) {
        return { error };
      }
    };
    let outcome;
    try {
      outcome = await root._state._blockForTransaction(guarded); // SHIELD
    } catch (error) {
      abandoned = error;
      if (control && !control.rolledBack && !control.committed) {
        try {
          if (control.pending.size === 0) control.rollback();
          control.rolledBack = true;
        } catch (rollbackError) {
          this._abortAfterFailedRollback(rollbackError, error);
        }
      }
      throw error;
    }
    if ("error" in outcome) throw outcome.error;
    return outcome.value;
  }
}
class DurableObjectId {
  constructor(className, value, name = undefined) {
    Object.defineProperties(this, {
      _className: { value: className },
      _value: { value },
    });
    this.name = name;
    this.jurisdiction = undefined;
  }
  toString() { return this._value; }
  equals(other) {
    return other instanceof DurableObjectId && other._value === this._value;
  }
  _scope() { return this._className + ":" + this._value; }
}
globalThis.DurableObjectRoutingError = class DurableObjectRoutingError
  extends Error {
  constructor(detail = {}) {
    super(typeof detail.message === "string" // SHIELD
      ? detail.message : "The Durable Object owner is currently unreachable"); // SHIELD
    this.name = "DurableObjectRoutingError";
    this.code = "owner_unreachable";
    this.retryable = true;
    if (typeof detail.scope === "string") this.scope = detail.scope;
    if (typeof detail.owner === "string") this.owner = detail.owner;
  }
};
const __durableObjectRoutingError = (error) => {
  const marker = "__CELLOBJECTS_DO_ROUTING_ERROR__:";
  const message = String(error && error.message || error);
  const offset = message.indexOf(marker);
  if (offset < 0) return null;
  try {
    return new DurableObjectRoutingError(
      JSON.parse(message.slice(offset + marker.length)),
    );
  } catch {
    return new DurableObjectRoutingError();
  }
};
const __cellBlocks = new Map();
const __blockEnter = (scope, event, owner, instance) => { // SHIELD
  let settleReady;
  let rejectReady;
  const ready = new Promise((resolve, reject) => {
    settleReady = resolve;
    rejectReady = reject;
  });
  const record = {
    owner,
    reaction: String(__io_context_id()),
    actorEvent: __currentActorEvent(),
    outer: null,
    retired: false,
    ready,
    settleReady,
    rejectReady,
  };
  const block = __cellBlocks.get(scope);
  if (block !== undefined && block.instance === instance) { // SHIELD
    block.events.set(event, record);
    return { block, record };
  }
  const fresh = {
    holder: null,
    events: new Map([[event, record]]),
    instance,
  };
  __cellBlocks.set(scope, fresh);
  return { block: fresh, record };
};
const __blockLeave = (scope, block, event) => {
  const record = block.events.get(event); // SHIELD
  if (!block.events.delete(event)) return;
  if (block.holder === event) block.holder = block.events.has(record.outer) ? record.outer : null; // SHIELD
  if (block.events.size === 0 && __cellBlocks.get(scope) === block)
    __cellBlocks.delete(scope);
};
const __durableClassMeta = new WeakMap();
let __nextFacetOwner = 1;
const __makeDurableObjectClass = (loadPromise, name, propsSc) => {
  const value = {};
  __durableClassMeta.set(value, {
    loadPromise,
    name: name === null || name === undefined ? "default" : String(name),
    propsSc,
  });
  return value;
};
const __makeLoopbackDurableObjectClass = (name) => {
  const loadPromise = Promise.resolve({ id: 0 });
  const specialize = function(options) {
    if (arguments.length === 0)
      throw new TypeError("DurableObjectClass requires an options argument.");
    if (options !== undefined && options !== null &&
        typeof options !== "object" && typeof options !== "function")
      throw new TypeError("DurableObjectClass options must be an object.");
    const props = options?.props;
    if (props !== undefined &&
        (props === null || (typeof props !== "object" && typeof props !== "function")))
      throw new TypeError("DurableObjectClass props must be an object.");
    return __makeDurableObjectClass(
      loadPromise, name, __rpcOut(props === undefined ? {} : props, false));
  };
  __durableClassMeta.set(specialize, {
    loadPromise, name, propsSc: __rpcOut({}, false),
  });
  return specialize;
};
class DurableObjectFacets {
  constructor(state) {
    this._state = state;
    this._owner = String(__nextFacetOwner++);
    this._next = 1;
    this._running = new Map();
    this._barriers = new Map();
  }
  _validName(name) {
    name = String(name);
    if (new TextEncoder().encode(name).length > 256)
      throw new TypeError("Facet name is too long (max 256 characters).");
    return name;
  }
  get(name, getStartupOptions) {
    name = this._validName(name);
    if (this._state._facetDepth >= 3)
      throw new Error(
        "Facet nesting depth limit exceeded. The maximum depth including the root Durable Object is 4.");
    if (typeof getStartupOptions !== "function")
      throw new TypeError("The facet startup callback must be a function.");
    let record = this._running.get(name);
    if (record !== undefined) return record.stub;
    record = {
      aborted: false,
      error: undefined,
      owner: this._owner + ":" + this._next++,
      started: null,
      stub: null,
    };
    const barrier = this._barriers.get(name);
    const start = () => record.started ??= Promise.resolve(barrier)
      .then(getStartupOptions)
      .then(async (options) => {
        const meta = __durableClassMeta.get(options?.class);
        if (meta === undefined)
          throw new TypeError(
            "FacetStartupOptions.class must be a DurableObjectClass.");
        const { id: loader } = await meta.loadPromise;
        const id = options.id === undefined ? this._state.id : options.id;
        const idSc = __sc_encode(id instanceof DurableObjectId
          ? [id._className, id.toString(), id.name] : String(id));
        return [loader, meta.name, idSc, meta.propsSc, meta];
      });
    const invoke = async (operation) => {
      if (record.aborted) throw record.error;
      return operation(await start());
    };
    const target = {};
    const session = {
      get: () => Promise.reject(new Error(
        "Awaitable properties on facets are not supported yet.")),
      call: (path, args) => invoke(async ([loader, className, id, propsSc]) => {
        if (path.length !== 1)
          throw new Error(
            "Pipelined property paths on facets are not supported yet.");
        return __rpcDes(await __facet_rpc(
          loader, className, __stateScope(this._state), record.owner, name, id, // SHIELD
          propsSc, path[0], __rpcOut(args, false)));
      }),
    };
    const manager = this;
    const sendOnce = (req) =>
      invoke(async ([loader, className, id, propsSc]) => {
        const headers = JSON.stringify(req.headers.__cellobjectsHeaderList);
        const { body, streamId } = await __subrequestBody(req);
        const response = __hostAnswer(await __facet_fetch( // SHIELD
          loader, className, __stateScope(manager._state), record.owner, name, id, // SHIELD
          propsSc, req.url, req.method, body, headers, streamId));
        const responseBody = response.streamId !== undefined
          ? new CellObjectsHttpBodyStream(response.streamId)
          : response.body !== undefined ? response.body
          : Uint8Array.from(response.bodyBytes || []);
        return __wrapServiceResponse(__setResponseTarget( // SHIELD
          new __Response(responseBody, { // SHIELD
            status: response.status,
            headers: response.headers,
          }), response.wsTarget), req.url); // SHIELD
      });
    target.fetch = async function(input, init) {
      const req = new Request(input, init);
      const replay = __lazyRedirectState(req);
      return __followThrough(await sendOnce(req), req, replay,
        (url, next) => sendOnce(new Request(url, next)));
    };
    record.stub = new Proxy(target, {
      get(base, prop) {
        if (prop === "then") return undefined;
        if (Reflect.has(base, prop)) return Reflect.get(base, prop);
        if (typeof prop !== "string") return undefined;
        return __makeNode(session, [prop], null);
      },
    });
    this._running.set(name, record);
    return record.stub;
  }
  _abort(name, reason) {
    name = this._validName(name);
    const record = this._running.get(name);
    if (record === undefined) return Promise.resolve();
    record.aborted = true;
    record.error = reason;
    this._running.delete(name);
    const barrier = record.started === null ? Promise.resolve() : record.started
      .then(([loader, className]) =>
        __facet_abort(
          loader, className, __stateScope(this._state), record.owner, name), () => {}); // SHIELD
    this._barriers.set(name, barrier);
    const clear = () => {
      if (this._barriers.get(name) === barrier) this._barriers.delete(name);
    };
    barrier.then(clear, clear);
    return barrier;
  }
  abort(name, reason) {
    this._abort(name, reason);
  }
  delete(name) {
    name = this._validName(name);
    const barrier = this._abort(name, new Error("Facet was deleted.")).then(() =>
      __facet_delete(__stateScope(this._state), name)); // SHIELD
    this._barriers.set(name, barrier);
    const clear = () => {
      if (this._barriers.get(name) === barrier) this._barriers.delete(name);
    };
    barrier.then(clear, () => {});
  }
  _release() {
    const reason = new Error("The parent Durable Object was released.");
    for (const record of this._running.values()) {
      record.aborted = true;
      record.error = reason;
    }
    this._running.clear();
    this._barriers.clear();
  }
}
function __describeFailure(error) {
  try {
    return String((error && error.message) || error);
  } catch {
    return "critical section failed";
  }
}
const __containerEnvList = (env, what) => {
  const list = [];
  if (env === undefined || env === null) return list;
  for (const [name, value] of Object.entries(env)) {
    const text = String(value);
    if (name.includes("="))
      throw new Error(`Environment variable names cannot contain '=': ${name}`);
    if (name.includes("\0"))
      throw new Error(`Environment variable names cannot contain '\\0': ${name}`);
    if (text.includes("\0"))
      throw new Error(`Environment variable values cannot contain '\\0': ${name}`);
    list.push([name, text]);
  }
  return list;
};
const __execOutputMode = (mode, kind) => {
  const value = mode === undefined ? "pipe" : String(mode);
  if (value === "pipe" || value === "ignore" ||
      (kind === "stderr" && value === "combined")) return value;
  throw new TypeError(`Invalid ${kind} option: ${value}`);
};
const __validSignal = (signo) => Number.isInteger(signo) && signo > 0 && signo <= 64;
const __execStream = (id, which) => new ReadableStream({
  type: "bytes",
  async pull(controller) {
    const chunk = await __container_exec_read(id, which);
    if (chunk.byteLength === 0) controller.close();
    else controller.enqueue(new Uint8Array(chunk));
  },
});
class ContainerExecOutput {
  constructor(stdout, stderr, exitCode) {
    this.stdout = stdout;
    this.stderr = stderr;
    this.exitCode = exitCode;
  }
}
class ContainerExecProcess {
  constructor(id, pid, stdinMode, stdoutMode, stderrMode) {
    this._id = id;
    this.pid = pid;
    this._outputCalled = false;
    this._exitCode = null;
    this.stdout = stdoutMode === "pipe" ? __execStream(id, 1) : null;
    this.stderr = stderrMode === "pipe" ? __execStream(id, 2) : null;
    this.stdin = stdinMode === "pipe"
      ? new WritableStream({
        write: (chunk) => __container_exec_write(id, __bytesOf(chunk)),
        close: () => __container_exec_close(id),
        abort: () => __container_exec_close(id),
      })
      : null;
  }
  get exitCode() {
    if (this._exitCode === null) {
      this._exitCode = __container_exec_wait(this._id).then(Number);
    }
    return this._exitCode;
  }
  async output() {
    if (this._outputCalled) throw new TypeError("output() can only be called once.");
    this._outputCalled = true;
    for (const [stream, name] of [[this.stdout, "stdout"], [this.stderr, "stderr"]]) {
      if (stream && stream.locked)
        throw new TypeError(`Cannot call output() after ${name} has started being consumed.`);
    }
    const all = (stream) => stream
      ? new Response(stream).arrayBuffer()
      : Promise.resolve(new ArrayBuffer(0));
    const [stdout, stderr] = await Promise.all([all(this.stdout), all(this.stderr)]);
    const exitCode = await this.exitCode;
    __container_exec_drop(this._id);
    return new ContainerExecOutput(stdout, stderr, exitCode);
  }
  kill(signal = 15) {
    if (!__validSignal(signal)) throw new RangeError("Invalid signal number.");
    __container_exec_kill(this._id, signal).catch(() => {});
  }
}
const __bytesOf = (chunk) => {
  if (chunk instanceof Uint8Array) return chunk;
  if (chunk instanceof ArrayBuffer) return new Uint8Array(chunk);
  if (ArrayBuffer.isView(chunk))
    return new Uint8Array(chunk.buffer, chunk.byteOffset, chunk.byteLength);
  throw new TypeError("stdin accepts bytes");
};
class ContainerPort {
  #scope;
  constructor(key, scope, port) { // SHIELD
    __constructible(key); // SHIELD
    this.#scope = scope; // SHIELD
    this._port = port;
  }
  async fetch(input, init) {
    const request = new Request(input, init);
    const url = new URL(request.url);
    if (url.protocol === "https:")
      throw new Error(
        "Connecting to a container using HTTPS is not currently supported; use HTTP " +
        "instead. TLS is unnecessary anyway, as the connection is already secure by default.",
      );
    if (url.protocol !== "http:") throw new TypeError(`Fetch API cannot load: ${url}`);
    const authority = url.host;
    url.host = __container_address(this.#scope, this._port); // SHIELD
    const forwarded = new Request(url.toString(), request);
    forwarded.headers.set("host", authority);
    try {
      return await fetch(forwarded);
    } catch (error) {
      const message = error?.message ?? String(error);
      if (/error sending request|connection|connect/i.test(message)) {
        throw new Error(
          `The container is not listening on port ${this._port}: ${message}`,
        );
      }
      throw error;
    }
  }
  connect(address, options) {
    if (options?.secureTransport === "on")
      throw new Error(
        "Connencting to a container using TLS is not currently supported. It is " +
        "unnecessary anyway, as the connection is already secure by default.",
      );
    return __cellobjects.__cfSockets.connect(
      __container_address(this.#scope, this._port), options); // SHIELD
  }
}
class Container {
  #scope;
  constructor(key, scope) { // SHIELD
    __constructible(key); // SHIELD
    this.#scope = scope; // SHIELD
    this._destroyReason = undefined;
  }
  get running() { return __container_running(this.#scope); } // SHIELD
  start(options) {
    if (this.running)
      throw new Error("start() cannot be called on a container that is already running.");
    const o = options ?? {};
    const params = { enableInternet: !!o.enableInternet, labels: [] };
    if (o.entrypoint !== undefined) params.entrypoint = Array.from(o.entrypoint, String);
    params.env = __containerEnvList(o.env);
    if (o.labels !== undefined) {
      for (const [name, value] of Object.entries(o.labels)) {
        if (name.length === 0) throw new Error("Label names cannot be empty");
        for (const text of [name, String(value)]) {
          for (let i = 0; i < text.length; i++) {
            if (text.charCodeAt(i) < 0x20)
              throw new Error(`Label names cannot contain control characters (index ${i})`);
          }
        }
        params.labels.push([name, String(value)]);
      }
    }
    if (o.hardTimeout !== undefined && !(o.hardTimeout > 0))
      throw new RangeError("Hard timeout must be greater than 0");
    this._destroyReason = undefined;
    __container_start(this.#scope, JSON.stringify(params)).catch(() => {}); // SHIELD
  }
  async monitor() {
    if (!this.running)
      throw new Error("monitor() cannot be called on a container that is not running.");
    let raw;
    try {
      raw = await __container_monitor(this.#scope); // SHIELD
    } catch (error) {
      this._destroyReason = undefined;
      throw error;
    }
    const exitCode = Number(raw);
    if (this._destroyReason !== undefined) {
      const reason = this._destroyReason;
      this._destroyReason = undefined;
      throw reason;
    }
    if (exitCode !== 0) {
      const error = new Error(`Container exited with unexpected exit code: ${exitCode}`);
      error.exitCode = exitCode;
      throw error;
    }
  }
  async destroy(error) {
    if (!this.running) return;
    if (this._destroyReason === undefined) this._destroyReason = error;
    await __container_destroy(this.#scope); // SHIELD
  }
  signal(signo) {
    if (!__validSignal(signo)) throw new RangeError("Invalid signal number.");
    if (!this.running)
      throw new Error("signal() cannot be called on a container that is not running.");
    __container_signal(this.#scope, signo).catch(() => {}); // SHIELD
  }
  getTcpPort(port) {
    if (!(Number.isInteger(port) && port > 0 && port < 65536))
      throw new TypeError(`Invalid port number: ${port}`);
    return new ContainerPort(__OWN, this.#scope, port); // SHIELD
  }
  setInactivityTimeout(durationMs) {
    if (!(durationMs > 0))
      throw new Error(`setInactivityTimeout() requires durationMs > 0, got ${durationMs}`);
    return __container_inactivity(this.#scope, durationMs); // SHIELD
  }
  async exec(cmd, options) {
    if (!this.running)
      throw new Error("exec() cannot be called on a container that is not running.");
    if (!Array.isArray(cmd) || cmd.length === 0)
      throw new TypeError("exec() requires a non-empty command array.");
    const o = options ?? {};
    const stdoutMode = __execOutputMode(o.stdout, "stdout");
    const stderrMode = __execOutputMode(o.stderr, "stderr");
    const combined = stderrMode === "combined";
    if (combined && stdoutMode !== "pipe")
      throw new TypeError('stderr: "combined" requires stdout to be "pipe".');
    if (o.cwd !== undefined && String(o.cwd).includes("\0"))
      throw new TypeError("cwd cannot contain '\\0' characters.");
    if (o.user !== undefined && String(o.user).includes("\0"))
      throw new TypeError("user cannot contain '\\0' characters.");
    let stdinMode = "none";
    if (o.stdin !== undefined) {
      if (o.stdin === "pipe") stdinMode = "pipe";
      else if (o.stdin instanceof ReadableStream) stdinMode = "stream";
      else throw new TypeError('stdin must be a ReadableStream or the string "pipe".');
    }
    const params = {
      cmd: Array.from(cmd, String),
      env: __containerEnvList(o.env),
      combined,
    };
    if (o.cwd !== undefined) params.cwd = String(o.cwd);
    if (o.user !== undefined) params.user = String(o.user);
    const { id, pid } = JSON.parse(
      await __container_exec(this.#scope, JSON.stringify(params)), // SHIELD
    );
    if (stdinMode === "stream") {
      (async () => {
        const reader = o.stdin.getReader();
        try {
          for (;;) {
            const { value, done } = await reader.read();
            if (done) break;
            await __container_exec_write(id, __bytesOf(value));
          }
        } finally {
          await __container_exec_close(id);
        }
      })().catch(() => {});
    } else if (stdinMode === "none") {
      __container_exec_close(id).catch(() => {});
    }
    return new ContainerExecProcess(id, pid, stdinMode, stdoutMode, stderrMode);
  }
  inspect() {
    return Promise.reject(new Error("inspect() is not implemented in cellobjects"));
  }
  snapshotDirectory() {
    return Promise.reject(new Error("snapshotDirectory() is not implemented in cellobjects"));
  }
  snapshotContainer() {
    return Promise.reject(new Error("snapshotContainer() is not implemented in cellobjects"));
  }
  interceptOutboundHttp() {
    return Promise.reject(new Error("interceptOutboundHttp() is not implemented in cellobjects"));
  }
  interceptOutboundHttps() {
    return Promise.reject(new Error("interceptOutboundHttps() is not implemented in cellobjects"));
  }
  interceptAllOutboundHttp() {
    return Promise.reject(new Error("interceptAllOutboundHttp() is not implemented in cellobjects"));
  }
  interceptOutboundTcp() {
    return Promise.reject(new Error("interceptOutboundTcp() is not implemented in cellobjects"));
  }
}
class DurableObjectState {
  #scope;
  static { __stateScope = (state) => state.#scope; } // SHIELD
  constructor(key, scope) { // SHIELD
    __constructible(key); // SHIELD
    this.#scope = scope; // SHIELD
    this._aborted = false;
    this._instance = __instance_open(scope); // SHIELD
    this.storage = new DurableObjectStorage(__OWN, scope, this); // SHIELD
    this.facets = new DurableObjectFacets(this);
    this._gate = Promise.resolve();
    this._blockDepth = 0;
    const facet = __cell.facetConfigs[scope];
    this._facetDepth = facet?.depth ?? 0;
    const separator = scope.indexOf(":");
    const className = separator < 0 ? scope : scope.slice(0, separator);
    this.id = facet === undefined
      ? new DurableObjectId(
        className, separator < 0 ? scope : scope.slice(separator + 1),
        __cell.idNames[scope])
      : typeof facet.id === "string" ? facet.id : new DurableObjectId(...facet.id);
    this.props = facet?.props;
    if (__cell.containers[className]) this.container = new Container(__OWN, scope); // SHIELD
  }
  get exports() { return __ctxExports(); }
  blockConcurrencyWhile(f) {
    return __with_input_gate_context(() => this._blockConcurrencyWhile(f, false)); // SHIELD
  } // SHIELD
  _blockForTransaction(f) { // SHIELD
    return __with_input_gate_context(() => this._blockConcurrencyWhile(f, true)); // SHIELD
  } // SHIELD
  _blockConcurrencyWhile(f, transaction) { // SHIELD
    if (typeof f !== "function")
      throw new TypeError("blockConcurrencyWhile() requires a function");
    if (this._aborted) // SHIELD
      return Promise.reject(new Error("the Durable Object was reset; this event's storage is closed")); // SHIELD
    if (this._blockDepth >= 64)
      throw new Error(
        "blockConcurrencyWhile() calls are nested too deeply.",
      );
    const entered = __reentered !== null && __reentered.cell === this.#scope // SHIELD
      ? __reentered.section : null; // SHIELD
    if (this._blockDepth > 0 && !transaction && __gate_stands(this.#scope, entered)) { // SHIELD
      if (__io_context_id() === "" || __io_context_id(true) === "") {
        return Promise.reject(new Error(
          "the cell event ended before it could acquire an input gate",
        ));
      }
      const nested = this._runConcurrencyBlock(f);
      (this._nestedBlocks ||= []).push(nested.then(() => null, __describeFailure));
      return nested;
    }
    const [eventText, owner, acquired, inside] = // SHIELD
      __gate_acquire(this.#scope, transaction, entered, this._instance); // SHIELD
    if (owner === "") return acquired;
    const event = Number(eventText);
    const { block, record } = __blockEnter(this.#scope, event, owner, this._instance); // SHIELD
    const next = (async () => {
      try {
        await acquired;
        if (record.retired) {
          __gate_release(this.#scope, event, owner, null); // SHIELD
          return; // SHIELD
        } // SHIELD
        record.outer = block.holder; // SHIELD
        block.holder = event;
        const outermost = __gate_outermost(this.#scope, event); // SHIELD
        let failure = null;
        try {
          return await this._runConcurrencyBlock(f, transaction ? event : 0); // SHIELD
        } catch (error) {
          failure = __describeFailure(error);
          throw error;
        } finally {
          for (;;) {
            let waits = []; // SHIELD
            if (outermost && failure === null && this._nestedBlocks) waits = this._nestedBlocks.splice(0); // SHIELD
            if (waits.length === 0) { // SHIELD
              const inside = __gate_release(this.#scope, event, owner, failure, failure === null); // SHIELD
              if (!Array.isArray(inside)) break; // SHIELD
              for (const section of inside) { // SHIELD
                const settled = this._sections?.get(section); // SHIELD
                if (settled !== undefined) waits.push(settled); // SHIELD
              } // SHIELD
              if (waits.length === 0) { // SHIELD
                __gate_release(this.#scope, event, owner, failure, false); // SHIELD
                break; // SHIELD
              } // SHIELD
            } // SHIELD
            for (const nestedFailure of await Promise.all(waits)) { // SHIELD
              if (nestedFailure !== null && failure === null) failure = nestedFailure;
            }
          }
          if (outermost) this._nestedBlocks = undefined; // SHIELD
        } // SHIELD
      } finally { // SHIELD
        __blockLeave(this.#scope, block, event); // SHIELD
      }
    })();
    const ended = next.then(() => null, __describeFailure); // SHIELD
    (this._sections ||= new Map()).set(event, ended); // SHIELD
    ended.then(() => this._sections.delete(event)); // SHIELD
    if (inside) { // SHIELD
      next.catch(() => {}); // SHIELD
      next.then(record.settleReady, record.settleReady); // SHIELD
      return next; // SHIELD
    } // SHIELD
    this._gate = Promise.all([this._gate, record.ready]).then(() => undefined);
    this._gate.catch(() => {});
    next.then(record.settleReady, record.rejectReady);
    return next;
  }
  _runConcurrencyBlock(f, transaction = 0) { // SHIELD
    this._blockDepth++;
    let result;
    try {
      result = f();
    } catch (error) {
      this._blockDepth--;
      this._resetAfterConcurrencyFailure(error);
      throw error;
    }
    const timerId = __timer_alloc();
    let settled = false;
    const timeout = __op_timer(
      timerId,
      30_000,
    ).then(() => {
      if (!settled) {
        const waitsForOthers = transaction !== 0 && // SHIELD
          __gate_waits_for_others(this.#scope, transaction); // SHIELD
        throw new Error(
          "A call to blockConcurrencyWhile() in a Durable Object waited for " +
          "too long. The call was canceled and the Durable Object was reset." + // SHIELD
          (waitsForOthers // SHIELD
            ? " The call was a storage.transaction(): it waited for work that " + // SHIELD
              "started outside it, and such work is held back while a " + // SHIELD
              "transaction is open." // SHIELD
            : ""), // SHIELD
        );
      }
    });
    return Promise.race([Promise.resolve(result), timeout]).then(
      (value) => {
        settled = true;
        __timer_cancel(timerId);
        this._blockDepth--;
        return value;
      },
      (error) => {
        settled = true;
        __timer_cancel(timerId);
        this._blockDepth--;
        this._resetAfterConcurrencyFailure(error);
        throw error;
      },
    );
  }
  _reset(reason, mark = "", error = new Error(reason), host = false) { // SHIELD
    const scope = this.#scope; // SHIELD
    if (this._aborted) return false; // SHIELD
    this._aborted = true;
    this._resetError = error; // SHIELD
    if (!__instance_reset(scope, this._instance, reason, mark, host)) { // SHIELD
      __endInstance(scope, this._instance, reason, mark); // SHIELD
      return false;
    }
    return true;
  }
  _resetAfterConcurrencyFailure(error) {
    this._reset(__describeFailure(error), "", error); // SHIELD
  } // SHIELD
  abort(reason) {
    const message = reason instanceof Error
      ? reason.message
      : String(reason);
    const error = reason instanceof Error ? reason : new Error(message); // SHIELD
    const direct = __currentActorScope() === this.#scope; // SHIELD
    if (!this._reset(message, "__CELLOBJECTS_ACTOR_ABORT__:", error)) return; // SHIELD
    if (direct) __actor_abort(this.#scope, message); // SHIELD
  }
  _ready() { return this._gate; }
  getWebSockets(tag) {
    return __socketsOf(this.#scope, tag); // SHIELD
  } // SHIELD
  getTags(ws) {
    if (!__isSocket(ws)) // SHIELD
      throw new TypeError(
        "Failed to execute 'getTags' on 'DurableObjectState': " + // SHIELD
        "parameter 1 is not of type 'WebSocket'."); // SHIELD
    if (!ws._hibernatable && !ws._accepted) { // SHIELD
      throw new Error(
        "you must call 'acceptWebSocket()' before attempting to access " +
        "the tags of a WebSocket.");
    }
    if (!ws._hibernatable) // SHIELD
      throw new Error("only hibernatable websockets can have tags."); // SHIELD
    return Array.from(ws._tags);
  }
  acceptWebSocket(ws, tags) {
    if (__heap_over_admission_share())
      throw new Error(
        "the isolate is near its V8 heap limit, so it refused a " +
        "WebSocket (see CELLOBJECTS_V8_HEAP_LIMIT_MB)");
    if (!__isSocket(ws)) // SHIELD
      throw new TypeError(
        "Failed to execute 'acceptWebSocket' on 'DurableObjectState': " + // SHIELD
        "parameter 1 is not of type 'WebSocket'."); // SHIELD
    if (ws._accepted || ws._hibernatable) // SHIELD
      throw new Error(
        "Cannot call `acceptWebSocket()` if the WebSocket was already " + // SHIELD
        "accepted via `accept()`"); // SHIELD
    const peer = ws._peer; // SHIELD
    if (!__isSocket(peer) || peer._accepted || peer._hibernatable || // SHIELD
        peer._handedOff) // SHIELD
      throw new Error(
        "Cannot call `acceptWebSocket()` on this WebSocket because its pair " + // SHIELD
        "has already been accepted or used in a Response."); // SHIELD
    const distinct = []; // SHIELD
    if (tags !== undefined) { // SHIELD
      const seen = new Set();
      for (const value of tags) { // SHIELD
        const tag = String(value); // SHIELD
        if (distinct.length >= 10) // SHIELD
          throw new Error(
            "a Hibernatable WebSocket cannot have more than 10 tags"); // SHIELD
        if (new TextEncoder().encode(tag).length > 256) // SHIELD
          throw new Error(
            `"${tag}" is longer than the max tag length (256 characters).`); // SHIELD
        if (!seen.has(tag)) { // SHIELD
          seen.add(tag); // SHIELD
          distinct.push(tag); // SHIELD
        } // SHIELD
      } // SHIELD
    } // SHIELD
    if (ws._handedOff) // SHIELD
      throw new TypeError(
        "Tried to make an api::WebSocket hibernatable when it was in an " + // SHIELD
        "incompatible state."); // SHIELD
    __ws_accept( // SHIELD
      __socketId(ws), this.#scope, JSON.stringify(distinct), // SHIELD
      ws._attachmentBytes); // SHIELD
    const target = __target(__socketId(ws), this.#scope); // SHIELD
    __setSocketTarget(ws, target); // SHIELD
    __setSocketTarget(peer, target); // SHIELD
    __setSocketScope(ws, this.#scope); // SHIELD
    ws._hibernatable = true;
    ws._tags = distinct; // SHIELD
    __sockets.set(__socketId(ws), ws); // SHIELD
  }
  setWebSocketAutoResponse(pair) {
    if (pair === undefined) { // SHIELD
      __ws_auto_response_set(this.#scope, null, null); // SHIELD
      return;
    }
    if (!(pair instanceof WebSocketRequestResponsePair))
      throw new TypeError(
        "Failed to execute 'setWebSocketAutoResponse' on " +
        "'DurableObjectState': parameter 1 is not of type " +
        "'WebSocketRequestResponsePair'.",
      );
    const max = 2048;
    const bytes = (s) => new TextEncoder().encode(s).length;
    const requestSize = bytes(pair.request);
    if (requestSize > max)
      throw new RangeError(
        `Request cannot be larger than ${max} bytes. ` +
        `A request of size ${requestSize} was provided.`,
      );
    const responseSize = bytes(pair.response);
    if (responseSize > max)
      throw new RangeError(
        `Response cannot be larger than ${max} bytes. ` +
        `A response of size ${responseSize} was provided.`,
      );
    __ws_auto_response_set(this.#scope, pair.request, pair.response); // SHIELD
  }
  getWebSocketAutoResponse() {
    const pair = JSON.parse(__ws_auto_response_get(this.#scope)); // SHIELD
    if (pair === null) return null;
    return new WebSocketRequestResponsePair(pair[0], pair[1]);
  }
  getWebSocketAutoResponseTimestamp(ws) {
    const ms = __isSocket(ws) ? __ws_auto_response_ts(__socketId(ws)) : null; // SHIELD
    return ms === null ? null : new Date(ms);
  }
  waitUntil(promise) {
    __registerWaitUntil(promise);
  }
}
function _instance(scope) {
  let inst = __cell.instances[scope];
  if (!inst) {
    const className = scope.split(":")[0];
    const cls = __cell.classes[className];
    if (!cls) throw new Error("no DO class " + className);
    const state = new DurableObjectState(__OWN, scope); // SHIELD
    try { // SHIELD
      inst = new cls(state, __cell.env);
    } catch (error) {
      state._aborted = true; // SHIELD
      __storage_cancel_pending_puts(scope);
      throw error;
    }
    Object.defineProperty(inst, "__cellobjectsState", { value: state });
    state._rpcOk = __cell.compat.jsRpc ||
      __cell.doExports[className] === true;
    __cell.instances[scope] = inst;
  }
  return inst;
}
async function _readyInstance(scope) {
  const inst = _instance(scope);
  await inst.__cellobjectsState._ready();
  return inst;
}
const __actorEventStack = [];
const __currentActorEvent = () => {
  const context = String(__io_context_id());
  if (context === "") return undefined;
  for (let index = __actorEventStack.length - 1; index >= 0; index--) {
    const event = __actorEventStack[index];
    if (event.context === context) return event;
  }
  return undefined;
};
const __currentActorScope = () => __currentActorEvent()?.scope ?? "";
const __dialScope = () => __currentActorScope() || __ws_dial_scope(); // SHIELD
const __beginActorEvent = (scope) => {
  __rpcSignalRefresh();
  const event = { scope, context: String(__io_context_id()) };
  __actorEventStack.push(event);
  return event;
};
const __endActorEvent = (event) => {
  const index = __actorEventStack.lastIndexOf(event);
  if (index >= 0) __actorEventStack.splice(index, 1);
};
const __endActorEventsForContext = (context) => {
  for (let index = __actorEventStack.length - 1; index >= 0; index--) {
    if (__actorEventStack[index].context === context)
      __actorEventStack.splice(index, 1);
  }
};
const __incomingRequestSignals = new Map();
const __abortSignal = (signal, reason) => {
  if (signal.aborted) return;
  signal.aborted = true;
  signal.reason = reason;
  signal.dispatchEvent(new Event("abort"));
};
const __abortIncomingRequest = __cellobjects.__abortIncomingRequest = (requestId) => {
  const signal = __incomingRequestSignals.get(String(requestId));
  if (signal && !signal.aborted) {
    __abortSignal(signal, new Error("The client has disconnected"));
    return true;
  }
  return false;
};
__cellobjects.__requestSignalWatched = (requestId) => { // SHIELD
  const signal = __incomingRequestSignals.get(String(requestId));
  if (!signal || signal.aborted) return false; // SHIELD
  return (signal._listeners?.get("abort")?.length ?? 0) > 0 || // SHIELD
    typeof signal.onabort === "function"; // SHIELD
};
__cellobjects.__registerIncomingRequest = (requestId, request) => {
  __incomingRequestSignals.set(String(requestId), request.signal);
};
__cellobjects.__finishIncomingRequest = (requestId) => {
  __incomingRequestSignals.delete(String(requestId));
};
const __endInstance = __cellobjects.__endInstance = (scope, id, reason, mark) => { // SHIELD
  const instance = __cell.instances[scope];
  const state = instance?.__cellobjectsState; // SHIELD
  if (state !== undefined && state._instance === id) { // SHIELD
    state._aborted = true; // SHIELD
    __storage_cancel_pending_puts(scope);
    state.facets?._release(); // SHIELD
    delete __cell.instances[scope];
    __breakHandles(scope, state._resetError ?? new Error(reason)); // SHIELD
  } // SHIELD
  __brokenActors.delete(scope);
  const block = __cellBlocks.get(scope);
  if (block !== undefined && block.instance === id) { // SHIELD
    __cellBlocks.delete(scope);
    for (const record of block.events.values()) {
      record.retired = true;
      record.settleReady();
    }
  }
};
__cellobjects.__retireInputGateContext = (context) => {
  for (const [scope, block] of __cellBlocks) {
    const retired = [...block.events].filter(([, record]) =>
      record.owner === context || record.reaction === context
    );
    if (retired.length === 0) continue;
    const running = []; // SHIELD
    for (let event = block.holder; event !== null; event = block.events.get(event)?.outer ?? null) // SHIELD
      running.unshift(event); // SHIELD
    const holder = retired // SHIELD
      .filter(([event]) => running.includes(event)) // SHIELD
      .sort(([a], [b]) => running.indexOf(a) - running.indexOf(b))[0]; // SHIELD
    if (holder === undefined) {
      for (const [event, record] of retired) {
        record.retired = true;
        record.settleReady();
        block.events.delete(event);
        if (record.actorEvent !== undefined)
          __endActorEvent(record.actorEvent);
      }
      if (block.events.size === 0 && __cellBlocks.get(scope) === block)
        __cellBlocks.delete(scope);
      continue;
    }
    const [holderEvent, holderRecord] = holder;
    const failure = "the cell's critical section ended without releasing"; // SHIELD
    __gate_release(scope, holderEvent, holderRecord.owner, failure); // SHIELD
    const state = __cell.instances[scope]?.__cellobjectsState; // SHIELD
    if (state !== undefined && state._instance === block.instance) // SHIELD
      state._reset(failure, "", new Error(failure), true); // SHIELD
    else __instance_reset(scope, block.instance, failure, "", true); // SHIELD
    for (const record of block.events.values()) {
      record.retired = true;
      record.settleReady();
      if (record.actorEvent !== undefined)
        __endActorEvent(record.actorEvent);
    }
    if (__cellBlocks.get(scope) === block) __cellBlocks.delete(scope);
  }
  __endActorEventsForContext(context);
};
const __raceCallerAbort = (dispatch, signal, abandon) =>
  new Promise((resolve, reject) => {
    let settled = false;
    const onAbort = () => {
      if (settled) return;
      settled = true;
      abandon();
      reject(signal.reason);
    };
    signal.addEventListener("abort", onAbort, { once: true });
    dispatch.then(
      (value) => {
        if (settled) return;
        settled = true;
        signal.removeEventListener("abort", onAbort);
        resolve(value);
      },
      (error) => {
        if (settled) return;
        settled = true;
        signal.removeEventListener("abort", onAbort);
        reject(error);
      },
    );
  });
const __awaitCancellableDoCall = (operation, signal) => {
  if (signal.aborted) {
    __do_call_cancel(operation.__cellobjectsCancelId);
    return Promise.reject(signal.reason);
  }
  return __raceCallerAbort(operation, signal,
    () => __do_call_cancel(operation.__cellobjectsCancelId));
};
const __STATUS_TEXT = {
  100: "Continue", 101: "Switching Protocols", 102: "Processing",
  103: "Early Hints", 200: "OK", 201: "Created", 202: "Accepted",
  203: "Non-Authoritative Information", 204: "No Content",
  205: "Reset Content", 206: "Partial Content", 207: "Multi-Status",
  208: "Already Reported", 226: "IM Used", 300: "Multiple Choices",
  301: "Moved Permanently", 302: "Found", 303: "See Other",
  304: "Not Modified", 305: "Use Proxy", 307: "Temporary Redirect",
  308: "Permanent Redirect", 400: "Bad Request", 401: "Unauthorized",
  402: "Payment Required", 403: "Forbidden", 404: "Not Found",
  405: "Method Not Allowed", 406: "Not Acceptable",
  407: "Proxy Authentication Required", 408: "Request Timeout",
  409: "Conflict", 410: "Gone", 411: "Length Required",
  412: "Precondition Failed", 413: "Payload Too Large",
  414: "URI Too Long", 415: "Unsupported Media Type",
  416: "Range Not Satisfiable", 417: "Expectation Failed",
  418: "I'm a teapot", 421: "Misdirected Request",
  422: "Unprocessable Entity", 423: "Locked", 424: "Failed Dependency",
  425: "Too Early", 426: "Upgrade Required",
  428: "Precondition Required", 429: "Too Many Requests",
  431: "Request Header Fields Too Large",
  451: "Unavailable For Legal Reasons", 500: "Internal Server Error",
  501: "Not Implemented", 502: "Bad Gateway",
  503: "Service Unavailable", 504: "Gateway Timeout",
  505: "HTTP Version Not Supported", 506: "Variant Also Negotiates",
  507: "Insufficient Storage", 508: "Loop Detected",
  510: "Not Extended", 511: "Network Authentication Required",
};
const __ERROR_RESPONSE_MESSAGE =
  "Return value from serve handler must not be an error " +
  "response (like Response.error())";
const __wrapServiceResponse = (res, url) => {
  if (res.type === "error" || res.status === 0) {
    throw new TypeError(__ERROR_RESPONSE_MESSAGE);
  }
  const target = __responseTarget(res); // SHIELD
  const bound = !res.webSocket && target && res.status === 101 // SHIELD
    ? __boundSocket(target) // SHIELD
    : undefined; // SHIELD
  const wrapped = __setResponseTarget(new __Response( // SHIELD
    res._bodyBytes !== null ? res._bodyBytes : res.body,
    {
      status: res.status,
      statusText:
        res.statusText || __STATUS_TEXT[res.status] || "",
      headers: res.headers,
      webSocket: res.webSocket || bound,
    },
  ), target);
  Object.defineProperty(wrapped.headers, "_immutable", { value: true });
  wrapped.url = url;
  const client = wrapped.webSocket;
  if (wrapped.status === 101 && client && client._peer) {
    const server = client._peer;
    client._loopback = server;
    server._loopback = client;
    for (const frame of server._pending.splice(0)) {
      if (frame[0] === "send")
        queueMicrotask(() => client._dispatchMessage(frame[1]));
      else if (frame[0] === "send-binary")
        queueMicrotask(() => {
          const data = frame[1];
          client._dispatchMessage(
            data instanceof ArrayBuffer ? data : data.buffer.slice(
              data.byteOffset,
              data.byteOffset + data.byteLength,
            ),
          );
        });
      else
        queueMicrotask(
          () => client._dispatchClose(frame[1], frame[2], true));
    }
  }
  return wrapped;
};
const __SERVICE_REDIRECT_STATUSES = new Set([301, 302, 303, 307, 308]);
const __SERVICE_REDIRECT_LIMIT = 20;
const __ONE_TIME_BODY_REDIRECT =
  "A request with a one-time-use body (it was initialized from a stream, " +
  "not a buffer) encountered a redirect requiring the body to be " +
  "retransmitted. To avoid this error in the future, construct this request " +
  "from a buffer-like body initializer.";
const __withoutFragment = (href) => {
  const hash = href.indexOf("#");
  return hash === -1 ? href : href.slice(0, hash);
};
const __serviceRedirectState = (req) => ({
  method: req.method,
  headers: req.headers.__cellobjectsHeaderList,
  body: req.body === null ? undefined
    : req._bodyBytes === null ? null : req._bodyBytes.slice(),
  signal: req._signalForSubrequests,
});
const __lazyRedirectState = (req) => {
  const oneTime = req.body !== null && req._bodyBytes === null;
  return () => {
    const state = __serviceRedirectState(req);
    if (oneTime) state.body = null;
    return state;
  };
};
const __followThrough = async (first, req, replay, send) => {
  let response = first;
  const urls = [__withoutFragment(req.url)];
  if (req.redirect === "manual") {
    response.url = urls[0];
    return response;
  }
  let state = null, method, body, headers;
  for (;;) {
    if (!__SERVICE_REDIRECT_STATUSES.has(response.status)) break;
    const location = response.headers.get("location");
    if (location === null) break;
    if (state === null) {
      state = typeof replay === "function" ? replay() : replay;
      method = state.method;
      body = state.body;
      headers = new Headers(state.headers);
    }
    if (response.body !== null) {
      try { await response.body.cancel(); } catch {   }
    }
    if (req.redirect === "error")
      throw new TypeError("A redirect was returned for a request with redirect mode error.");
    const current = urls[urls.length - 1];
    let next;
    try {
      next = new URL(location, current);
    } catch {
      throw new TypeError("Invalid Location header; unable to follow redirect.");
    }
    if (urls.length > __SERVICE_REDIRECT_LIMIT)
      throw new TypeError("Too many redirects." + urls.join(", "));
    if (response.status !== 303 && body === null)
      throw new TypeError(__ONE_TIME_BODY_REDIRECT);
    if ((response.status === 301 || response.status === 302) && method === "POST" ||
        response.status === 303 && method !== "GET" && method !== "HEAD") {
      method = "GET";
      body = undefined;
      headers.delete("content-length");
      headers.delete("transfer-encoding");
    }
    if (new URL(current).origin !== next.origin) headers.delete("authorization");
    const url = __withoutFragment(next.href);
    urls.push(url);
    const init = { method, headers: new Headers(headers), redirect: "manual" };
    if (body !== undefined) init.body = body.slice();
    if (state.signal != null) init.signal = state.signal;
    if (req.cf !== undefined) init.cf = req.cf;
    response = await send(url, init);
  }
  response.url = urls[urls.length - 1];
  if (urls.length > 1) response.redirected = true;
  return response;
};
const __outboundMeta = new WeakMap();
const __loaderServiceMarker = "__cellobjects$loaderSvc";
__cellobjects.__makeLoader = () => {
  const byName = new Map();
  const loaderOptions = (method, options, supportsLimits) => {
    if (options === null || options === undefined) return undefined;
    if (typeof options !== "object")
      throw new TypeError(method + "() options must be an object.");
    const extra = Object.keys(options).filter(
      (key) => key !== "props" && !(supportsLimits && key === "limits"));
    if (extra.length !== 0)
      throw new TypeError(
        method + '() does not support the option "' + extra.join('", "') +
        '".');
    return options;
  };
  const loaderPropsSc = (method, options) => {
    const props = loaderOptions(method, options, false)?.props;
    if (props === undefined) return undefined;
    return __rpcOut(props, false);
  };
  const loaderEntrypointOptions = (options) => {
    options = loaderOptions("getEntrypoint", options, true);
    const props = options?.props;
    return {
      propsSc: props === undefined ? undefined : __rpcOut(props, false),
      limitsJson: JSON.stringify(options?.limits ?? null),
    };
  };
  const makeEntrypoint = (loadPromise, entrypoint, propsSc, limitsJson) => {
    const sendOnce = async (req) => {
        const { id, tails } = await loadPromise;
        const signal = req._signalForSubrequests;
        if (signal?.aborted) throw signal.reason;
        const headers = JSON.stringify(req.headers.__cellobjectsHeaderList);
        const { body, streamId } = await __subrequestBody(req);
        const loaded = __loader_fetch(
          id, req.url, req.method, body, headers, streamId, entrypoint,
          propsSc === undefined ? new Uint8Array() : propsSc,
          limitsJson, tails.length !== 0, signal != null);
        const dispatch = tails.length === 0 ? loaded : loaded[0];
        const response = signal
          ? __awaitCancellableDoCall(dispatch, signal)
          : dispatch;
        if (tails.length !== 0) {
          const delivery = loaded[1]
            .then((report) => JSON.parse(report))
            .then((events) => Promise.allSettled(
              tails.map((tail) => tail.tail(events))))
            .then((results) => {
              for (const result of results) {
                if (result.status === "rejected")
                  console.error("Tail Worker failed:", result.reason);
              }
            })
            .catch((error) => console.error("Tail delivery failed:", error));
          __registerWaitUntil(delivery);
        }
        const r = JSON.parse(await response);
        const responseBody = r.streamId !== undefined
          ? new CellObjectsHttpBodyStream(r.streamId)
          : r.body !== undefined ? r.body : Uint8Array.from(r.bodyBytes || []);
        return __wrapServiceResponse(
          new Response(responseBody, { status: r.status, headers: r.headers }),
          req.url);
    };
    const target = {
      async fetch(input, init) {
        const req = new Request(input, init);
        const replay = __lazyRedirectState(req);
        return __followThrough(await sendOnce(req), req, replay,
          (url, next) => sendOnce(new Request(url, next)));
      },
    };
    const session = {
      get: () => Promise.reject(new Error(
        "Awaitable properties on loaded workers are not supported yet.")),
      call: (path, args) => (async () => {
        if (path.length !== 1)
          throw new Error(
            "Pipelined property paths on loaded workers are not supported " +
            "yet.");
        const { id } = await loadPromise;
        return __rpcDes(
          await __loader_rpc(id, entrypoint, path[0], __rpcOut(args, false),
            propsSc, limitsJson));
      })(),
    };
    return new Proxy(target, {
      get: (base, prop) => {
        if (prop === "then") return undefined;
        if (Reflect.has(base, prop)) return Reflect.get(base, prop);
        if (typeof prop !== "string") return undefined;
        return __makeNode(session, [prop], null);
      },
    });
  };
  const finalizer = new FinalizationRegistry(({ id, name, ref }) => {
    if (ref !== undefined && byName.get(name) === ref) byName.delete(name);
    if (id !== undefined) __loader_drop(id);
  });
  const track = (loadPromise, name, ref) => {
    const held = { id: undefined, name, ref };
    finalizer.register(loadPromise, held, loadPromise);
    loadPromise.then(({ id }) => { held.id = id; }, () => {});
    return loadPromise;
  };
  const makeStub = (loadPromise, name, ref) => {
    const drop = () => {
      if (ref !== undefined && byName.get(name) === ref) byName.delete(name);
      finalizer.unregister(loadPromise);
      loadPromise.then(({ id }) => __loader_drop(id), () => {});
    };
    const stub = {
      getEntrypoint(name = null, options = {}) {
        const { propsSc, limitsJson } = loaderEntrypointOptions(options);
        return makeEntrypoint(
          loadPromise, name === null ? "default" : String(name),
          propsSc, limitsJson);
      },
      getDurableObjectClass(name = null, options = {}) {
        return __makeDurableObjectClass(
          loadPromise, name, loaderPropsSc("getDurableObjectClass", options));
      },
      dispose: drop,
    };
    if (typeof Symbol.dispose === "symbol") stub[Symbol.dispose] = drop;
    return stub;
  };
  const toBytes = (v) => v instanceof ArrayBuffer ? new Uint8Array(v)
    : ArrayBuffer.isView(v)
      ? new Uint8Array(v.buffer, v.byteOffset, v.byteLength) : null;
  const moduleKinds = [
    "js", "cjs", "py", "text", "data", "json", "wasm",
  ];
  const encodeLoaderEnv = (value) => {
    if (value === undefined || value === null)
      return { env: undefined, envRoutes: [] };
    const envRoutes = [];
    const seen = new Map();
    const project = (v) => {
      if (v === null ||
          (typeof v !== "object" && typeof v !== "function")) return v;
      const cached = seen.get(v);
      if (cached !== undefined) return cached;
      const route = __outboundMeta.get(v);
      if (route !== undefined) {
        const marker = { [__loaderServiceMarker]: envRoutes.length };
        seen.set(v, marker);
        envRoutes.push([
          route.script,
          route.entrypoint,
          route.propsSc ?? (route.props === undefined
            ? new Uint8Array() : __rpcOut(route.props, false)),
        ]);
        return marker;
      }
      if (Object.prototype.hasOwnProperty.call(v, __loaderServiceMarker))
        throw new DOMException(
          `Worker Loader env contains the reserved key ` +
          `${JSON.stringify(__loaderServiceMarker)}.`,
          "DataCloneError");
      if (typeof v === "function" || v instanceof __cf.RpcTarget ||
          __stubMeta.has(v) || __doStubMeta.has(v))
        throw new DOMException(
          "Worker Loader env supports only Service Binding capabilities.",
          "DataCloneError");
      if (v instanceof Map) {
        const out = new Map();
        seen.set(v, out);
        for (const [key, item] of v) out.set(project(key), project(item));
        return out;
      }
      if (v instanceof Set) {
        const out = new Set();
        seen.set(v, out);
        for (const item of v) out.add(project(item));
        return out;
      }
      const proto = Object.getPrototypeOf(v);
      if (!Array.isArray(v) && proto !== Object.prototype && proto !== null)
        return v;
      const out = Array.isArray(v) ? [] : {};
      seen.set(v, out);
      for (const key of Object.keys(v)) out[key] = project(v[key]);
      return out;
    };
    return { env: __sc_encode(project(value)), envRoutes };
  };
  const encodeModules = (c) => {
    if (c === null || typeof c !== "object" || c.modules === null
        || typeof c.modules !== "object")
      return { config: c, wasm: [], outbound: undefined, tails: [] };
    if (typeof c.compatibilityDate !== "string")
      throw new Error(`Invalid compatibility date: ${c.compatibilityDate}`);
    const modules = {};
    const wasm = [];
    for (const [name, value] of Object.entries(c.modules)) {
      const wrapped = value !== null && typeof value === "object" ? value : {};
      const explicitKinds = moduleKinds.filter((kind) =>
        Object.prototype.hasOwnProperty.call(wrapped, kind)
      );
      if (value !== null && typeof value === "object" &&
          !(value instanceof WebAssembly.Module) && explicitKinds.length !== 1)
        throw new TypeError(
          "Each module must contain exactly one of 'js', 'cjs', 'text', " +
          `'data', 'json', 'py', or 'wasm'. Module '${name}' contained ` +
          `${explicitKinds.length} properties.`);
      const kind = explicitKinds[0];
      if (kind === "js") {
        const source = wrapped[kind];
        if (typeof source !== "string")
          throw new TypeError(
            `Worker Loader module ${JSON.stringify(name)} field ` +
            `${JSON.stringify(kind)} must be a string.`);
        modules[name] = source;
        continue;
      }
      const bytes = kind === "wasm" ? toBytes(wrapped.wasm) : null;
      if (bytes !== null) wasm.push([name, bytes]);
      else modules[name] = value;
    }
    let outbound;
    let outboundProps;
    if (Object.prototype.hasOwnProperty.call(c, "globalOutbound")) {
      if (c.globalOutbound === undefined) {
        outbound = undefined;
      } else if (c.globalOutbound === null) {
        outbound = null;
      } else {
        const meta = __outboundMeta.get(c.globalOutbound);
        if (meta === undefined)
          throw new TypeError("globalOutbound must be a Fetcher or null.");
        outboundProps = meta.propsSc ?? (meta.props === undefined
          ? new Uint8Array()
          : __rpcOut(meta.props, false));
        outbound = JSON.stringify({
          script: meta.script,
          entrypoint: meta.entrypoint,
        });
      }
    }
    const { env, envRoutes } = encodeLoaderEnv(c.env);
    let tails = [];
    if (Object.prototype.hasOwnProperty.call(c, "tails")) {
      if (!Array.isArray(c.tails))
        throw new TypeError("tails must be an array of Fetchers.");
      tails = c.tails.map((tail) => {
        if (!__outboundMeta.has(tail))
          throw new TypeError("tails must be an array of Fetchers.");
        return tail;
      });
    }
    const {
      globalOutbound: _globalOutbound,
      env: _env,
      tails: _tails,
      ...rest
    } = c;
    return {
      config: { ...rest, modules }, wasm, outbound, outboundProps,
      env, envRoutes, tails,
    };
  };
  const loadFrom = (getCode) =>
    Promise.resolve().then(getCode)
      .then((c) => {
        const {
          config, wasm, outbound, outboundProps, env, envRoutes, tails,
        } = encodeModules(c);
        const id = __loader_load(
          JSON.stringify(config), wasm, outbound, outboundProps, env,
          envRoutes, tails.length !== 0);
        return { id, tails };
      });
  return {
    load(code) { return makeStub(track(loadFrom(() => code))); },
    get(name, getCode) {
      let ref = byName.get(name);
      let loadPromise = ref?.deref();
      if (loadPromise === undefined) {
        loadPromise = loadFrom(getCode);
        ref = new WeakRef(loadPromise);
        byName.set(name, ref);
        track(loadPromise, name, ref);
      }
      return makeStub(loadPromise, name, ref);
    },
  };
};

const __bindingProps = (propsSc) => // SHIELD
  propsSc?.length ? __sc_decode(propsSc) : undefined; // SHIELD
const __parseBindingProps = JSON.parse; // SHIELD
__cellobjects.__makeConfiguredServiceBinding = (script, entrypoint, json) => // SHIELD
  __makeServiceBinding(script, entrypoint, // SHIELD
    json === "" ? undefined : __sc_encode(__parseBindingProps(json))); // SHIELD

const __makeServiceBinding = __cellobjects.__makeServiceBinding =
  (script, entrypoint = null, propsSc = undefined) => {
  const sendOnce = async (req) => {
    const signal = req._signalForSubrequests;
    if (signal?.aborted) throw signal.reason;
    if (script === __cell.script && entrypoint !== null) {
      const requestController = new AbortController();
      const dispatch = __dispatchEntrypointFetch(
        entrypoint,
        new Request(req, {
          signal: requestController.signal,
          __cellobjectsIncomingSignal: true,
          redirect: "manual",
        }), propsSc); // SHIELD
      const response = signal
        ? await __raceCallerAbort(dispatch, signal, () =>
            requestController.abort(
              new Error("The client has disconnected")))
        : await dispatch;
      __attachResponseRequestCancellation(
        response, requestController, true);
      return __wrapServiceResponse(response, req.url);
    }
    if (script === __cell.script && entrypoint === null &&
        typeof __cell.selfFetch === "function") {
      if (__cell.svcDepth >= 8)
        throw new Error(
          "Service binding recursion limit exceeded (8)");
      __cell.svcDepth = (__cell.svcDepth || 0) + 1;
      const ctx = __beginEvent(__bindingProps(propsSc)); // SHIELD
      try {
        const received = new Request(req, { redirect: "manual" });
        return __wrapServiceResponse(
          await __ctxRun(undefined,
            () => __cell.selfFetch(received, __cell.env, ctx)),
          req.url);
      } finally {
        __cell.svcDepth--;
        __endEvent();
      }
    }
    const headers = JSON.stringify(req.headers.__cellobjectsHeaderList);
    const { body, streamId } = await __subrequestBody(req);
    const r = __hostAnswer(await (signal // SHIELD
      ? __awaitCancellableDoCall(
        __svc_call_cancellable(
          script, req.url, req.method, body, headers, streamId, entrypoint,
          propsSc),
        signal)
      : __svc_call(
        script, req.url, req.method, body, headers, streamId, entrypoint,
        propsSc)));
    const responseBody = r.streamId !== undefined
      ? new CellObjectsHttpBodyStream(r.streamId)
      : r.body !== undefined
        ? r.body
        : Uint8Array.from(r.bodyBytes || []);
    return __wrapServiceResponse(
      __setResponseTarget(new __Response(responseBody, { // SHIELD
        status: r.status, headers: r.headers,
      }), r.wsTarget), // SHIELD
      req.url);
  };
  const target = {
  async fetch(input, init) {
    const req = new Request(input, init);
    const signal = req._signalForSubrequests;
    if (signal?.aborted) throw signal.reason;
    if (req._bodyBytes === null &&
        !req.headers.has("content-length") &&
        !req.headers.has("transfer-encoding")) {
      const length = req.body._expectedLength;
      if (length === undefined)
        req.headers.set("transfer-encoding", "chunked");
      else req.headers.set("content-length", String(length));
    }
    const redirectState = __serviceRedirectState(req);
    return __followThrough(await sendOnce(req), req, redirectState,
      (url, next) => sendOnce(new Request(url, next)));
  },
  async scheduled(options = {}) {
    if (script !== __cell.script || entrypoint !== null ||
        typeof __cell.selfScheduled !== "function")
      throw new Error(
        "scheduled() is only implemented for same-script service " +
        "bindings whose target has a scheduled handler");
    let noRetry = false;
    const ctrl = {
      scheduledTime: options.scheduledTime === undefined
        ? Date.now() : Number(options.scheduledTime),
      cron: options.cron === undefined ? "" : String(options.cron),
      noRetry() { noRetry = true; },
    };
    const ctx = __beginEvent(__bindingProps(propsSc)); // SHIELD
    try {
      await __cell.selfScheduled(ctrl, __cell.env, ctx);
      return { outcome: "ok", noRetry };
    } finally {
      const drain = __endEvent();
      if (drain !== null) await drain;
    }
  },
  };
  const rpcEntrypoint = entrypoint === null ? "default" : entrypoint;
  const session = __entrypointSession(
    rpcEntrypoint, script === __cell.script, script, undefined, propsSc);
  const binding = new Proxy(target, {
    getPrototypeOf: () => __cf.ServiceStub.prototype,
    get: (base, prop) => {
    if (prop === "then") return undefined;
    if (Reflect.has(base, prop)) return Reflect.get(base, prop);
    if (typeof prop !== "string") return undefined;
    if (prop === "getRpcMethodForTestOnly")
      return (name) => __makeNode(session, [String(name)], null);
    return __makeNode(session, [prop], null);
  }});
  __outboundMeta.set(binding, { script, entrypoint, propsSc });
  return binding;
};

__cellobjects.__installLoaderEnv = (bytes, routes) => {
  const env = __sc_decode(bytes);
  const seen = new Set();
  const revive = (v) => {
    if (v === null || typeof v !== "object") return v;
    const routeIndex = Object.prototype.hasOwnProperty.call(
        v, __loaderServiceMarker) ? v[__loaderServiceMarker] : undefined;
    if (Number.isSafeInteger(routeIndex) && routeIndex >= 0) {
      const routeOffset = routeIndex * 3;
      if (!Number.isSafeInteger(routeOffset) || routeOffset + 2 >= routes.length)
        throw new DOMException(
          "Worker Loader env contains an invalid capability.",
          "DataCloneError");
      return __makeServiceBinding(
        routes[routeOffset], routes[routeOffset + 1], routes[routeOffset + 2]);
    }
    if (seen.has(v)) return v;
    seen.add(v);
    if (v instanceof Map) {
      const entries = [...v];
      v.clear();
      for (const [key, item] of entries) v.set(revive(key), revive(item));
      return v;
    }
    if (v instanceof Set) {
      const items = [...v];
      v.clear();
      for (const item of items) v.add(revive(item));
      return v;
    }
    if (Array.isArray(v) || Object.getPrototypeOf(v) === Object.prototype ||
        Object.getPrototypeOf(v) === null)
      for (const key of Object.keys(v)) v[key] = revive(v[key]);
    return v;
  };
  Object.assign(__cell.env, revive(env));
};
const __dataCloneError = (error) => new DOMException(
  String(error && error.message || error), "DataCloneError");
const __rpcUnsupportedType = (value) => new DOMException(
  'Could not serialize object of type "' +
  (__util_constructor_name(value) || "Object") +
  '". This type does not support serialization.',
  "DataCloneError");
const __rpcProject = (value) => {
  const seen = new Map();
  const originals = new WeakMap();
  const set = (target, key, value) => Object.defineProperty(target, key, {
    value, enumerable: true, configurable: true, writable: true,
  });
  const project = (v) => {
    if (v === null || (typeof v !== "object" && typeof v !== "function"))
      return v;
    const cached = seen.get(v);
    if (cached !== undefined) return cached;
    if (typeof v === "function" || v instanceof __cf.RpcTarget ||
        __stubMeta.has(v) || __svcMeta.has(v) || __doStubMeta.has(v) ||
        v instanceof Headers || v instanceof Blob || v instanceof Request ||
        __isResponse(v) || v instanceof ReadableStream || // SHIELD
        v instanceof WritableStream || v instanceof AbortSignal ||
        v instanceof Date || v instanceof RegExp || v instanceof Error ||
        v instanceof ArrayBuffer || ArrayBuffer.isView(v) ||
        (typeof SharedArrayBuffer !== "undefined" &&
          v instanceof SharedArrayBuffer) ||
        (typeof CryptoKey !== "undefined" && v instanceof CryptoKey) ||
        (typeof WebAssembly !== "undefined" &&
          v instanceof WebAssembly.Module) ||
        __util_proxy_details(v) !== undefined) return v;
    if (v instanceof Map) {
      const out = new Map();
      seen.set(v, out);
      for (const [key, entry] of v) {
        out.set(project(key), project(entry));
      }
      return out;
    }
    if (v instanceof Set) {
      const out = new Set();
      seen.set(v, out);
      for (const entry of v) out.add(project(entry));
      return out;
    }
    if (Array.isArray(v)) {
      const out = new Array(v.length);
      seen.set(v, out);
      originals.set(out, v);
      for (const key of Object.keys(v)) set(out, key, project(v[key]));
      return out;
    }
    if (Object.getPrototypeOf(v) !== Object.prototype)
      throw __rpcUnsupportedType(v);
    const out = {};
    seen.set(v, out);
    originals.set(out, v);
    for (const key of Object.keys(v)) set(out, key, project(v[key]));
    return out;
  };
  return { tree: project(value), originals };
};
const __tagged = (tag, sc) => {
  const out = new Uint8Array(sc.length + 1);
  out[0] = tag;
  out.set(sc, 1);
  return out;
};
let __nextCtxId = 1;
const __ctxKey = Symbol("cellobjects.ctx");
const __ctxNow = () => {
  const frame = __als_get();
  return frame === undefined ? undefined : frame.get(__ctxKey);
};
const __ctxRun = (id, fn) => {
  const prior = __als_get();
  const frame = new Map(prior);
  frame.set(__ctxKey, id ?? __nextCtxId++);
  __als_set(frame);
  try {
    return fn();
  } finally {
    __als_set(prior);
  }
};
const __ctxError = (kind) => new Error(
  "Cannot perform I/O on behalf of a different request. I/O " +
  "objects (such as streams, request/response bodies, and others) " +
  "created in the context of one request handler cannot be " +
  "accessed from a different request's handler. This is a " +
  "limitation of Cloudflare Workers which allows us to improve " +
  "overall performance. (I/O type: " + kind + ")");
const __objectCtxError = (kind) => new Error( // SHIELD
  "Cannot perform I/O on behalf of a different Durable Object. I/O " + // SHIELD
  "objects (such as streams, request/response bodies, and others) " +
  "created in the context of one Durable Object cannot be accessed " + // SHIELD
  "from a different Durable Object in the same isolate. This is a " + // SHIELD
  "limitation of Cloudflare Workers which allows us to improve " +
  "overall performance. (I/O type: " + kind + ")");
const __abortedCtxs = new Map();
class __ActorAbort { constructor(reason) { this.reason = reason; } }
const __postAbortError = (aborted) => aborted instanceof __ActorAbort
  ? new Error("The execution context which hosts this callback " +
      "is no longer running.")
  : aborted;
const __ctxStubs = new Map();
const __ctxPendingOps = new Map();
const __opTrack = (ctx, reject) => {
  let set = __ctxPendingOps.get(ctx);
  if (set === undefined) __ctxPendingOps.set(ctx, set = new Set());
  set.add(reject);
  return () => {
    set.delete(reject);
    if (set.size === 0) __ctxPendingOps.delete(ctx);
  };
};
const __ctxRegister = (meta) => {
  if (meta.ctx === undefined) return;
  let set = __ctxStubs.get(meta.ctx);
  if (set === undefined) __ctxStubs.set(meta.ctx, set = new Set());
  set.add(meta);
};
const __ctxUnregister = (meta) => {
  const set = __ctxStubs.get(meta.ctx);
  if (set === undefined) return;
  set.delete(meta);
  if (set.size === 0) __ctxStubs.delete(meta.ctx);
};
const __ctxEnd = (id) => {
  const set = __ctxStubs.get(id);
  if (set === undefined) return;
  __ctxStubs.delete(id);
  for (const meta of set) __disposeStub(meta);
};
const __ctxAbort = (id, reason) => {
  if (id === undefined || __abortedCtxs.has(id)) return;
  const stored = reason === undefined
    ? new Error("The execution context has been aborted.")
    : reason;
  __abortedCtxs.set(id, stored);
  __ctxEnd(id);
  const pending = __ctxPendingOps.get(id);
  if (pending === undefined) return;
  __ctxPendingOps.delete(id);
  const live =
    stored instanceof __ActorAbort ? stored.reason : stored;
  for (const reject of pending) reject(live);
};
const __ctxAbortCurrent =
  (reason) => __ctxAbort(__ctxNow(), reason);
const __stubEntries = new Map();
let __reentered = null; // SHIELD
const __stubMeta = new WeakMap();
const __doStubMeta = new WeakMap();
let __nextStubId = 1;
const __stubIsolate = Math.random().toString(36).slice(2);
const __newEntry = (target) => {
  const scope = __dialScope() || undefined; // SHIELD
  const entered = __reentered !== null && __reentered.cell === scope // SHIELD
    ? __reentered.section : null; // SHIELD
  const entry = {
    id: __nextStubId++, target, refs: 1, ctx: __ctxNow(), scope,
    section: scope === undefined ? null : __gate_section(scope, entered), // SHIELD
    io: String(__io_context_id()), // SHIELD
    hold: 0, // SHIELD
  }; // SHIELD
  entry.hold = __hold_origin(entry.io); // SHIELD
  __stubEntries.set(entry.id, entry);
  return entry;
};
const __liftEntry = (target) => { // SHIELD
  const entry = __newEntry(target); // SHIELD
  if (__liftLedger !== null) __liftLedger.made.push(entry); // SHIELD
  return entry;
};
const __dropOrigin = (entry) => { // SHIELD
  __release_origin(entry.hold); // SHIELD
  entry.io = ""; // SHIELD
}; // SHIELD
let __liftLedger = null; // SHIELD
const __liftUndo = (ledger) => { // SHIELD
  for (const entry of ledger.made) { // SHIELD
    __stubEntries.delete(entry.id);
    __dropOrigin(entry); // SHIELD
  } // SHIELD
  for (const meta of ledger.moved) { // SHIELD
    meta.disposed = false; // SHIELD
    __ctxRegister(meta);
  }
};
const __stubFinalizer = new FinalizationRegistry( // SHIELD
  (meta) => __disposeStub(meta, true)); // SHIELD
const __runDisposer = (entry, run, collected) => { // SHIELD
  const io = entry.io; // SHIELD
  const made = entry.hold !== 0; // SHIELD
  Promise.resolve().then(() => { // SHIELD
    try { // SHIELD
      if (!made) return run(); // SHIELD
      if (!__origin_lives(io)) return; // SHIELD
      return __ctxRun(entry.ctx, // SHIELD
        () => __with_origin_context(io, run, collected)); // SHIELD
    } finally { // SHIELD
      __dropOrigin(entry); // SHIELD
    } // SHIELD
  }); // SHIELD
};
const __brokenActors = new Map();
const __breakHandles = (scope, reason) => { // SHIELD
  for (const entry of __stubEntries.values())
    if (entry.scope === scope) { // SHIELD
      __ctxAbort(entry.ctx, new __ActorAbort(reason));
      __dropOrigin(entry); // SHIELD
    } // SHIELD
}; // SHIELD
const __cellRelease = (scope) => {
  const released = __cell.instances[scope]; // SHIELD
  if (released?.__cellobjectsState) released.__cellobjectsState._aborted = true; // SHIELD
  released?.ctx?.facets?._release(); // SHIELD
  delete __cell.instances[scope];
  delete __cell.idNames[scope];
  delete __cell.facetConfigs[scope];
  __brokenActors.delete(scope);
  __cellBlocks.delete(scope);
  for (const [id, ws] of __sockets) // SHIELD
    if (__isSocket(ws) && __socketScope(ws) === scope) __sockets.delete(id); // SHIELD
  for (const entry of __stubEntries.values()) {
    if (entry.scope !== scope) continue;
    entry.released = true;
    __stubEntries.delete(entry.id);
    __dropOrigin(entry); // SHIELD
    __ctxAbort(entry.ctx, new __ActorAbort(__releasedStubError()));
  }
};
const __releasedStubError = () => new Error(
  "The Durable Object that returned this RPC stub no longer runs on " +
  "this node.");
const __disposeStub = (meta, collected = false) => { // SHIELD
  if (meta.disposed) return;
  meta.disposed = true;
  __stubFinalizer.unregister(meta); // SHIELD
  __ctxUnregister(meta);
  const entry = meta.entry;
  if (--entry.refs > 0) return;
  __stubEntries.delete(entry.id);
  const disposer = entry.target?.[Symbol.dispose];
  if (typeof disposer !== "function") return __dropOrigin(entry); // SHIELD
  __runDisposer(entry, () => disposer.call(entry.target), collected); // SHIELD
};
const __stubDisposedError = () =>
  new Error("RPC stub used after being disposed.");
const __rpcNoClone = () => {};
const __rpcNoSuchMethod = (prop) => new TypeError(
  'The RPC receiver does not implement the method "' + prop + '".');
const __rpcBindMethod = (value, receiver) =>
  Reflect.apply(Function.prototype.bind, value, [receiver]);
const __stubResolve = (target, prop) => {
  if (target instanceof __cf.RpcTarget) {
    if (Object.hasOwn(target, prop) || !(prop in target) ||
        prop in Object.prototype) throw __rpcNoSuchMethod(prop);
  } else if (!Object.hasOwn(target, prop)) {
    throw __rpcNoSuchMethod(prop);
  }
  const value = target[prop];
  return typeof value === "function" && !__stubMeta.has(value) &&
      !(value instanceof __cf.RpcPromise) &&
      !(value instanceof __cf.RpcProperty)
    ? __rpcBindMethod(value, target) : value;
};
const __wsDisconnect = () => new Error(
  "WritableStream received over RPC was disconnected because " +
  "the remote execution context has endeded.");
const __rsDisconnect = () => new Error(
  "ReadableStream received over RPC disconnected prematurely.");
const __rpcStreamMeta = new WeakMap();
const __readableBridge = (reader) => {
  const bridge = {
    done: false,
    async read() {
      let result;
      try {
        result = await reader.read();
      } catch (error) {
        bridge.done = true;
        throw error;
      }
      if (result.done) bridge.done = true;
      return result;
    },
    cancel() {
      if (bridge.done) return;
      bridge.done = true;
      reader.cancel(__rsDisconnect()).catch(() => {});
    },
    [Symbol.dispose]() { bridge.cancel(); },
  };
  return bridge;
};
const __writableBridge = (writer) => {
  const bridge = {
    done: false,
    write: (chunk) => writer.write(chunk),
    close() {
      bridge.done = true;
      return writer.close();
    },
    abort() {
      bridge.done = true;
      return writer.abort(__wsDisconnect());
    },
    [Symbol.dispose]() {
      if (!bridge.done) bridge.abort().catch(() => {});
    },
  };
  return bridge;
};
const __liftStream = (v) => {
  const readable = v instanceof ReadableStream;
  const key = readable ? "__cellobjects$rs" : "__cellobjects$ws";
  const meta = __rpcStreamMeta.get(v);
  if (meta !== undefined && !meta.disposed && !v.locked) {
    meta.disposed = true;
    __ctxUnregister(meta);
    if (__liftLedger !== null) __liftLedger.moved.push(meta); // SHIELD
    return { [key]: meta.entry.id, t: __stubIsolate };
  }
  if (v.locked)
    throw new TypeError(readable
      ? "The ReadableStream has been locked to a reader."
      : "The WritableStream has been locked to a writer.");
  const bridge = readable
    ? __readableBridge(v.getReader())
    : __writableBridge(v.getWriter());
  return { [key]: __liftEntry(bridge).id, t: __stubIsolate }; // SHIELD
};
const __rpcSignalMeta = new WeakMap();
const __rpcSignalReceivers = new Map();
const __rpcSignalSourceFinalizer = new FinalizationRegistry(
  (id) => __rpc_signal_release(id));
const __rpcSignalReceiverFinalizer = new FinalizationRegistry(
  ({ id, subscription }) =>
    __rpc_signal_unsubscribe(id, subscription));
const __rpcSignalReasonOut = (reason) => {
  if (reason instanceof DOMException)
    return __sc_encode({ d: true, n: reason.name, m: reason.message });
  try {
    return __sc_encode({ v: reason });
  } catch {
    return __sc_encode({ v: new Error(String(reason)) });
  }
};
const __rpcSignalReasonIn = (bytes) => {
  const reason = __sc_decode(bytes);
  return reason.d
    ? new DOMException(reason.m, reason.n)
    : reason.v;
};
const __rpcSignalSubscribe = (receiver) => {
  const signal = receiver.signal.deref();
  if (signal === undefined) return false;
  const pending = __rpc_signal_wait(receiver.id);
  receiver.subscription = pending.__cellobjectsRpcSignalSubscription;
  pending.then((reason) => {
    const target = receiver.signal.deref();
    if (target !== undefined && reason.byteLength !== 0)
      __abortSignal(target, __rpcSignalReasonIn(reason));
  });
  __rpcSignalReceiverFinalizer.unregister(receiver);
  __rpcSignalReceiverFinalizer.register(signal, receiver, receiver);
  return true;
};
const __liftSignal = (signal) => {
  let meta = __rpcSignalMeta.get(signal);
  if (meta === undefined) {
    const id = __rpc_signal_new();
    meta = { id };
    __rpcSignalMeta.set(signal, meta);
    __rpcSignalSourceFinalizer.register(signal, id);
    if (signal.aborted) {
      __rpc_signal_abort(id, __rpcSignalReasonOut(signal.reason));
    } else {
      signal.addEventListener("abort", (event) => {
        __rpc_signal_abort(id,
          __rpcSignalReasonOut(event.target.reason));
      }, { once: true });
    }
  }
  const marker = { "__cellobjects$sig": meta.id, a: signal.aborted };
  if (signal.aborted) marker.r = __rpcSignalReasonOut(signal.reason);
  return marker;
};
const __rpcSignalRefresh = () => {
  for (const [id, receivers] of __rpcSignalReceivers) {
    const state = __rpc_signal_poll(id);
    const live = new Set();
    for (const receiver of receivers) {
      const signal = receiver.signal.deref();
      if (signal === undefined) continue;
      if (state instanceof Uint8Array)
        __abortSignal(signal, __rpcSignalReasonIn(state));
      else if (state !== null && __rpcSignalSubscribe(receiver))
        live.add(receiver);
    }
    if (live.size === 0 || state === null || state instanceof Uint8Array)
      __rpcSignalReceivers.delete(id);
    else
      __rpcSignalReceivers.set(id, live);
  }
};
const __stubLift = (value, allowCapabilities = true, originals) => {
  let lifted = false;
  let caps = false;
  const seen = new Map();
  const ctx = __ctxNow();
  const liftBody = (v) => {
    if (v._bodyBytes !== null) return v._bodyBytes;
    caps = true;
    return __liftStream(v.body);
  };
  const lift = (v) => {
    if (v === null ||
        (typeof v !== "object" && typeof v !== "function")) return v;
    const cached = seen.get(v);
    if (cached !== undefined) return cached;
    const meta = __stubMeta.get(v);
    if (meta) {
      if (!allowCapabilities) return v;
      lifted = true;
      caps = true;
      if (meta.disposed) throw __stubDisposedError();
      if (meta.ctx !== ctx) throw __ctxError("Client");
      meta.disposed = true;
      __ctxUnregister(meta);
      if (__liftLedger !== null) __liftLedger.moved.push(meta); // SHIELD
      const marker = { "__cellobjects$stub": meta.entry.id,
                       t: __stubIsolate, c: meta.callable };
      seen.set(v, marker);
      return marker;
    }
    const svc = __svcMeta.get(v);
    if (svc !== undefined) {
      if (!allowCapabilities) return v;
      lifted = true;
      caps = true;
      const marker = { "__cellobjects$svc": svc.name, t: __stubIsolate };
      seen.set(v, marker);
      if (svc.props !== undefined) marker.p = lift(svc.props);
      return marker;
    }
    if (v instanceof __cf.RpcPromise || v instanceof __cf.RpcProperty)
      throw new DOMException(
        'Could not serialize object of type "' +
        (v instanceof __cf.RpcPromise ? "RpcPromise" : "RpcProperty") +
        '". This type does not support serialization.',
        "DataCloneError");
    if (typeof v === "function" || v instanceof __cf.RpcTarget) {
      if (!allowCapabilities) return v;
      lifted = true;
      caps = true;
      const marker = { "__cellobjects$stub": __liftEntry(v).id, // SHIELD
                       t: __stubIsolate,
                       c: typeof v === "function" };
      seen.set(v, marker);
      return marker;
    }
    const doId = __doStubMeta.get(v);
    if (doId !== undefined) {
      if (!allowCapabilities) return v;
      lifted = true;
      caps = true;
      const marker = { "__cellobjects$do": doId._className,
                       v: doId._value, n: v.name ?? null };
      seen.set(v, marker);
      return marker;
    }
    let marker;
    if (v instanceof Headers) {
      if (!allowCapabilities) return v;
      marker = { "__cellobjects$hdr": [...v] };
    } else if (v instanceof Blob) {
      if (!allowCapabilities) return v;
      marker = { "__cellobjects$blob": v._bytes, y: v.type };
      if (v instanceof File) {
        marker.n = v.name;
        marker.m = v.lastModified;
      }
    } else if (v instanceof Request) {
      if (!allowCapabilities) return v;
      marker = { "__cellobjects$req": v.url, m: v.method,
                 h: [...v.headers], r: v.redirect, c: v.cf,
                 b: liftBody(v) };
    } else if (__isResponse(v)) { // SHIELD
      if (!allowCapabilities) return v;
      marker = { "__cellobjects$res": v.status,
                 t: v.statusText ||
                    __STATUS_TEXT[v.status] || "",
                 h: [...v.headers], c: v.cf,
                 e: v.type === "error",
                 b: v.body === null ? null : liftBody(v) };
    } else if (v instanceof ReadableStream ||
               v instanceof WritableStream) {
      if (!allowCapabilities) return v;
      caps = true;
      marker = __liftStream(v);
    } else if (v instanceof AbortSignal) {
      marker = __liftSignal(v);
    }
    if (marker !== undefined) {
      lifted = true;
      seen.set(v, marker);
      return marker;
    }
    const proto = Object.getPrototypeOf(v);
    if (!Array.isArray(v) &&
        proto !== Object.prototype && proto !== null) {
      if (__util_proxy_details(v) !== undefined)
        throw new DOMException(
          "Proxy could not be serialized because it is not a " +
          "valid RPC receiver type. The Proxy must emulate either " +
          "a plain object or an RpcTarget, as indicated by the " +
          "Proxy's prototype chain.", "DataCloneError");
      return v;
    }
    const out = Array.isArray(v) ? [] : {};
    seen.set(v, out);
    for (const key of Object.keys(v)) out[key] = lift(v[key]);
    const disposerSource = originals?.get(v) ?? v;
    const disposer = disposerSource[Symbol.dispose];
    if (allowCapabilities && !Array.isArray(v) &&
        typeof disposer === "function") {
      lifted = true;
      caps = true;
      out["__cellobjects$disp"] =
        __liftEntry(__rpcBindMethod(disposer, disposerSource)).id; // SHIELD
    }
    return out;
  };
  const ledger = { made: [], moved: [] }; // SHIELD
  const outer = __liftLedger; // SHIELD
  __liftLedger = ledger; // SHIELD
  let tree; // SHIELD
  try { // SHIELD
    tree = lift(value); // SHIELD
  } catch (error) {
    __liftUndo(ledger); // SHIELD
    throw error; // SHIELD
  } finally { // SHIELD
    __liftLedger = outer; // SHIELD
  } // SHIELD
  return lifted ? { tree, caps, ledger } : null; // SHIELD
};
const __reviveBlob = (marker, bytes) => {
  const blob = marker.n !== undefined
    ? new File([], marker.n,
        { type: marker.y, lastModified: marker.m })
    : new Blob([], { type: marker.y });
  blob._bytes = bytes;
  blob.size = bytes.byteLength;
  return blob;
};
const __adoptBody = (target, bytes) => {
  target._bodyBytes = bytes;
  target._body = undefined;
  const body = target.body;
  if (body !== null) {
    body._st.bytes = bytes;
    body.__cellobjectsBodyBytes = bytes;
    body._expectedLength = bytes.byteLength;
  }
};
const __reviveRequest = (marker, url, revive) => {
  if (!(marker.b instanceof Uint8Array))
    return new Request(url, { method: marker.m,
      headers: marker.h, redirect: marker.r, cf: marker.c,
      body: revive(marker.b) });
  const req = new Request(url, { method: marker.m,
    headers: marker.h, redirect: marker.r, cf: marker.c });
  __adoptBody(req, marker.b);
  return req;
};
const __reviveResponse = (marker, revive) => {
  const bytes = marker.b instanceof Uint8Array;
  const res = new Response(
    marker.b === null ? null : bytes ? "" : revive(marker.b), {
      status: marker["__cellobjects$res"], statusText: marker.t,
      headers: marker.h, cf: marker.c });
  if (bytes) __adoptBody(res, marker.b);
  if (marker.e) res.type = "error";
  return res;
};
const __foreignStreamOp = () => Promise.reject(new Error(
  "RPC streams cannot cross isolate boundaries yet."));
const __reviveStream = (marker, id, readable, handles) => {
  const entry = marker.t === __stubIsolate
    ? __stubEntries.get(id) : undefined;
  if (entry === undefined)
    return readable
      ? new ReadableStream({ pull: __foreignStreamOp })
      : new WritableStream({ write: __foreignStreamOp,
          close: __foreignStreamOp, abort: __foreignStreamOp });
  const meta = { entry, disposed: false, ctx: __ctxNow() };
  __ctxRegister(meta);
  handles.push(meta);
  const stream = readable
    ? new ReadableStream({
        async pull(controller) {
          let result;
          try {
            result = await __stubOp(meta, ["read"], []);
          } catch {
            throw __rsDisconnect();
          }
          if (result.done) controller.close();
          else controller.enqueue(result.value);
        },
        cancel: () =>
          __stubOp(meta, ["cancel"], []).catch(() => {}),
      }, { highWaterMark: 0 })
    : new WritableStream({
        write: (chunk) => __stubOp(meta, ["write"], [chunk]),
        close: () => __stubOp(meta, ["close"], []),
        abort: () =>
          __stubOp(meta, ["abort"], []).catch(() => {}),
      });
  __rpcStreamMeta.set(stream, meta);
  __stubFinalizer.register(stream, meta, meta); // SHIELD
  return stream;
};
const __reviveSignal = (marker, id) => {
  const controller = new AbortController();
  const signal = controller.signal;
  __rpcSignalMeta.set(signal, { id });
  if (marker.a) {
    controller.abort(__rpcSignalReasonIn(marker.r));
    return controller.signal;
  }
  let receivers = __rpcSignalReceivers.get(id);
  if (receivers === undefined) {
    receivers = new Set();
    __rpcSignalReceivers.set(id, receivers);
  }
  const receiver = { id, signal: new WeakRef(signal), subscription: null };
  receivers.add(receiver);
  __rpcSignalSubscribe(receiver);
  return signal;
};
const __stubRevive = (value) => {
  const handles = [];
  const disposers = [];
  const seen = new Set();
  const revive = (v) => {
    if (v === null || typeof v !== "object") return v;
    const stubId = v["__cellobjects$stub"];
    if (stubId !== undefined) {
      const entry = v.t === __stubIsolate
        ? __stubEntries.get(stubId) : undefined;
      const stub = entry === undefined
        ? __foreignStub()
        : __makeStub(entry, v.c);
      const meta = __stubMeta.get(stub);
      if (meta) handles.push(meta);
      return stub;
    }
    const svcName = v["__cellobjects$svc"];
    if (svcName !== undefined)
      return v.t === __stubIsolate
        ? __entrypointStub(svcName, revive(v.p))
        : __foreignStub();
    const doClass = v["__cellobjects$do"];
    if (doClass !== undefined) {
      const namespace = __cell.makeNamespace(doClass);
      return namespace.get(
        new DurableObjectId(doClass, v.v, v.n ?? undefined));
    }
    const hdr = v["__cellobjects$hdr"];
    if (hdr !== undefined) return new Headers(hdr);
    const blobBytes = v["__cellobjects$blob"];
    if (blobBytes !== undefined) return __reviveBlob(v, blobBytes);
    const reqUrl = v["__cellobjects$req"];
    if (reqUrl !== undefined)
      return __reviveRequest(v, reqUrl, revive);
    if (v["__cellobjects$res"] !== undefined)
      return __reviveResponse(v, revive);
    const rsId = v["__cellobjects$rs"];
    if (rsId !== undefined)
      return __reviveStream(v, rsId, true, handles);
    const wsId = v["__cellobjects$ws"];
    if (wsId !== undefined)
      return __reviveStream(v, wsId, false, handles);
    const sigId = v["__cellobjects$sig"];
    if (sigId !== undefined) return __reviveSignal(v, sigId);
    if (seen.has(v)) return v;
    seen.add(v);
    if (Array.isArray(v)) {
      for (let i = 0; i < v.length; i++) v[i] = revive(v[i]);
      return v;
    }
    const proto = Object.getPrototypeOf(v);
    if (proto !== Object.prototype && proto !== null) return v;
    for (const key of Object.keys(v)) {
      if (key === "__cellobjects$disp") {
        const entry = __stubEntries.get(v[key]);
        if (entry) disposers.push(entry);
        delete v[key];
        continue;
      }
      v[key] = revive(v[key]);
    }
    return v;
  };
  return { value: revive(value), handles, disposers };
};
const __foreignStub = () => new Proxy(function () {}, {
  get: (_b, prop) => {
    if (prop === "then" || typeof prop !== "string") return undefined;
    return () => Promise.reject(new Error(
      "RPC stubs cannot cross isolate boundaries yet."));
  },
  apply: () => Promise.reject(new Error(
    "RPC stubs cannot cross isolate boundaries yet.")),
});
const __entrypointReserved = new Set([
  "constructor", "fetch", "connect", "alarm", "scheduled",
  "webSocketMessage", "webSocketClose", "webSocketError", "dup",
]);
const __entrypointResolve = (inst, prop) => {
  if (__entrypointReserved.has(prop))
    throw new TypeError("'" + prop +
      "' is a reserved method and cannot be called over RPC.");
  if (Object.hasOwn(inst, prop) || !(prop in inst) ||
      prop in Object.prototype)
    throw __rpcNoSuchMethod(prop);
  const value = inst[prop];
  return typeof value === "function" && !__stubMeta.has(value) &&
      !(value instanceof __cf.RpcPromise) &&
      !(value instanceof __cf.RpcProperty)
    ? __rpcBindMethod(value, inst) : value;
};
const __walkable = (v) =>
  v instanceof __cf.RpcPromise || v instanceof __cf.RpcProperty
    ? false
    : typeof v === "function" || v instanceof __cf.RpcTarget ||
      (typeof v === "object" && v !== null &&
        (Object.getPrototypeOf(v) === Object.prototype ||
          Array.isArray(v)));
const __rpcWalk = async (root, path, args, entrypointRoot) => {
  let value = root;
  for (let i = 0; i < path.length; i++) {
    const meta = __stubMeta.get(value);
    if (meta) {
      if (meta.disposed) throw __stubDisposedError();
      const rest = path.slice(i);
      return await __ctxRun(meta.entry.ctx,
        () => __rpcWalk(meta.entry.target, rest, args, false));
    }
    if (i > 0 && !__walkable(value))
      throw __rpcNoSuchMethod(path[i - 1]);
    const prop = path[i];
    const next = entrypointRoot && i === 0
      ? __entrypointResolve(value, prop)
      : __stubResolve(value, prop);
    if (i === path.length - 1) {
      if (args === null) return next;
      if (typeof next !== "function")
        throw new TypeError(
          '"' + path.join(".") + '" is not a function.');
      return next(...args);
    }
    if (next instanceof __cf.RpcPromise ||
        next instanceof __cf.RpcProperty)
      throw __rpcNoSuchMethod(prop);
    value = next;
  }
  if (args === null) return value;
  if (typeof value !== "function")
    throw new TypeError("The RPC stub is not callable.");
  return value(...args);
};
const __stubOp = (meta, path, args) => {
  if (meta.disposed) return Promise.reject(__stubDisposedError());
  const entry = meta.entry;
  if (entry.released) return Promise.reject(__releasedStubError());
  if (__abortedCtxs.size !== 0) {
    const aborted = __abortedCtxs.get(entry.ctx);
    if (aborted !== undefined)
      return Promise.reject(__postAbortError(aborted));
  }
  const argsSc = args === null ? null : __rpcOut(args, true);
  const dispatch = (async () => {
    await null;
    const cell = entry.scope;
    if (cell !== undefined && __cellBlocks.get(cell) !== undefined) { // SHIELD
      let ended; // SHIELD
      while ((ended = __gate_wait(cell, entry.section)) !== null) await ended; // SHIELD
    } // SHIELD
    if (entry.released) throw __releasedStubError(); // SHIELD
    if (__abortedCtxs.size !== 0) {
      const aborted = __abortedCtxs.get(entry.ctx);
      if (aborted !== undefined) throw __postAbortError(aborted); // SHIELD
    } // SHIELD
    const outer = __reentered; // SHIELD
    __reentered = cell !== undefined && entry.section !== null // SHIELD
      ? { cell, section: entry.section } : null; // SHIELD
    let replied; // SHIELD
    try { // SHIELD
      replied = __ctxRun(entry.ctx, () => __with_origin_context(entry.io, // SHIELD
        () => __rpcRun(async () => {
          const decoded =
            argsSc === null ? null : __rpcDesArgs(argsSc);
          try {
            return await __rpcWalk(entry.target, path,
              decoded === null ? null : decoded.args, false);
          } finally {
            if (decoded !== null)
              for (const handle of decoded.received)
                __disposeStub(handle);
          }
        }, true)));
    } finally {
      __reentered = outer; // SHIELD
    } // SHIELD
    const reply = await replied; // SHIELD
    if (__abortedCtxs.size !== 0) {
      const aborted = __abortedCtxs.get(entry.ctx);
      if (aborted !== undefined)
        throw aborted instanceof __ActorAbort
          ? aborted.reason : aborted;
    }
    return __rpcDes(reply);
  })();
  if (entry.ctx === undefined) return dispatch;
  return new Promise((resolve, reject) => {
    const untrack = __opTrack(entry.ctx, reject);
    dispatch.then(
      (value) => { untrack(); resolve(value); },
      (error) => { untrack(); reject(error); });
  });
};
const __walkLocal = (parent, path, args) => {
  for (let i = 0; i < path.length; i++) {
    const meta = __stubMeta.get(parent);
    if (meta) return __stubOp(meta, path.slice(i), args);
    const prop = path[i];
    const member = parent == null ? undefined : parent[prop];
    if (i < path.length - 1) {
      parent = member;
      continue;
    }
    if (args === null) return member;
    if (typeof member !== "function") {
      if (member === undefined) throw __rpcNoSuchMethod(prop);
      throw new TypeError('"' + prop + '" is not a function.');
    }
    return Reflect.apply(member, parent, args);
  }
  if (args === null) return parent;
  const meta = __stubMeta.get(parent);
  if (meta) return __stubOp(meta, [], args);
  if (typeof parent !== "function")
    throw new TypeError("The RPC value is not callable.");
  return parent(...args);
};
const __valueSession = (promise) => ({
  root: () => promise,
  get: (path) => promise.then((v) => __walkLocal(v, path, null)),
  call: (path, args) =>
    promise.then((v) => __walkLocal(v, path, args)),
});
const __stubSession = (meta) => ({
  get: (path) => __stubOp(meta, path, null),
  call: (path, args) => __stubOp(meta, path, args),
});
const __entrypointSession = (name, local, script, makeInst, propsSc) => ({
  get: (path) => local
    ? (async () => __rpcDes(
        await __entrypointOp(
          name, path, null, true, makeInst, __bindingProps(propsSc))))() // SHIELD
    : (async () => __rpcDes(
        await __svc_rpc(
          script, name, JSON.stringify(path), null, propsSc)))(),
  call: (path, args) => (async () => {
    const argsSc = __rpcOut(args, local);
    if (local)
      return __rpcDes(await __entrypointOp(
        name, path, argsSc, true, makeInst, __bindingProps(propsSc))); // SHIELD
    return __rpcDes(
      await __svc_rpc(
        script, name, JSON.stringify(path), argsSc, propsSc));
  })(),
});
const __makeNode = (session, path, ctx) => {
  let promise;
  const value = () => promise ??= (() => {
    if (path.length === 0) return session.root();
    if (ctx !== null && ctx !== __ctxNow())
      return Promise.reject(__ctxError("Pipeline"));
    return session.get(path);
  })();
  const brand =
    path.length === 0 ? __cf.RpcPromise : __cf.RpcProperty;
  return new Proxy(function () {}, {
    getPrototypeOf: () => brand.prototype,
    get: (_b, p) => {
      if (p === "then")
        return (onOk, onErr) => value().then(onOk, onErr);
      if (p === "catch") return (onErr) => value().catch(onErr);
      if (p === "finally")
        return (onDone) => value().finally(onDone);
      if (typeof p !== "string") return undefined;
      if (path.length >= 5120)
        throw new TypeError(
          "RPC pipelined property chain is too deep.");
      return __makeNode(session, [...path, p], ctx);
    },
    apply: (_b, _this, args) => {
      let call;
      if (ctx !== null && ctx !== __ctxNow()) {
        call = Promise.reject(__ctxError("JsRpcPromise"));
        call.catch(() => {});
      } else {
        call = session.call(path, args);
      }
      return __makeNode(
        __valueSession(call), [], ctx ?? __ctxNow());
    },
  });
};
const __makeStub = (entry, callable) => {
  const meta =
    { entry, callable, disposed: false, ctx: __ctxNow() };
  __ctxRegister(meta);
  const stub = new Proxy(function () {}, {
    getPrototypeOf: () => __cf.RpcStub.prototype,
    get: (_b, prop) => {
      if (prop === "then") return undefined;
      if (prop === Symbol.dispose) return () => __disposeStub(meta);
      if (prop === "dup") return () => {
        if (meta.disposed) throw __stubDisposedError();
        entry.refs++;
        return __makeStub(entry, callable);
      };
      if (typeof prop !== "string") return undefined;
      return __makeNode(__stubSession(meta), [prop], __ctxNow());
    },
    apply: (_b, _this, args) => __makeNode(
      __valueSession(__stubOp(meta, [], args)), [], __ctxNow()),
  });
  __stubMeta.set(stub, meta);
  __stubFinalizer.register(stub, meta, meta); // SHIELD
  return stub;
};
const __svcMeta = new WeakMap();
const __copyLoopbackProps = (props) => { // SHIELD
  const projected = __rpcProject(props); // SHIELD
  try {
    return __sc_encode(projected.tree);
  } catch (error) {
    if (__onlyBindingsRefused(projected.tree)) return undefined; // SHIELD
    throw __dataCloneError(error); // SHIELD
  } // SHIELD
}; // SHIELD
const __onlyBindingsRefused = (tree) => { // SHIELD
  let found = false;
  const seen = new Map();
  const strip = (v) => { // SHIELD
    if (v === null || (typeof v !== "object" && typeof v !== "function"))
      return v;
    if (__svcMeta.has(v) || __outboundMeta.has(v)) { // SHIELD
      found = true; // SHIELD
      return null; // SHIELD
    } // SHIELD
    const cached = seen.get(v);
    if (cached !== undefined) return cached;
    if (v instanceof Map) {
      const out = new Map();
      seen.set(v, out);
      for (const [key, entry] of v) out.set(strip(key), strip(entry)); // SHIELD
      return out;
    }
    if (v instanceof Set) {
      const out = new Set();
      seen.set(v, out);
      for (const entry of v) out.add(strip(entry)); // SHIELD
      return out;
    }
    if (Array.isArray(v) || Object.getPrototypeOf(v) === Object.prototype) { // SHIELD
      const out = Array.isArray(v) ? new Array(v.length) : {}; // SHIELD
      seen.set(v, out);
      for (const key of Object.keys(v)) out[key] = strip(v[key]); // SHIELD
      return out; // SHIELD
    } // SHIELD
    return v; // SHIELD
  }; // SHIELD
  const stripped = strip(tree); // SHIELD
  if (!found) return false; // SHIELD
  try { // SHIELD
    __sc_encode(stripped); // SHIELD
    return true;
  } catch {
    return false;
  }
};
const __entrypointStub = (name, props) => {
  const propsSc = props === undefined ? undefined : __copyLoopbackProps(props); // SHIELD
  const own = propsSc === undefined ? props : __bindingProps(propsSc); // SHIELD
  let inst; // SHIELD
  const makeInst = props === undefined || propsSc !== undefined ? undefined : () => { // SHIELD
    if (inst !== undefined) return inst;
    const cls = __cell.entrypoints[name];
    if (typeof cls !== "function")
      throw new TypeError(
        "The entrypoint " + name + " cannot carry props.");
    inst = __constructEntrypoint(cls, props);
    return inst;
  };
  const session = __entrypointSession(name, true, null, makeInst, propsSc); // SHIELD
  const stub = new Proxy(function () {}, {
    getPrototypeOf: () => __cf.ServiceStub.prototype,
    get: (_b, prop) => {
      if (prop === "then") return undefined;
      if (typeof prop !== "string") return undefined;
      if (prop === "getRpcMethodForTestOnly")
        return (n) => __makeNode(session, [String(n)], null);
      if (prop === "fetch")
        return (input, init) => __makeServiceBinding(
          __cell.script, name === "default" ? null : name,
          props === undefined ? undefined : propsSc ?? __rpcOut(props, false), // SHIELD
        ).fetch(input, init);
      return __makeNode(session, [prop], null);
    },
    apply: (_b, _this, args) =>
      __entrypointStub(name, args[0]?.props),
  });
  __svcMeta.set(stub, { name, props: own }); // SHIELD
  __outboundMeta.set(stub, {
    script: __cell.script,
    entrypoint: name,
    props: own,
  });
  return stub;
};
const __storedSentinel = {};
const __storedLift = (value) => {
  let lifted = false;
  const seen = new Map();
  const lift = (v) => {
    if (v === null ||
        (typeof v !== "object" && typeof v !== "function")) return v;
    const cached = seen.get(v);
    if (cached !== undefined) return cached;
    if (__stubMeta.has(v) || v instanceof __cf.RpcTarget)
      throw new DOMException(
        "Durable Object storage can only store stubs with " +
        "durable identity: service stubs from ctx.exports and " +
        "Durable Object stubs. This value is a transient RPC " +
        "handle that would not survive a restart.",
        "DataCloneError");
    const svc = __svcMeta.get(v);
    if (svc !== undefined) {
      lifted = true;
      const marker = { "__cellobjects$svc": svc.name };
      seen.set(v, marker);
      if (svc.props !== undefined) marker.p = lift(svc.props);
      return marker;
    }
    if (v instanceof __cf.RpcPromise ||
        v instanceof __cf.RpcProperty)
      throw new DOMException(
        'Could not serialize object of type "' +
        (v instanceof __cf.RpcPromise ? "RpcPromise" : "RpcProperty") +
        '". This type does not support serialization.',
        "DataCloneError");
    if (typeof v === "function") return v;
    const doId = __doStubMeta.get(v);
    if (doId !== undefined) {
      lifted = true;
      const marker = { "__cellobjects$do": doId._className,
                       v: doId._value, n: v.name ?? null };
      seen.set(v, marker);
      return marker;
    }
    if (Array.isArray(v)) {
      const out = [];
      seen.set(v, out);
      for (let i = 0; i < v.length; i++) out[i] = lift(v[i]);
      return out;
    }
    const proto = Object.getPrototypeOf(v);
    if (proto !== Object.prototype && proto !== null)
      return v;
    const out = {};
    seen.set(v, out);
    for (const key of Object.keys(v)) out[key] = lift(v[key]);
    return out;
  };
  const tree = lift(value);
  return lifted ? tree : null;
};
const __storedBytes = (value, error) => {
  const tree = __storedLift(value);
  if (tree === null) throw error;
  return __tagged(1, __sc_encode(tree));
};
const __storedRevive = (value) => {
  const seen = new Set();
  const revive = (v) => {
    if (v === null || typeof v !== "object") return v;
    const svcName = v["__cellobjects$svc"];
    if (svcName !== undefined)
      return __entrypointStub(svcName, revive(v.p));
    const doClass = v["__cellobjects$do"];
    if (doClass !== undefined)
      return __cell.makeNamespace(doClass).get(
        new DurableObjectId(doClass, v.v, v.n ?? undefined));
    if (seen.has(v)) return v;
    seen.add(v);
    if (Array.isArray(v)) {
      for (let i = 0; i < v.length; i++) v[i] = revive(v[i]);
      return v;
    }
    const proto = Object.getPrototypeOf(v);
    if (proto !== Object.prototype && proto !== null) return v;
    for (const key of Object.keys(v)) v[key] = revive(v[key]);
    return v;
  };
  return revive(value);
};
const __unwrapStored = (v) =>
  Array.isArray(v) && v[0] === __storedSentinel
    ? __storedRevive(v[1]) : v;
const __unwrapStoredMap = (v) => {
  if (!Array.isArray(v) || v[0] !== __storedSentinel) return v;
  const map = v[1];
  for (const [key, value] of map)
    map.set(key, __unwrapStored(value));
  return map;
};
let __ctxExportsCache;
const __ctxExports = () => __ctxExportsCache ??= (() => {
  const out = {};
  for (const name of Object.keys(__cell.entrypoints))
    out[name] = __entrypointStub(name, undefined);
  for (const name of Object.keys(__cell.objectEntrypoints))
    out[name] = __entrypointStub(name, undefined);
  for (const name of Object.keys(__cell.doExports)) {
    if (__runtimeClasses.has(name)) continue;
    out[name] = Object.hasOwn(__cell.namespaceKeys, name)
      ? __cell.makeNamespace(name)
      : __makeLoopbackDurableObjectClass(name);
  }
  return out;
})();
const __rpcOut = (value, lift) => {
  const projected = __rpcProject(value);
  try {
    return __sc_encode(projected.tree);
  } catch (error) {
    const lifted = __stubLift(projected.tree, lift, projected.originals);
    if (lifted === null) throw __dataCloneError(error);
    try {
      return __tagged(
        lifted.caps ? 1 : 2, __sc_encode(lifted.tree));
    } catch (error_) {
      __liftUndo(lifted.ledger); // SHIELD
      throw __dataCloneError(error_);
    }
  }
};
const __rpcErrOut = (error) => {
  const props = error instanceof Error
    ? { ...error, name: error.name } : {};
  let sc;
  try {
    sc = __sc_encode([error, props]);
  } catch {
    const error_ = new Error(String(error?.message ?? error));
    sc = __sc_encode([error_, { name: String(error?.name ?? "Error") }]);
  }
  return __tagged(0, sc);
};
const __rpcRun = async (body, lift) => {
  try {
    return __rpcOut(await body(), lift);
  } catch (error) {
    return __rpcErrOut(error);
  }
};
const __rpcDesArgs = (bytes) => {
  if (bytes[0] === 0xff)
    return { args: __sc_decode(bytes), received: [] };
  const revived = __stubRevive(__sc_decode(bytes.subarray(1)));
  return { args: revived.value, received: revived.handles };
};
const __rpcDes = (bytes) => {
  if (bytes[0] === 0xff) return __sc_decode(bytes);
  if (bytes[0] === 1 || bytes[0] === 2) {
    const { value, handles, disposers } =
      __stubRevive(__sc_decode(bytes.subarray(1)));
    if (value !== null && typeof value === "object" &&
        !__stubMeta.has(value) &&
        (handles.length > 0 || disposers.length > 0)) {
      Object.defineProperty(value, Symbol.dispose, {
        configurable: true,
        value: () => {
          for (const handle of handles) __disposeStub(handle);
          for (const entry of disposers) {
            __stubEntries.delete(entry.id);
            __runDisposer(entry, () => entry.target(), false); // SHIELD
          }
        },
      });
    }
    return value;
  }
  const [error, props] = __sc_decode(bytes.subarray(1));
  if (error instanceof Error) {
    Object.assign(error, props);
    error.remote = true;
    const local = new Error().stack;
    error.stack = error.name + ": " + error.message +
      local.slice(local.indexOf("\n"));
  }
  throw error;
};
const __fetcherStatus = (res, method) => {
  if (res.status >= 200 && res.status < 300) return;
  throw new Error("HTTP " + method + " request failed: " + res.status +
    " " + (res.statusText || __STATUS_TEXT[res.status] || ""));
};
const __fetcherHelper = (fetch, prop) => {
  if (prop === "get") return async (url, type) => {
    const res = await fetch(url, { method: "GET" });
    if (res.status === 404 || res.status === 410) return null;
    __fetcherStatus(res, "GET");
    if (type === "stream")
      return res.body ?? new ReadableStream({ start(c) { c.close(); } });
    if (type === "arrayBuffer") return res.arrayBuffer();
    if (type === "json") return res.json();
    return res.text();
  };
  if (prop === "put") return async (url, body, options) => {
    const { expiration, expirationTtl } = options ?? {};
    if (expiration !== undefined || expirationTtl !== undefined) {
      const url_ = new URL(url);
      if (expiration !== undefined)
        url_.searchParams.append("expiration", expiration);
      if (expirationTtl !== undefined)
        url_.searchParams.append("expiration_ttl", expirationTtl);
      url = url_.toString();
    }
    __fetcherStatus(await fetch(url, { method: "PUT", body }), "PUT");
  };
  return async (url) => {
    __fetcherStatus(await fetch(url, { method: "DELETE" }), "DELETE");
  };
};
function makeNamespace(className) {
  const namespaceKey = __cell.namespaceKeys[className];
  if (typeof namespaceKey !== "string")
    throw new Error("no Durable Object namespace key for " + className);
  return new DurableObjectNamespace(className, namespaceKey);
}
class DurableObjectNamespace {
  constructor(className, namespaceKey) {
    Object.defineProperty(this, "_className", { value: className });
    Object.defineProperty(this, "_namespaceKey", { value: namespaceKey });
  }
  idFromName(name) {
    name = String(name);
    return new DurableObjectId(
      this._className, __do_id(this._namespaceKey, "name", name), name,
    );
  }
  idFromString(value) {
    return new DurableObjectId(
      this._className, __do_id(this._namespaceKey, "validate", String(value)),
    );
  }
  newUniqueId(options = {}) {
    const jurisdiction = options == null ? undefined : options.jurisdiction;
    if (jurisdiction != null)
      throw new Error("Jurisdiction restrictions are not implemented");
    return new DurableObjectId(
      this._className, __do_id(this._namespaceKey, "unique", ""),
    );
  }
  jurisdiction(value) {
    if (value == null) return this;
    throw new Error("Jurisdiction restrictions are not implemented");
  }
  getByName(name, options) {
    return this.get(this.idFromName(name), options);
  }
  get(id) {
    const className = this._className;
    if (!(id instanceof DurableObjectId) || id._className !== className)
      throw new TypeError("Durable Object ID is not valid for this namespace");
    const scope = id._scope();
    const nm = id.name;
    const dispatchName = nm === undefined ? undefined
      : nm.length < 256 || new TextEncoder().encode(nm).length <= 1024
        ? nm : undefined;
    if (dispatchName !== undefined) __cell.idNames[scope] = dispatchName;
    const target = { id, name: dispatchName };
    const abortMarker = "__CELLOBJECTS_ACTOR_ABORT__:";
    const processExitMarker = "__CELLOBJECTS_PROCESS_EXIT__:";
    let brokenReason = null;
    let wasReset = false; // SHIELD
    const brokenError = () => { // SHIELD
      const error = new Error(brokenReason); // SHIELD
      if (!wasReset) return error; // SHIELD
      if (brokenReason === "Alarm exceeded its allowed execution time") error.overloaded = true; // SHIELD
      error.durableObjectReset = true; // SHIELD
      return error;
    };
    const invoke = async (operation) => {
      if (brokenReason !== null) throw brokenError(); // SHIELD
      try {
        return await operation();
      } catch (error) {
        const routingError = __durableObjectRoutingError(error);
        if (routingError !== null) throw routingError;
        const message = String(error && error.message || error);
        const marker = [abortMarker, processExitMarker]
          .find((candidate) => message.includes(candidate));
        if (!marker) throw error;
        brokenReason = message.slice(message.indexOf(marker) + marker.length);
        wasReset = marker === abortMarker; // SHIELD
        throw brokenError(); // SHIELD
      }
    };
    const fetchOnce = async (req) => {
        const signal = req._signalForSubrequests;
        if (signal?.aborted) throw signal.reason;
        const bodyStreamId =
          req._bodyBytes === null && req.body && req.body.__cellobjectsStreamId !== undefined
            ? req.body.__cellobjectsStreamId
            : undefined;
        const body_ = bodyStreamId !== undefined
          ? new Uint8Array()
          : req._bodyBytes === null
            ? await req._consume()
            : req._bodyBytes;
        if (bodyStreamId !== undefined) {
          req.bodyUsed = true;
          req.body.getReader();
        }
        const headersJson = req._headersJson !== undefined
          ? req._headersJson
          : JSON.stringify(req.headers.__cellobjectsHeaderList);
        let call;
        const r = __hostAnswer(await invoke(() => { // SHIELD
          if (!signal) return __do_call(
            scope, dispatchName ?? null, req.url, req.method, body_,
            headersJson, bodyStreamId,
          );
          call = __do_call_cancellable( // SHIELD
            scope, dispatchName ?? null, req.url, req.method, body_,
            headersJson, bodyStreamId,
          );
          return __awaitCancellableDoCall(call, signal); // SHIELD
        }));
        const body = r.streamId !== undefined
          ? new CellObjectsHttpBodyStream(r.streamId, signal && { // SHIELD
            signal, withdraw: () => __do_call_cancel(call.__cellobjectsCancelId), // SHIELD
          }) // SHIELD
          : r.body !== undefined
            ? r.body
            : Uint8Array.from(r.bodyBytes || []);
        return __setResponseTarget(new __Response(body, { // SHIELD
          status: r.status,
          headers: r.headers,
          webSocket: r.status === 101 && r.wsTarget
            ? __boundSocket(r.wsTarget) // SHIELD
            : undefined, // SHIELD
        }), r.wsTarget); // SHIELD
    };
    const doFetch = async (input, init) => {
      const req = new Request(input, init);
      const replay = __lazyRedirectState(req);
      return __followThrough(await fetchOnce(req), req, replay,
        (url, next) => fetchOnce(new Request(url, next)));
    };
    const stub = new Proxy(target, { get: (_target, prop) => {
      if (prop === "then") return undefined;
      if (Reflect.has(_target, prop)) return Reflect.get(_target, prop);
      if (prop === "fetch") return doFetch;
      if (typeof prop !== "string") return undefined;
      if (__cell.compat.fetcherGetPutDelete &&
          (prop === "get" || prop === "put" || prop === "delete"))
        return __fetcherHelper(doFetch, prop);
      return async (...args) => invoke(
        async () => __rpcDes(await __rpc_call(
          scope, dispatchName ?? null, prop, __rpcOut(args, true),
        )),
      );
    }});
    __doStubMeta.set(stub, id);
    return stub;
  }
}
const __attachResponseRequestCancellation = (
  response,
  requestController,
  wrapBody,
) => {
  if (!__isResponse(response) || // SHIELD
      response._bodyBytes !== null ||
      response.body === null) {
    return;
  }
  const requestControllers = Array.isArray(
    response.__cellobjectsRequestControllers,
  )
    ? response.__cellobjectsRequestControllers
    : [requestController];
  if (requestControllers !== response.__cellobjectsRequestControllers) {
    Object.defineProperty(response, "__cellobjectsRequestControllers", {
      value: requestControllers,
    });
  } else {
    requestControllers.push(requestController);
  }
  if (!wrapBody || response.__cellobjectsCancellationWrapped) return;
  const reader = response.body.getReader();
  response.body = new ReadableStream({
    async pull(controller) {
      const result = await reader.read();
      if (result.done) controller.close();
      else controller.enqueue(result.value);
    },
    async cancel() {
      const reason = new Error("The client has disconnected");
      for (const controller of requestControllers) {
        if (!controller.signal.aborted) controller.abort(reason);
      }
      try {
        await reader.cancel(reason);
      } catch {}
    },
  }, { highWaterMark: 0 });
  Object.defineProperty(response, "__cellobjectsCancellationWrapped", {
    value: true,
  });
};
const __incomingBodyStream = (streamId, headersJson) => { // SHIELD
  const stream = new CellObjectsHttpBodyStream(streamId); // SHIELD
  const named = /\["content-length","(\d{1,15})"\]/i.exec(headersJson); // SHIELD
  if (named !== null) stream.__cellobjectsDeclaredLength = Number(named[1]); // SHIELD
  return stream;
};
__cellobjects.__makeIncomingRequest = (
  url, method, body, headersJson, streamId,
) => __makeRequest(
  url, method,
  streamId === undefined ? body : __incomingBodyStream(streamId, headersJson), // SHIELD
  headersJson, undefined, true);
const __dispatchTo = __cellobjects.__dispatchTo = async (
  scope, url, method, body, headersJson, requestId = null, bodyStreamId = null,
) => {
  if (bodyStreamId !== null)
    body = __incomingBodyStream(bodyStreamId, headersJson); // SHIELD
  const requestController = new AbortController();
  if (requestId !== null)
    __incomingRequestSignals.set(
      String(requestId), requestController.signal);
  const actorEvent = __beginActorEvent(scope);
  try {
    const dispatch = (async () => {
      const inst = await _readyInstance(scope);
      return await __ctxRun(undefined, () => inst.fetch(
        __makeRequest(
          url,
          method,
          body,
          headersJson,
          requestController.signal,
          true,
        )));
    })();
    const response = await dispatch;
    __attachResponseRequestCancellation(response, requestController, false);
    if (__isResponse(response) && response.status === 101 && // SHIELD
        __isSocket(response.webSocket) && !__socketTarget(response.webSocket)) { // SHIELD
      const socket = response.webSocket._peer;
      const target = __target(__socketId(response.webSocket), scope); // SHIELD
      __setSocketTarget(response.webSocket, target); // SHIELD
      if (__isSocket(socket)) { // SHIELD
        __setSocketTarget(socket, target); // SHIELD
        __setSocketScope(socket, scope); // SHIELD
        if (!socket._hibernatable)
          __ws_accept_regular(__socketId(socket), scope); // SHIELD
        __sockets.set(__socketId(socket), socket); // SHIELD
        socket._flushPending();
      }
    }
    if (__isResponse(response) && response.status === 101 && // SHIELD
        __isSocket(response.webSocket)) // SHIELD
      response.webSocket._handedOff = true; // SHIELD
    return response;
  } finally {
    if (requestId !== null) { // SHIELD
      __hangup_held(scope, requestId); // SHIELD
      __incomingRequestSignals.delete(String(requestId));
    }
    __endActorEvent(actorEvent);
  }
};
const __rpcTargetMethod = async (scope, method) => {
  const inst = await _readyInstance(scope);
  if (!inst.__cellobjectsState._rpcOk)
    throw new TypeError(
      "The receiving Durable Object does not support RPC, because " +
      "its class was not declared with `extends DurableObject`. In " +
      "order to enable RPC, make sure your class extends the " +
      "special class `DurableObject`, which can be imported from " +
      "the module \"cloudflare:workers\".");
  const fn = inst[method];
  if (typeof fn !== "function")
    throw new TypeError(method + " is not a function");
  return [inst, fn];
};
__cellobjects.__dispatchRpc = async (scope, method, args) => {
  const actorEvent = __beginActorEvent(scope);
  try {
    if (typeof args === "string") {
      const [inst, fn] = await __rpcTargetMethod(scope, method);
      const result = await fn.apply(inst, JSON.parse(args));
      return JSON.stringify(result) ?? "null";
    }
    return await __ctxRun(undefined, () => (async () => {
      const decoded = __rpcDesArgs(args);
      try {
        return await __rpcRun(async () => {
          if (__brokenActors.size !== 0) {
            const broken = __brokenActors.get(scope);
            if (broken !== undefined) throw broken;
          }
          const [inst, fn] = await __rpcTargetMethod(scope, method);
          return fn.apply(inst, decoded.args);
        }, true);
      } finally {
        for (const handle of decoded.received) __disposeStub(handle);
      }
    })());
  } finally {
    __endActorEvent(actorEvent);
  }
};
const __entrypointClass = (name) => {
  const cls = __cell.entrypoints[name];
  if (typeof cls !== "function") {
    if (__cell.classes[name] !== undefined || __cell.doExports[name])
      throw new TypeError(
        `The entrypoint name ${name} refers to a Durable Object ` +
        "class, but the incoming request is trying to invoke it as " +
        "a stateless worker.");
    throw new TypeError(
      `The entrypoint name ${name} was not found in this worker. ` +
      "Ensure the worker exports an entrypoint with that name.");
  }
  return cls;
};
const __constructEntrypoint = (cls, props) => {
  const ctx = __beginEvent(props);
  try {
    return new cls(ctx, __cell.env);
  } finally {
    const drain = __endEvent();
    if (drain !== null) __wait_until(drain);
  }
};
const __newEntrypointInstance = (name, props) =>
  __constructEntrypoint(__entrypointClass(name), props);
const __noHandler = (name, method) =>
  method === "fetch" && name === "default"
    ? new Error("Handler does not export a fetch() function.")
    : new TypeError(
      `Entrypoint ${JSON.stringify(name)} has no ${method} handler`);

const __dispatchEntrypointMethod = async (name, method, arg, props) => {
  const handler = __cell.objectEntrypoints[name];
  if (handler !== undefined) {
    if (typeof handler[method] !== "function")
      throw __noHandler(name, method);
    const ctx = __beginEvent(props);
    try {
      return await __ctxRun(undefined,
        () => handler[method](arg, __cell.env, ctx));
    } finally {
      __endEvent();
    }
  }
  const inst = __newEntrypointInstance(name, props);
  if (typeof inst[method] !== "function")
    throw __noHandler(name, method);
  return await __ctxRun(undefined, () => inst[method](arg));
};
const __dispatchEntrypointMethodInCurrentEvent = async (name, method, arg) => {
  const handler = __cell.objectEntrypoints[name];
  if (handler !== undefined) {
    if (typeof handler[method] !== "function")
      throw __noHandler(name, method);
    return await __ctxRun(undefined,
      () => handler[method](arg, __cell.env, __entrypointContext()));
  }
  const inst = __newEntrypointInstance(name, undefined);
  if (typeof inst[method] !== "function")
    throw __noHandler(name, method);
  return await __ctxRun(undefined, () => inst[method](arg));
};
const __dispatchEntrypointFetch = __cellobjects.__dispatchEntrypointFetch =
  (name, request, propsSc = null) =>
  __dispatchEntrypointMethod(
    name, "fetch", request, __bindingProps(propsSc)); // SHIELD
__cellobjects.__dispatchDefaultFetch = (request, _env, ctx) => // SHIELD
  __dispatchEntrypointMethod("default", "fetch", request, ctx?.props); // SHIELD
__cellobjects.__dispatchDefaultScheduled = (ctrl, _env, ctx) => // SHIELD
  __dispatchEntrypointMethod("default", "scheduled", ctrl, ctx?.props); // SHIELD
__cellobjects.__dispatchEntrypointQueue = async (name, incoming, settlement) => { // SHIELD
  let active = true;
  const { retryBatch, explicitAcks, retryMessages } = settlement; // SHIELD
  const acked = new Set(); // SHIELD
  const retries = new Map();
  const checkActive = () => {
    if (!active || settlement.closed) // SHIELD
      throw new Error("Queue event methods cannot be called after the handler returns.");
  };
  const retryDelay = (options) => {
    const value = options?.delaySeconds;
    if (value === undefined) return undefined;
    if (!Number.isInteger(value) || value < -0x8000_0000 || value > 0x7fff_ffff)
      throw new TypeError("delaySeconds must be a 32-bit integer");
    return value;
  };
  const decode = (message) => {
    switch (message.contentType) {
      case "text": return new TextDecoder().decode(message.body);
      case "bytes": return message.body;
      case "json": return JSON.parse(new TextDecoder().decode(message.body));
      case "v8": return __sc_decode(message.body);
      default: throw new TypeError(`Unknown queue content type: ${message.contentType}`);
    }
  };
  const messages = incoming.messages.map((message) => ({
    id: message.id,
    timestamp: new Date(message.timestamp),
    body: decode(message),
    attempts: message.attempts,
    ack() {
      checkActive();
      if (settlement.ackAll || retryBatch.retry || retries.has(message.id) || // SHIELD
          acked.has(message.id)) return; // SHIELD
      acked.add(message.id); // SHIELD
      explicitAcks.push(message.id); // SHIELD
    },
    retry(options) {
      checkActive();
      if (settlement.ackAll || acked.has(message.id)) return; // SHIELD
      const delaySeconds = retryDelay(options);
      const asked = retries.get(message.id); // SHIELD
      if (asked === undefined) { // SHIELD
        const retry = { msgId: message.id, delaySeconds }; // SHIELD
        retries.set(message.id, retry); // SHIELD
        retryMessages.push(retry); // SHIELD
      } else if (delaySeconds !== undefined) { // SHIELD
        asked.delaySeconds = delaySeconds; // SHIELD
      } // SHIELD
    },
  }));
  const oldest = incoming.metrics.oldestMessageTimestamp;
  const batch = {
    queue: incoming.queue,
    messages,
    metadata: {
      metrics: {
        backlogCount: incoming.metrics.backlogCount,
        backlogBytes: incoming.metrics.backlogBytes,
        oldestMessageTimestamp: oldest === undefined ? undefined : new Date(oldest),
      },
    },
    ackAll() {
      checkActive();
      if (!retryBatch.retry) settlement.ackAll = true; // SHIELD
    },
    retryAll(options) {
      checkActive();
      if (settlement.ackAll) return; // SHIELD
      retryBatch.retry = true;
      const delaySeconds = retryDelay(options);
      if (delaySeconds !== undefined) retryBatch.delaySeconds = delaySeconds;
    },
  };
  try {
    await __dispatchEntrypointMethodInCurrentEvent(name, "queue", batch);
  } catch (error) {
    settlement.outcome = "exception"; // SHIELD
    try { // SHIELD
      settlement.error = String(error); // SHIELD
    } catch { // SHIELD
      settlement.error = "queue handler rejected"; // SHIELD
    }
  } finally {
    active = false;
  }
  return settlement; // SHIELD
};
const __callObjectEntrypoint = (handler, method, args, props) => {
  const fn = handler[method];
  if (typeof fn !== "function")
    throw new TypeError(
      'The RPC receiver does not implement the method "' + method +
      '".');
  if (fn.length > 3)
    throw new TypeError(
      'Cannot call handler function "' + method + '" over RPC ' +
      "because it has the wrong number of arguments. A simple " +
      "function handler can only be called over RPC if it has " +
      "exactly the arguments (arg, env, ctx), where only the first " +
      "argument comes from the client. To support multi-argument " +
      "RPC functions, use class-based syntax (extending " +
      "WorkerEntrypoint) instead.");
  if (args.length !== 1)
    throw new TypeError(
      'Attempted to call RPC function "' + method + '" with the ' +
      "wrong number of arguments. When calling a top-level handler " +
      "function that is not declared as part of a class, you must " +
      "always send exactly one argument. In order to support " +
      "variable numbers of arguments, the server must use " +
      "class-based syntax (extending WorkerEntrypoint) instead.");
  return fn.call(handler, args[0], __cell.env, __entrypointContext(props));
};
let __nextPendingEventId = 1;
const __pendingEvents = new Map();
const __pendingEventError = () => new Error(
  "The Workers runtime canceled this request because it detected that " +
  "your Worker's code had hung and would never generate a response. " +
  "Refer to: https://developers.cloudflare.com/workers/observability/errors/");
__cellobjects.__cancelPendingEvents = (ids) => {
  for (const id of ids) __pendingEvents.get(id)?.(__pendingEventError());
};
const __entrypointOp = (name, path, argsSc, local, makeInst, props) => {
  const id = __nextCtxId++;
  return __ctxRun(id, () => {
  const pendingId = __nextPendingEventId++;
  let cancel;
  const cancellation = new Promise((_, reject) => { cancel = reject; });
  __pendingEvents.set(pendingId, cancel);
  __pending_event_begin(pendingId);
  const running = (async () => {
  const decoded = argsSc === null ? null : __rpcDesArgs(argsSc);
  let drain = null;
  try {
    const reply = await __rpcRun(async () => {
      __beginEvent();
      let result;
      try {
        const handler = __cell.objectEntrypoints[name];
        if (handler !== undefined && makeInst === undefined) {
          if (argsSc === null || path.length !== 1)
            throw __rpcNoSuchMethod(path[0]);
          result = __callObjectEntrypoint(
            handler, path[0], decoded.args, props);
        } else {
          const inst = makeInst !== undefined ? makeInst()
            : __newEntrypointInstance(name, props);
          result = __rpcWalk(inst, path,
            decoded === null ? null : decoded.args, true);
        }
      } finally {
        drain = __endEvent();
      }
      return await result;
    }, local);
    if (reply[0] !== 1 && drain !== null) await drain;
    if (__abortedCtxs.size !== 0) {
      const reason = __abortedCtxs.get(id);
      if (reason !== undefined) throw reason;
    }
    if (reply[0] !== 1) __ctxEnd(id);
    return reply;
  } finally {
    if (decoded !== null)
      for (const handle of decoded.received) __disposeStub(handle);
  }
  })();
  return Promise.race([running, cancellation]).finally(() => {
    __pendingEvents.delete(pendingId);
    __pending_event_end(pendingId);
  });
  });
};
__cellobjects.__dispatchEntrypointRpc =
  (name, path, argsSc, local = false, propsSc = null) => __entrypointOp(
    name, typeof path === "string" ? [path] : path, argsSc, local,
    undefined, __bindingProps(propsSc)); // SHIELD
const __wsStub = __cellobjects.__wsStub = (wsId) => ({
  _hibernatable: true,
  send: (data) => {
    if (data instanceof ArrayBuffer)
      __ws_send_binary(wsId, new Uint8Array(data));
    else if (ArrayBuffer.isView(data))
      __ws_send_binary(wsId,
        new Uint8Array(data.buffer, data.byteOffset, data.byteLength));
    else
      __ws_send(wsId, String(data));
  },
  close: (code = 1000, reason = "") => __ws_close(wsId, code, reason),
});
__cellobjects.__wsOpen = async (scope, wsId, protocol) => {
  const actorEvent = __beginActorEvent(scope);
  try {
    const inst = await _readyInstance(scope);
    const socket = __socketForEvent(scope, wsId); // SHIELD
    if (socket.readyState !== WebSocket.READY_STATE_CONNECTING) return;
    socket.protocol = protocol;
    socket.readyState = WebSocket.READY_STATE_OPEN;
    socket.dispatchEvent(new Event("open"));
  } finally {
    __endActorEvent(actorEvent);
  }
};
__cellobjects.__wsMessage = async (scope, wsId, msg) => {
  const actorEvent = __beginActorEvent(scope);
  try {
    const inst = await _readyInstance(scope);
    const socket = __socketForEvent(scope, wsId); // SHIELD
    if (!socket._hibernatable && typeof socket._dispatchMessage === "function")
      socket._dispatchMessage(msg);
    else if (typeof inst.webSocketMessage === "function")
      await inst.webSocketMessage(socket, msg);
  } finally {
    __endActorEvent(actorEvent);
  }
};
__cellobjects.__wsBinary = async (scope, wsId, data) => {
  const actorEvent = __beginActorEvent(scope);
  try {
    const inst = await _readyInstance(scope);
    const socket = __socketForEvent(scope, wsId); // SHIELD
    const bytes = data.buffer.slice(data.byteOffset, data.byteOffset + data.byteLength);
    if (!socket._hibernatable && typeof socket._dispatchMessage === "function")
      socket._dispatchMessage(bytes);
    else if (typeof inst.webSocketMessage === "function")
      await inst.webSocketMessage(socket, bytes);
  } finally {
    __endActorEvent(actorEvent);
  }
};
__cellobjects.__wsClosed = async (scope, wsId, code, reason, wasClean) => {
  const actorEvent = __beginActorEvent(scope);
  let socket;
  try {
    const inst = await _readyInstance(scope);
    socket = __socketForEvent(scope, wsId); // SHIELD
    if (!socket._hibernatable && typeof socket._dispatchClose === "function") { // SHIELD
      socket._dispatchClose(code, reason, wasClean);
      return;
    }
    if (__isSocket(socket)) { // SHIELD
      socket._incomingClosed = true; // SHIELD
      socket.readyState = socket._closeSent // SHIELD
        ? WebSocket.READY_STATE_CLOSED // SHIELD
        : WebSocket.READY_STATE_CLOSING; // SHIELD
    } // SHIELD
    if (!wasClean && typeof inst.webSocketError === "function")
      await inst.webSocketError(
        socket,
        new Error(reason ? `WebSocket closed abnormally: ${reason}` : "WebSocket closed abnormally"),
      );
    else if (typeof inst.webSocketClose === "function")
      await inst.webSocketClose(socket, code, reason, wasClean);
  } finally {
    __ws_ended(wsId); // SHIELD
    if (__isSocket(socket)) socket.readyState = WebSocket.READY_STATE_CLOSED; // SHIELD
    if (socket !== undefined && __sockets.get(wsId) === socket) // SHIELD
      __sockets.delete(wsId); // SHIELD
    __endActorEvent(actorEvent);
  }
};
__cellobjects.__fireAlarm = async (scope, scheduledTime, retryCount) => {
  const actorEvent = __beginActorEvent(scope);
  try {
    const inst = await _readyInstance(scope);
    if (typeof inst.alarm !== "function") return;
    await inst.alarm({ scheduledTime, retryCount, isRetry: retryCount > 0 });
  } finally {
    __endActorEvent(actorEvent);
  }
};
class CellObjectsCronSchedule {
  constructor(state) {
    this._state = state;
    this._retry = 0;
    this._owed = null;
  }
  async fetch(request) {
    if (request !== undefined && // SHIELD
        new URL(request.url).pathname === "/disarm") { // SHIELD
      this._owed = null;
      this._retry = 0;
      await this._state.storage.deleteAlarm(); // SHIELD
      return new Response(null, { status: 204 });
    }
    if (this._owed !== null) return new Response(null, { status: 204 });
    const armed = await this._state.storage.getAlarm();
    if (armed === null || armed > Date.now()) await this._arm(null, [], false);
    return new Response(null, { status: 204 });
  }
  async alarm(info) {
    const crons = __cell.crons || [];
    const owed = this._owed !== null && this._owed.armedFor === info.scheduledTime
      ? this._owed
      : null;
    const occurrence = owed === null ? info.scheduledTime : owed.at;
    const due = owed === null
      ? __cron_plan(crons, info.scheduledTime, Date.now(), 0, false).matching
      : owed.indices;
    const failed = [];
    for (const index of due) {
      let noRetry = false;
      const controller = {
        scheduledTime: occurrence,
        cron: crons[index],
        noRetry() { noRetry = true; },
      };
      const ctx = __beginEvent();
      __invocation_begin(); // SHIELD
      try {
        if (typeof __cell.selfScheduled !== "function")
          throw new Error(
            "a cron trigger needs the Worker to export a `scheduled` handler");
        await __cell.selfScheduled(controller, __cell.env, ctx);
      } catch (error) {
        console.error(
          `scheduled handler for cron ${JSON.stringify(crons[index])} failed:`,
          error);
        if (!noRetry) failed.push(index);
      } finally {
        const drain = __endEvent();
        if (drain !== null) await drain;
      }
    }
    await this._arm(occurrence, failed, owed !== null);
  }
  async _arm(occurrence, failed, retried) {
    const crons = __cell.crons || [];
    this._retry = failed.length ? (retried ? this._retry + 1 : 1) : 0;
    const plan = __cron_plan(crons, -1, Date.now(), this._retry, failed.length > 0);
    this._owed = plan.armIsRetry
      ? { at: occurrence, indices: failed, armedFor: plan.armAt }
      : null;
    if (plan.armAt === null) await this._state.storage.deleteAlarm();
    else await this._state.storage.setAlarm(plan.armAt);
  }
}
const __cell = __cellobjects.__cell = {
  entrypoints: {},
  objectEntrypoints: {},
  doExports: {},
  classes: { ".cron": CellObjectsCronSchedule },
  crons: [],
  workflows: {},
  containers: {},
  instances: {},
  facetConfigs: {},
  env: {},
  idNames: {},
  namespaceKeys: {},
  node: "",
  deleteAllDeletesAlarm: false,
  compat: { jsRpc: false, fetcherGetPutDelete: false, queueJsonMessages: false },
  makeNamespace,
  release: __cellRelease,
};
const __runtimeClasses = new Set();
const __runtimeClass = (name, cls) => {
  __cell.classes[name] = cls;
  __cell.doExports[name] = true;
  __runtimeClasses.add(name);
};
const {
  KvNamespaceCell: __KvNamespaceCell,
  KvNamespace: __KvNamespace,
  cellSweepBatch: __cellSweepBatch,
} = kvService({
  DurableObject: class {
    constructor(ctx) {
      this.ctx = ctx;
    }
  },
  limits: () => __cell.kvLimits,
  blob: async (_cell, request, value) => {
    const reply = await __kv_blob(JSON.stringify(request), value);
    return reply instanceof Uint8Array
      ? { found: true, value: reply }
      : JSON.parse(reply);
  },
  btoa: (bytes) => $$btoa(bytes),
  atob: (text) => $$atob(text, true),
});

__runtimeClass("__KvNamespace", __KvNamespaceCell);

const __makeKvNamespace = __cellobjects.__makeKvNamespace = (id, cellName) =>
  new __KvNamespace(() => __cell.makeNamespace("__KvNamespace"), cellName);

const __QUEUE_MESSAGES = "__queue_messages";
const __QUEUE_META = "__queue_meta";
const __QUEUE_STATS = "__queue_stats";
const __QUEUE_TRANSFER_RECEIPTS = "__queue_transfer_receipts";
const __queueEncoder = new TextEncoder();

const __QUEUE_PRODUCER_GROUP_CALLS = 64;
const __QUEUE_PRODUCER_GROUP_MESSAGES = 100;
const __QUEUE_PRODUCER_GROUP_BYTES = 256_000;

const __queueError = (message) => new Error("QUEUE_ERROR: " + String(message));
let __queueIdMs = 0;
let __queueIdSeq = 0;
function __queueMessageId(now) {
  if (now > __queueIdMs) {
    __queueIdMs = now;
    __queueIdSeq = 0;
  } else {
    __queueIdSeq += 1;
    if (__queueIdSeq > 0xfff) {
      __queueIdMs += 1;
      __queueIdSeq = 0;
    }
  }
  const bytes = new Uint8Array(16);
  crypto.getRandomValues(bytes);
  const ms = __queueIdMs;
  bytes[0] = Math.floor(ms / 0x10000000000) & 0xff;
  bytes[1] = Math.floor(ms / 0x100000000) & 0xff;
  bytes[2] = (ms >>> 24) & 0xff;
  bytes[3] = (ms >>> 16) & 0xff;
  bytes[4] = (ms >>> 8) & 0xff;
  bytes[5] = ms & 0xff;
  bytes[6] = 0x70 | (__queueIdSeq >> 8);
  bytes[7] = __queueIdSeq & 0xff;
  bytes[8] = (bytes[8] & 0x3f) | 0x80;
  let hex = "";
  for (let i = 0; i < 16; i++) hex += bytes[i].toString(16).padStart(2, "0");
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${
    hex.slice(16, 20)
  }-${hex.slice(20)}`;
}
const __queueLimits = () => __cell.queueLimits;
const __queuePolicy = (request) =>
  JSON.parse(__queue_policy(JSON.stringify(request)));

const __queueDelay = (value, fallback = 0) => {
  if (value === undefined || value === null) return fallback;
  const seconds = Number(value);
  if (!Number.isInteger(seconds) || seconds < 0 ||
      seconds > __queueLimits().maxDelaySeconds) {
    throw __queueError(
      `delaySeconds must be an integer from 0 to ${__queueLimits().maxDelaySeconds}`,
    );
  }
  return seconds;
};

const __queueBytes = (value) => {
  if (value instanceof ArrayBuffer) {
    return new Uint8Array(value.slice(0));
  }
  if (ArrayBuffer.isView(value)) {
    return new Uint8Array(
      value.buffer.slice(value.byteOffset, value.byteOffset + value.byteLength),
    );
  }
  throw __queueError("a bytes message must be an ArrayBuffer or a typed array");
};

const __queueEncode = (body, requestedType) => {
  const contentType = requestedType ??
    (__cell.compat.queueJsonMessages ? "json" : "v8");
  let bytes;
  switch (contentType) {
    case "text":
      bytes = __queueEncoder.encode(String(body));
      break;
    case "bytes":
      bytes = __queueBytes(body);
      break;
    case "json": {
      let json;
      try {
        json = JSON.stringify(body);
      } catch (error) {
        throw __queueError("the JSON message body cannot be serialized", error);
      }
      if (json === undefined) {
        throw __queueError("the JSON message body cannot be undefined");
      }
      bytes = __queueEncoder.encode(json);
      break;
    }
    case "v8":
      try {
        bytes = __sc_encode(body);
      } catch (error) {
        throw __queueError("the message body cannot be cloned", error);
      }
      break;
    default:
      throw __queueError(
        `contentType must be "text", "bytes", "json", or "v8", got ${JSON.stringify(contentType)}`,
      );
  }
  if (bytes.byteLength > __queueLimits().maxMessageBytes) {
    throw __queueError(
      `a message is at most ${__queueLimits().maxMessageBytes} bytes, got ${bytes.byteLength}`,
    );
  }
  return { body: bytes, contentType, size: bytes.byteLength };
};

const __queueReportLeaseLookupPlan = (sql, query, leaseId) => {
  if (typeof __test_queue_lease_lookup_plan !== "function") return;
  const plan = sql.exec(`EXPLAIN QUERY PLAN ${query}`, leaseId)
    .toArray()
    .map((row) => row.detail)
    .join("; ");
  __test_queue_lease_lookup_plan(plan);
};

const __queueMetricsView = (metrics) => ({
  backlogCount: metrics.backlogCount,
  backlogBytes: metrics.backlogBytes,
  oldestMessageTimestamp: metrics.oldestMessageTimestamp === null ||
      metrics.oldestMessageTimestamp === undefined
    ? undefined
    : new Date(metrics.oldestMessageTimestamp),
});

class __QueueCell {
  constructor(ctx) {
    this.ctx = ctx;
    this.queue = ctx.id.name;
    this._ready = false;
    this._producerGroup = null;
    this._refusals = 0; // SHIELD
    this._heldUntil = 0; // SHIELD
  }

  _open() {
    if (this._ready) return this.ctx.storage.sql;
    const sql = this.ctx.storage.sql;
    sql.exec(
      `CREATE TABLE IF NOT EXISTS ${__QUEUE_MESSAGES} (
         seq INTEGER PRIMARY KEY AUTOINCREMENT,
         id TEXT NOT NULL UNIQUE,
         body BLOB NOT NULL,
         content_type TEXT NOT NULL,
         size INTEGER NOT NULL,
         enqueued_at INTEGER NOT NULL,
         visible_at INTEGER NOT NULL,
         attempts INTEGER NOT NULL DEFAULT 0,
         lease_id TEXT,
         lease_generation INTEGER NOT NULL DEFAULT 0,
         leased_until INTEGER,
         purge_on_settle INTEGER NOT NULL DEFAULT 0,
         dlq_target TEXT,
         dlq_transfer_id TEXT,
         transfer_kind TEXT,
         dead_letter_source TEXT,
         CHECK ((dlq_target IS NULL AND transfer_kind IS NULL)
             OR (dlq_target IS NOT NULL
                 AND transfer_kind IN ('dead-letter', 'redrive')))
       )`,
    );
    sql.exec(
      `CREATE INDEX IF NOT EXISTS ${__QUEUE_MESSAGES}_visible
         ON ${__QUEUE_MESSAGES} (visible_at, seq)`,
    );
    sql.exec(
      `CREATE INDEX IF NOT EXISTS ${__QUEUE_MESSAGES}_ready
         ON ${__QUEUE_MESSAGES} (visible_at, seq)
         WHERE purge_on_settle = 0 AND dlq_target IS NULL
           AND lease_id IS NULL`,
    );
    sql.exec(
      `CREATE INDEX IF NOT EXISTS ${__QUEUE_MESSAGES}_enqueued
         ON ${__QUEUE_MESSAGES} (enqueued_at, seq)`,
    );
    sql.exec(
      `CREATE INDEX IF NOT EXISTS ${__QUEUE_MESSAGES}_retained
         ON ${__QUEUE_MESSAGES} (enqueued_at, seq)
         WHERE purge_on_settle = 0 AND dlq_target IS NULL`,
    );
    sql.exec(
      `CREATE INDEX IF NOT EXISTS ${__QUEUE_MESSAGES}_lease
         ON ${__QUEUE_MESSAGES} (leased_until, seq)
         WHERE lease_id IS NOT NULL`,
    );
    sql.exec(
      `CREATE INDEX IF NOT EXISTS ${__QUEUE_MESSAGES}_moving
         ON ${__QUEUE_MESSAGES} (seq)
         WHERE dlq_target IS NOT NULL`,
    );
    sql.exec(
      `CREATE INDEX IF NOT EXISTS ${__QUEUE_MESSAGES}_lease_batch
         ON ${__QUEUE_MESSAGES} (lease_id, visible_at, seq)
         WHERE lease_id IS NOT NULL`,
    );
    sql.exec(
      `CREATE UNIQUE INDEX IF NOT EXISTS ${__QUEUE_MESSAGES}_dlq_transfer
         ON ${__QUEUE_MESSAGES} (dlq_transfer_id)
         WHERE dlq_transfer_id IS NOT NULL AND dlq_target IS NULL`,
    );
    sql.exec(
      `CREATE TABLE IF NOT EXISTS ${__QUEUE_META} (
         name TEXT PRIMARY KEY,
         value TEXT NOT NULL
       ) WITHOUT ROWID`,
    );
    sql.exec(
      `CREATE TABLE IF NOT EXISTS ${__QUEUE_STATS} (
         id INTEGER PRIMARY KEY CHECK (id = 1),
         stored_count INTEGER NOT NULL,
         backlog_count INTEGER NOT NULL,
         backlog_bytes INTEGER NOT NULL,
         oldest_message_timestamp INTEGER
       )`,
    );
    sql.exec(
      `INSERT INTO ${__QUEUE_STATS}
         (id, stored_count, backlog_count, backlog_bytes,
          oldest_message_timestamp)
       SELECT 1,
              COUNT(*),
              COALESCE(SUM(purge_on_settle = 0), 0),
              COALESCE(SUM(CASE WHEN purge_on_settle = 0 THEN size ELSE 0 END), 0),
              MIN(CASE WHEN purge_on_settle = 0 THEN enqueued_at END)
         FROM ${__QUEUE_MESSAGES}
        WHERE true
       ON CONFLICT(id) DO NOTHING`,
    );
    sql.exec(
      `CREATE TRIGGER IF NOT EXISTS ${__QUEUE_MESSAGES}_stored_insert
       AFTER INSERT ON ${__QUEUE_MESSAGES}
       BEGIN
         UPDATE ${__QUEUE_STATS}
            SET stored_count = stored_count + 1
          WHERE id = 1;
       END`,
    );
    sql.exec(
      `CREATE TRIGGER IF NOT EXISTS ${__QUEUE_MESSAGES}_stored_delete
       AFTER DELETE ON ${__QUEUE_MESSAGES}
       BEGIN
         UPDATE ${__QUEUE_STATS}
            SET stored_count = stored_count - 1
          WHERE id = 1;
       END`,
    );
    sql.exec(
      `CREATE TRIGGER IF NOT EXISTS ${__QUEUE_MESSAGES}_stats_insert
       AFTER INSERT ON ${__QUEUE_MESSAGES}
       WHEN new.purge_on_settle = 0
       BEGIN
         UPDATE ${__QUEUE_STATS}
            SET backlog_count = backlog_count + 1,
                backlog_bytes = backlog_bytes + new.size,
                oldest_message_timestamp = CASE
                  WHEN oldest_message_timestamp IS NULL
                    OR new.enqueued_at < oldest_message_timestamp
                  THEN new.enqueued_at ELSE oldest_message_timestamp END
          WHERE id = 1;
       END`,
    );
    sql.exec(
      `CREATE TRIGGER IF NOT EXISTS ${__QUEUE_MESSAGES}_stats_delete
       AFTER DELETE ON ${__QUEUE_MESSAGES}
       WHEN old.purge_on_settle = 0
       BEGIN
         UPDATE ${__QUEUE_STATS}
            SET backlog_count = backlog_count - 1,
                backlog_bytes = backlog_bytes - old.size,
                oldest_message_timestamp = CASE
                  WHEN backlog_count <= 1 THEN NULL
                  WHEN oldest_message_timestamp = old.enqueued_at
                  THEN (SELECT MIN(enqueued_at) FROM ${__QUEUE_MESSAGES}
                         WHERE purge_on_settle = 0)
                  ELSE oldest_message_timestamp END
          WHERE id = 1;
       END`,
    );
    sql.exec(
      `CREATE TRIGGER IF NOT EXISTS ${__QUEUE_MESSAGES}_stats_exclude
       AFTER UPDATE OF purge_on_settle ON ${__QUEUE_MESSAGES}
       WHEN old.purge_on_settle = 0 AND new.purge_on_settle != 0
       BEGIN
         UPDATE ${__QUEUE_STATS}
            SET backlog_count = backlog_count - 1,
                backlog_bytes = backlog_bytes - old.size,
                oldest_message_timestamp = CASE
                  WHEN backlog_count <= 1 THEN NULL
                  WHEN oldest_message_timestamp = old.enqueued_at
                  THEN (SELECT MIN(enqueued_at) FROM ${__QUEUE_MESSAGES}
                         WHERE purge_on_settle = 0)
                  ELSE oldest_message_timestamp END
          WHERE id = 1;
       END`,
    );
    sql.exec(
      `CREATE TRIGGER IF NOT EXISTS ${__QUEUE_MESSAGES}_stats_include
       AFTER UPDATE OF purge_on_settle ON ${__QUEUE_MESSAGES}
       WHEN old.purge_on_settle != 0 AND new.purge_on_settle = 0
       BEGIN
         UPDATE ${__QUEUE_STATS}
            SET backlog_count = backlog_count + 1,
                backlog_bytes = backlog_bytes + new.size,
                oldest_message_timestamp = CASE
                  WHEN oldest_message_timestamp IS NULL
                    OR new.enqueued_at < oldest_message_timestamp
                  THEN new.enqueued_at ELSE oldest_message_timestamp END
          WHERE id = 1;
       END`,
    );
    sql.exec(
      `CREATE TABLE IF NOT EXISTS ${__QUEUE_TRANSFER_RECEIPTS} (
         transfer_id TEXT PRIMARY KEY,
         message_id TEXT NOT NULL,
         dead_letter_source TEXT,
         expires_at INTEGER NOT NULL
       ) WITHOUT ROWID`,
    );
    sql.exec(
      `CREATE INDEX IF NOT EXISTS ${__QUEUE_TRANSFER_RECEIPTS}_expires
         ON ${__QUEUE_TRANSFER_RECEIPTS} (expires_at, transfer_id)`,
    );
    this._ready = true;
    return sql;
  }

  _meta(name) {
    return this._open().exec(
      `SELECT value FROM ${__QUEUE_META} WHERE name = ?`, name,
    ).toArray()[0]?.value;
  }

  _setMeta(name, value) {
    if (value === null || value === undefined) {
      this._open().exec(`DELETE FROM ${__QUEUE_META} WHERE name = ?`, name);
      return;
    }
    this._open().exec(
      `INSERT INTO ${__QUEUE_META} (name, value) VALUES (?, ?)
       ON CONFLICT(name) DO UPDATE SET value = excluded.value`,
      name,
      String(value),
    );
  }

  _paused() {
    return this._meta("paused") === "1";
  }

  _metrics(now = Date.now(), waitingOnly = false) {
    const expiresBefore = now - __queueLimits().retentionMs;
    const sql = this._open();
    const stats = sql.exec(
      `SELECT backlog_count, backlog_bytes, oldest_message_timestamp
         FROM ${__QUEUE_STATS} WHERE id = 1`,
    ).toArray()[0];
    if (stats.oldest_message_timestamp !== null &&
        stats.oldest_message_timestamp <= expiresBefore) {
      const row = sql.exec(
        `SELECT COUNT(*) AS backlog_count,
                COALESCE(SUM(size), 0) AS backlog_bytes,
                MIN(enqueued_at) AS oldest_message_timestamp
           FROM ${__QUEUE_MESSAGES}
          WHERE purge_on_settle = 0 AND enqueued_at > ?
            AND (? = 0 OR (lease_id IS NULL AND dlq_target IS NULL
                           AND visible_at <= ?))`,
        expiresBefore,
        waitingOnly ? 1 : 0,
        now,
      ).toArray()[0];
      return {
        backlogCount: row.backlog_count,
        backlogBytes: row.backlog_bytes,
        oldestMessageTimestamp: row.oldest_message_timestamp ?? null,
      };
    }
    if (!waitingOnly) {
      if (typeof __test_queue_metrics_materialized === "function") {
        __test_queue_metrics_materialized();
      }
      return {
        backlogCount: stats.backlog_count,
        backlogBytes: stats.backlog_bytes,
        oldestMessageTimestamp: stats.oldest_message_timestamp ?? null,
      };
    }
    const blocked = sql.exec(
      `SELECT COALESCE(SUM(blocked_count), 0) AS blocked_count,
              COALESCE(SUM(blocked_bytes), 0) AS blocked_bytes
         FROM (
           SELECT COUNT(*) AS blocked_count,
                  COALESCE(SUM(size), 0) AS blocked_bytes
             FROM ${__QUEUE_MESSAGES} INDEXED BY ${__QUEUE_MESSAGES}_lease
            WHERE purge_on_settle = 0 AND lease_id IS NOT NULL
           UNION ALL
           SELECT COUNT(*) AS blocked_count,
                  COALESCE(SUM(size), 0) AS blocked_bytes
             FROM ${__QUEUE_MESSAGES} INDEXED BY ${__QUEUE_MESSAGES}_moving
            WHERE purge_on_settle = 0 AND dlq_target IS NOT NULL
           UNION ALL
           SELECT COUNT(*) AS blocked_count,
                  COALESCE(SUM(size), 0) AS blocked_bytes
             FROM ${__QUEUE_MESSAGES} INDEXED BY ${__QUEUE_MESSAGES}_ready
            WHERE purge_on_settle = 0 AND dlq_target IS NULL
              AND lease_id IS NULL AND visible_at > ?
         )`,
      now,
    ).toArray()[0];
    const unleasedOldest = sql.exec(
      `SELECT enqueued_at
         FROM ${__QUEUE_MESSAGES} INDEXED BY ${__QUEUE_MESSAGES}_retained
        WHERE purge_on_settle = 0 AND dlq_target IS NULL
          AND lease_id IS NULL AND visible_at <= ?
        ORDER BY enqueued_at, seq
        LIMIT 1`,
      now,
    ).toArray()[0]?.enqueued_at ?? null;
    return {
      backlogCount: stats.backlog_count - blocked.blocked_count,
      backlogBytes: stats.backlog_bytes - blocked.blocked_bytes,
      oldestMessageTimestamp: unleasedOldest,
    };
  }

  async _rearm(now = Date.now(), producers = null) { // SHIELD
    const sql = this._open();
    const consumer = __cell.queueConsumers?.[this.queue];
    const paused = this._paused();
    const active = sql.exec(
      `SELECT COUNT(DISTINCT lease_id) AS count
         FROM ${__QUEUE_MESSAGES} INDEXED BY ${__QUEUE_MESSAGES}_lease
        WHERE lease_id IS NOT NULL AND leased_until > ?`,
      now,
    ).toArray()[0].count;
    const concurrency = consumer
      ? consumer.maxConcurrency ?? __queueLimits().maxConcurrency
      : 0;
    const hasCapacity = !paused && consumer !== undefined && __queuePolicy({
      op: "capacity",
      active,
      maximum: concurrency,
    });
    let ready = [];
    if (hasCapacity) {
      const visibleReady = sql.exec(
        `SELECT visible_at AS ready_at, seq
           FROM ${__QUEUE_MESSAGES} INDEXED BY ${__QUEUE_MESSAGES}_ready
          WHERE purge_on_settle = 0 AND dlq_target IS NULL
            AND lease_id IS NULL AND visible_at <= ?
          ORDER BY visible_at, seq
          LIMIT ?`,
        now,
        consumer.maxBatchSize,
      ).toArray();
      const expiredReady = sql.exec(
        `SELECT leased_until AS ready_at, seq
           FROM ${__QUEUE_MESSAGES} INDEXED BY ${__QUEUE_MESSAGES}_lease
          WHERE purge_on_settle = 0 AND dlq_target IS NULL
            AND lease_id IS NOT NULL AND leased_until <= ?
          ORDER BY leased_until, seq
          LIMIT ?`,
        now,
        consumer.maxBatchSize,
      ).toArray();
      ready = [...visibleReady, ...expiredReady]
        .sort((left, right) => left.ready_at - right.ready_at || left.seq - right.seq)
        .slice(0, consumer.maxBatchSize);
    }
    if (typeof __test_queue_rearm_bounded === "function") {
      __test_queue_rearm_bounded(
        ready.length <= (consumer?.maxBatchSize ?? 0),
        ready.length > 0,
      );
    }
    const earliestVisible = hasCapacity
      ? sql.exec(
        `SELECT visible_at
           FROM ${__QUEUE_MESSAGES} INDEXED BY ${__QUEUE_MESSAGES}_ready
          WHERE purge_on_settle = 0 AND dlq_target IS NULL
            AND lease_id IS NULL AND visible_at > ?
          ORDER BY visible_at, seq
          LIMIT 1`,
        now,
      ).toArray()[0]?.visible_at ?? null
      : null;
    const earliestLeaseExpiry = paused
      ? null
      : sql.exec(
        `SELECT leased_until
           FROM ${__QUEUE_MESSAGES} INDEXED BY ${__QUEUE_MESSAGES}_lease
          WHERE lease_id IS NOT NULL
          ORDER BY leased_until
          LIMIT 1`,
      ).toArray()[0]?.leased_until ?? null;
    const nextSweep = sql.exec(
      `SELECT enqueued_at + ? AS next_sweep
         FROM ${__QUEUE_MESSAGES} INDEXED BY ${__QUEUE_MESSAGES}_retained
        WHERE dlq_target IS NULL AND purge_on_settle = 0
        ORDER BY enqueued_at, seq
        LIMIT 1`,
      __queueLimits().retentionMs,
    ).toArray()[0]?.next_sweep ?? null;
    const dlqPending = sql.exec(
      `SELECT 1 AS pending
         FROM ${__QUEUE_MESSAGES} INDEXED BY ${__QUEUE_MESSAGES}_moving
        WHERE dlq_target IS NOT NULL
        LIMIT 1`,
    ).toArray().length !== 0;
    const receiptSweep = sql.exec(
      `SELECT expires_at AS next_sweep
         FROM ${__QUEUE_TRANSFER_RECEIPTS}
        ORDER BY expires_at, transfer_id
        LIMIT 1`,
    ).toArray()[0]?.next_sweep ?? null;
    const held = (deadline) => deadline === null || this._heldUntil <= now // SHIELD
      ? deadline // SHIELD
      : Math.max(deadline, this._heldUntil); // SHIELD
    let batchDeadline = null;
    if (ready.length > 0) {
      batchDeadline = ready.length >= consumer.maxBatchSize
        ? now
        : ready[0].ready_at + consumer.maxBatchTimeoutMs;
    }
    batchDeadline = held(batchDeadline); // SHIELD
    if (dlqPending) {
      batchDeadline = batchDeadline === null ? now : Math.min(batchDeadline, now);
    }
    const sweepDeadlines = [nextSweep, receiptSweep]
      .filter((deadline) => deadline !== null && deadline !== undefined);
    const armAt = __queuePolicy({
      op: "rearm",
      now,
      batchDeadline,
      earliestVisible: held(earliestVisible), // SHIELD
      earliestLeaseExpiry: held(earliestLeaseExpiry), // SHIELD
      nextSweep: sweepDeadlines.length === 0 ? null : Math.min(...sweepDeadlines),
    });
    if (armAt !== null && !Number.isFinite(armAt)) {
      throw __queueError("the Queue sweep deadline is invalid");
    }
    if (armAt === null) await this.ctx.storage.deleteAlarm();
    else if (producers !== null) { // SHIELD
      await __queue_alarm_set_wait(__storageScope(this.ctx.storage), armAt, producers); // SHIELD
    } else await this.ctx.storage.setAlarm(armAt);
  }

  _newProducerGroup() {
    const group = {
      calls: [],
      entries: [],
      bytes: 0,
      flushing: false,
      timer: null,
    };
    this._producerGroup = group;
    group.timer = setTimeout(() => {
      void this._flushProducerGroup(group);
    }, __queueLimits().producerGroupMs);
    return group;
  }

  async _flushProducerGroup(group) {
    if (group.flushing) return;
    group.flushing = true;
    if (this._producerGroup === group) this._producerGroup = null;
    if (group.timer !== null) {
      clearTimeout(group.timer);
      group.timer = null;
    }

    const now = Date.now();
    try {
      const sql = this._open();
      this.ctx.storage.transactionSync(() => {
        for (const entry of group.entries) {
          sql.exec(
            `INSERT INTO ${__QUEUE_MESSAGES}
               (id, body, content_type, size, enqueued_at, visible_at)
             VALUES (?, ?, ?, ?, ?, ?)`,
            __queueMessageId(now),
            entry.body,
            entry.contentType,
            entry.size,
            now,
            now + entry.delaySeconds * 1000,
          );
        }
      });
      await this._rearm(
        now,
        group.calls.map((call) => call.request).filter((request) => request !== undefined), // SHIELD
      );
      const metrics = this._metrics(now);
      if (typeof __test_queue_producer_group === "function") {
        __test_queue_producer_group(group.calls.length, group.entries.length);
      }
      for (const call of group.calls) call.resolve(metrics);
    } catch (error) {
      for (const call of group.calls) call.reject(error);
    }
  }

  __queueSend({ entries }) {
    const bytes = entries.reduce((total, entry) => total + entry.size, 0);
    return new Promise((resolve, reject) => {
      let group = this._producerGroup;
      if (group !== null &&
          (group.calls.length + 1 > __QUEUE_PRODUCER_GROUP_CALLS ||
            group.entries.length + entries.length > __QUEUE_PRODUCER_GROUP_MESSAGES ||
            group.bytes + bytes > __QUEUE_PRODUCER_GROUP_BYTES)) {
        void this._flushProducerGroup(group);
        group = null;
      }
      if (group === null) group = this._newProducerGroup();
      group.calls.push({ resolve, reject, request: __host_request_token() }); // SHIELD
      group.entries.push(...entries);
      group.bytes += bytes;
      if (group.calls.length === __QUEUE_PRODUCER_GROUP_CALLS ||
          group.entries.length === __QUEUE_PRODUCER_GROUP_MESSAGES ||
          group.bytes === __QUEUE_PRODUCER_GROUP_BYTES) {
        void this._flushProducerGroup(group);
      }
    });
  }

  __queueMetrics() {
    return this._metrics();
  }

  _sweep(now) {
    const sql = this._open();
    const cutoff = now - __queueLimits().retentionMs;
    const messages = __cellSweepBatch(
      this.ctx.storage,
      (limit) => sql.exec(
        `SELECT seq, lease_id, leased_until FROM ${__QUEUE_MESSAGES}
          WHERE enqueued_at <= ?
            AND (purge_on_settle = 0
              OR lease_id IS NULL OR leased_until <= ?)
          ORDER BY enqueued_at, seq
          LIMIT ?`,
        cutoff,
        now,
        limit,
      ).toArray(),
      (row) => {
        if (row.lease_id !== null && row.leased_until > now) {
          sql.exec(
            `UPDATE ${__QUEUE_MESSAGES} SET purge_on_settle = 1 WHERE seq = ?`,
            row.seq,
          );
        } else {
          sql.exec(`DELETE FROM ${__QUEUE_MESSAGES} WHERE seq = ?`, row.seq);
        }
      },
      __queueLimits().sweepBatchRows,
    );
    const remaining = __queueLimits().sweepBatchRows - messages;
    if (remaining === 0) return messages;
    const receipts = __cellSweepBatch(
      this.ctx.storage,
      (limit) => sql.exec(
        `SELECT transfer_id FROM ${__QUEUE_TRANSFER_RECEIPTS}
          WHERE expires_at <= ?
          ORDER BY expires_at, transfer_id
          LIMIT ?`,
        now,
        limit,
      ).toArray(),
      (row) => {
        sql.exec(
          `DELETE FROM ${__QUEUE_TRANSFER_RECEIPTS} WHERE transfer_id = ?`,
          row.transfer_id,
        );
      },
      remaining,
    );
    return messages + receipts;
  }

  _candidateRows(now, limit) {
    return this._open().exec(
      `SELECT seq, id, body, content_type, size, enqueued_at, visible_at,
              attempts, lease_id, lease_generation, leased_until,
              purge_on_settle
         FROM ${__QUEUE_MESSAGES}
        WHERE dlq_target IS NULL AND ((purge_on_settle = 1
                 AND (lease_id IS NULL OR leased_until <= ?))
           OR (purge_on_settle = 0 AND visible_at <= ?
                 AND (lease_id IS NULL OR leased_until <= ?)))
        ORDER BY visible_at, seq
        LIMIT ?`,
      now,
      now,
      now,
      limit,
    ).toArray();
  }

  async _leaseBatch(now, consumer) {
    const sql = this._open();
    const active = sql.exec(
      `SELECT COUNT(DISTINCT lease_id) AS count
         FROM ${__QUEUE_MESSAGES}
        WHERE lease_id IS NOT NULL AND leased_until > ?`,
      now,
    ).toArray()[0].count;
    const concurrency = consumer.maxConcurrency ?? __queueLimits().maxConcurrency;
    if (!__queuePolicy({ op: "capacity", active, maximum: concurrency })) return null;

    const rows = this._candidateRows(now, consumer.maxBatchSize + 256);
    const deliverable = rows.filter((row) => row.purge_on_settle === 0);
    if (deliverable.length === 0) {
      if (rows.length > 0) {
        this.ctx.storage.transactionSync(() => {
          for (const row of rows) {
            sql.exec(`DELETE FROM ${__QUEUE_MESSAGES} WHERE seq = ?`, row.seq);
          }
        });
      }
      return null;
    }
    const readySince = Math.min(...deliverable.map((row) =>
      row.lease_id === null ? row.visible_at : row.leased_until
    ));
    if (deliverable.length < consumer.maxBatchSize &&
        readySince + consumer.maxBatchTimeoutMs > now) {
      return null;
    }

    const plan = __queuePolicy({
      op: "batch",
      now,
      maxBatchSize: consumer.maxBatchSize,
      rows: rows.map((row) => ({
        seq: row.seq,
        visibleAt: row.visible_at,
        leaseGeneration: String(row.lease_generation),
        leasedUntil: row.leased_until,
        purgeOnSettle: row.purge_on_settle !== 0,
      })),
    });
    if (plan.leases.length === 0 && plan.deletePurged.length === 0) return null;
    const rowBySeq = new Map(rows.map((row) => [row.seq, row]));
    const reclaimed = plan.leases.filter((lease) => lease.reclaimed);
    const expiryPolicy = __queuePolicy({
      op: "expiry",
      now,
      entries: reclaimed.map((lease) => {
        const row = rowBySeq.get(lease.seq);
        return {
          priorFailures: row.attempts,
          maxRetries: consumer.maxRetries,
          configuredSeconds: consumer.retryDelaySeconds ?? null,
          purgeOnSettle: row.purge_on_settle !== 0,
        };
      }),
    });
    const expiryBySeq = new Map(
      reclaimed.map((lease, index) => [lease.seq, expiryPolicy[index]]),
    );
    const installs = plan.leases.filter((lease) => {
      const expiry = expiryBySeq.get(lease.seq);
      return expiry === undefined ||
        (expiry.action.kind === "retry" && expiry.action.at <= now);
    });
    const exhaustedTransfers = new Map(
      reclaimed
        .filter((lease) =>
          expiryBySeq.get(lease.seq).action.kind === "exhausted" &&
          consumer.deadLetterQueue !== undefined
        )
        .map((lease) => [lease.seq, crypto.randomUUID()]),
    );
    const leaseId = crypto.randomUUID();
    const leasedUntil = Math.min(
      Number.MAX_SAFE_INTEGER,
      now + __cell.queueLeaseDurationMs,
    );
    this.ctx.storage.transactionSync(() => {
      for (const seq of plan.deletePurged) {
        sql.exec(
          `DELETE FROM ${__QUEUE_MESSAGES}
            WHERE seq = ? AND purge_on_settle = 1
              AND (lease_id IS NULL OR leased_until <= ?)`,
          seq,
          now,
        );
      }
      for (const lease of reclaimed) {
        const expiry = expiryBySeq.get(lease.seq);
        if (expiry.action.kind === "delete-purged") {
          sql.exec(
            `DELETE FROM ${__QUEUE_MESSAGES}
              WHERE seq = ? AND leased_until <= ?`,
            lease.seq,
            now,
          );
        } else if (expiry.action.kind === "exhausted") {
          if (consumer.deadLetterQueue === undefined) {
            sql.exec(
              `DELETE FROM ${__QUEUE_MESSAGES}
                WHERE seq = ? AND leased_until <= ?`,
              lease.seq,
              now,
            );
          } else {
            sql.exec(
              `UPDATE ${__QUEUE_MESSAGES}
                  SET attempts = ?, lease_id = NULL, leased_until = NULL,
                      dlq_target = ?, dlq_transfer_id = ?,
                      transfer_kind = 'dead-letter'
                WHERE seq = ? AND leased_until <= ?`,
              expiry.attempt,
              consumer.deadLetterQueue,
              exhaustedTransfers.get(lease.seq),
              lease.seq,
              now,
            );
          }
        } else if (expiry.action.at > now) {
          sql.exec(
            `UPDATE ${__QUEUE_MESSAGES}
                SET attempts = ?, visible_at = ?, lease_id = NULL,
                    leased_until = NULL
              WHERE seq = ? AND leased_until <= ?`,
            expiry.attempt,
            expiry.action.at,
            lease.seq,
            now,
          );
        }
      }
      for (const lease of installs) {
        const generation = Number(lease.generation);
        if (!Number.isSafeInteger(generation)) {
          throw __queueError(`message ${lease.seq} exhausted its safe lease generation`);
        }
        sql.exec(
          `UPDATE ${__QUEUE_MESSAGES}
              SET lease_id = ?, lease_generation = ?, leased_until = ?,
                  attempts = attempts + ?
            WHERE seq = ? AND lease_generation = ?
              AND (lease_id IS NULL OR leased_until <= ?)`,
          leaseId,
          generation,
          leasedUntil,
          lease.reclaimed ? 1 : 0,
          lease.seq,
          generation - 1,
          now,
        );
      }
    });
    if (installs.length === 0) return null;
    const leasedQuery =
      `SELECT seq, id, body, content_type, enqueued_at, attempts,
              lease_generation
         FROM ${__QUEUE_MESSAGES}
        WHERE lease_id = ?
        ORDER BY visible_at, seq`;
    __queueReportLeaseLookupPlan(sql, leasedQuery, leaseId);
    const leased = sql.exec(leasedQuery, leaseId).toArray();
    if (leased.length !== installs.length) {
      throw __queueError("the Queue lease transaction changed fewer rows than its plan");
    }
    return {
      leaseId,
      leases: leased.map((row) => ({
        message_id: row.id,
        seq: row.seq,
        generation: row.lease_generation,
      })),
      messages: leased.map((row) => ({
        id: row.id,
        timestampMs: row.enqueued_at,
        bodyBase64: $$btoa(
          row.body instanceof Uint8Array ? row.body : new Uint8Array(row.body),
        ),
        contentType: row.content_type,
        attempts: row.attempts + 1,
      })),
      metrics: this._metrics(now, true),
    };
  }

  async __queueDlqAcceptBatch({ transfers }) {
    if (!Array.isArray(transfers) || transfers.length === 0 ||
        transfers.length > __queueLimits().maxBatchMessages) {
      throw __queueError("a Queue transfer batch has an invalid size");
    }
    for (const transfer of transfers) {
      if (transfer.deadLetterSource !== null &&
          typeof transfer.deadLetterSource !== "string") {
        throw __queueError("a Queue transfer has an invalid dead-letter source");
      }
    }
    const now = Date.now();
    const sql = this._open();
    this.ctx.storage.transactionSync(() => {
      for (const { transferId, entry, deadLetterSource } of transfers) {
        const accepted = sql.exec(
          `SELECT message_id, dead_letter_source
             FROM ${__QUEUE_TRANSFER_RECEIPTS}
            WHERE transfer_id = ?`,
          transferId,
        ).toArray()[0];
        if (accepted !== undefined && (accepted.message_id !== entry.id ||
            accepted.dead_letter_source !== deadLetterSource)) {
          throw __queueError("a DLQ transfer collided with another message identity");
        }
        if (accepted !== undefined) continue;
        sql.exec(
          `INSERT INTO ${__QUEUE_TRANSFER_RECEIPTS}
             (transfer_id, message_id, dead_letter_source, expires_at)
           VALUES (?, ?, ?, ?)`,
          transferId,
          entry.id,
          deadLetterSource,
          now + __queueLimits().retentionMs,
        );
        sql.exec(
          `INSERT INTO ${__QUEUE_MESSAGES}
             (id, body, content_type, size, enqueued_at, visible_at,
              attempts, dlq_transfer_id, dead_letter_source)
           VALUES (?, ?, ?, ?, ?, ?, 0, ?, ?)`,
          entry.id,
          entry.body,
          entry.contentType,
          entry.size,
          now,
          now,
          transferId,
          deadLetterSource,
        );
      }
    });
    await this._rearm(now);
    return this._metrics(now);
  }

  async _driveDlq(limit = 100) {
    const now = Date.now();
    const pending = this._open().exec(
      `SELECT seq, id, body, content_type, size, dlq_target, dlq_transfer_id,
              transfer_kind
         FROM ${__QUEUE_MESSAGES}
        WHERE dlq_target IS NOT NULL
          AND enqueued_at > ?
        ORDER BY seq
        LIMIT ?`,
      now - __queueLimits().retentionMs,
      limit,
    ).toArray();
    const groups = new Map();
    for (const row of pending) {
      let group = groups.get(row.dlq_target);
      if (group === undefined) groups.set(row.dlq_target, group = []);
      group.push(row);
    }
    for (const [targetName, rows] of groups) {
      const target = __cell.makeNamespace("__Queue").getByName(targetName);
      await target.__queueDlqAcceptBatch({
        transfers: rows.map((row) => ({
          transferId: row.dlq_transfer_id,
          deadLetterSource: row.transfer_kind === "dead-letter" ? this.queue : null,
          entry: {
            id: row.id,
            body: row.body,
            contentType: row.content_type,
            size: row.size,
          },
        })),
      });
      if (typeof __test_queue_dlq_accepted === "function") {
        __test_queue_dlq_accepted();
      }
      this.ctx.storage.transactionSync(() => {
        for (const row of rows) {
          this._open().exec(
            `DELETE FROM ${__QUEUE_MESSAGES}
              WHERE seq = ? AND dlq_target = ? AND dlq_transfer_id = ?
                AND transfer_kind = ?`,
            row.seq,
            row.dlq_target,
            row.dlq_transfer_id,
            row.transfer_kind,
          );
        }
      });
    }
    return pending.length;
  }

  async alarm() {
    const now = Date.now();
    try {
      await this._driveDlq();
    } catch (error) {
      console.error("Queue DLQ transfer failed:", error);
    }
    const swept = this._sweep(now);
    const consumer = this._paused()
      ? undefined
      : __cell.queueConsumers?.[this.queue];
    const batches = [];
    if (consumer !== undefined && this._heldUntil <= now) { // SHIELD
      while (true) {
        const batch = await this._leaseBatch(now, consumer);
        if (batch === null) break;
        batches.push(batch);
      }
    }
    try {
      await this._driveDlq();
    } catch (error) {
      console.error("Queue DLQ transfer failed:", error);
    }
    await this._rearm(now);
    if (swept >= __queueLimits().sweepBatchRows && batches.length === 0) {
      await this.ctx.storage.setAlarm(now + 1);
      return;
    }
    for (const [index, batch] of batches.entries()) { // SHIELD
      let refusal; // SHIELD
      try { // SHIELD
        refusal = await __queue_dispatch( // SHIELD
          consumer.script,
          this.queue,
          JSON.stringify(batch),
        );
      } catch (error) {
        refusal = String(error?.message ?? error) || "not sent"; // SHIELD
      } // SHIELD
      if (refusal !== "") { // SHIELD
        await this._giveBack([batch], batches.slice(index + 1)); // SHIELD
        return; // SHIELD
      } // SHIELD
    } // SHIELD
  } // SHIELD

  async _giveBack(refused, unsent = []) { // SHIELD
    const now = Date.now();
    const sql = this._open();
    let found = false;
    this.ctx.storage.transactionSync(() => {
      for (const batch of [...refused, ...unsent]) { // SHIELD
        const rows = this._matchingLease(batch); // SHIELD
        if (rows === null) continue; // SHIELD
        found = true; // SHIELD
        for (const row of rows) {
          if (row.purge_on_settle !== 0) { // SHIELD
            sql.exec( // SHIELD
              `DELETE FROM ${__QUEUE_MESSAGES}
                WHERE seq = ? AND lease_id = ? AND lease_generation = ?`,
              row.seq,
              batch.leaseId, // SHIELD
              row.lease_generation,
            );
            continue;
          }
          sql.exec(
            `UPDATE ${__QUEUE_MESSAGES}
                SET lease_id = NULL, leased_until = NULL,
                    visible_at = MAX(visible_at, ?)
              WHERE seq = ? AND lease_id = ? AND lease_generation = ?`, // SHIELD for lines 6530-6531
            refused.includes(batch) ? now : 0, // SHIELD
            row.seq, // SHIELD
            batch.leaseId, // SHIELD
            row.lease_generation,
          );
        }
      }
    });
    if (!found) return false; // SHIELD
    if (this._heldUntil <= now) { // SHIELD
      this._refusals += 1; // SHIELD
      this._heldUntil = now + __queuePolicy({ op: "refusal-pause", refusals: this._refusals }); // SHIELD
    } // SHIELD
    await this._rearm(now);
    return true;
  }

  _matchingLease(body) {
    if (typeof body.leaseId !== "string" || !Array.isArray(body.leases)) return null;
    const matchQuery =
      `SELECT seq, id, attempts, lease_generation, purge_on_settle
         FROM ${__QUEUE_MESSAGES}
        WHERE lease_id = ?
        ORDER BY seq`;
    __queueReportLeaseLookupPlan(this._open(), matchQuery, body.leaseId);
    const rows = this._open().exec(matchQuery, body.leaseId).toArray();
    for (const lease of body.leases) {
      if (typeof lease?.message_id !== "string" ||
          !Number.isSafeInteger(lease.seq) ||
          !Number.isSafeInteger(lease.generation)) return null;
    }
    const matches = __queuePolicy({
      op: "settlement",
      current: rows.map((row) => ({
        seq: String(row.seq),
        messageId: row.id,
        generation: String(row.lease_generation),
      })),
      submitted: body.leases.map((lease) => ({
        seq: String(lease.seq),
        messageId: lease.message_id,
        generation: String(lease.generation),
      })),
    });
    return matches ? rows : null;
  }

  async _settle(body) {
    const rows = this._matchingLease(body);
    if (rows === null) return false;
    this._refusals = 0; // SHIELD
    this._heldUntil = 0; // SHIELD
    const consumer = __cell.queueConsumers?.[this.queue];
    if (consumer === undefined) return false;
    const explicitAcks = new Set(body.explicitAcks ?? []);
    const retryMessages = new Map(
      (body.retryMessages ?? []).map((retry) => [retry.msgId, retry.delaySeconds]),
    );
    const retryBatch = body.retryBatch?.retry === true;
    const batchDelay = body.retryBatch?.delaySeconds;
    const exception = body.outcome === "exception";
    const ackAll = body.ackAll === true;
    const decisions = rows.map((row) => {
      const retry = !ackAll && !explicitAcks.has(row.id) && (
        retryMessages.has(row.id) || retryBatch || exception
      );
      return { row, retry };
    });
    const retrying = decisions.filter((decision) =>
      decision.retry && decision.row.purge_on_settle === 0
    );
    const retryPolicy = __queuePolicy({
      op: "retries",
      now: Date.now(),
      entries: retrying.map(({ row }) => ({
        attempt: row.attempts + 1,
        maxRetries: consumer.maxRetries,
        explicitSeconds: retryMessages.has(row.id)
          ? retryMessages.get(row.id)
          : retryBatch ? batchDelay : null,
        configuredSeconds: consumer.retryDelaySeconds ?? null,
      })),
    });
    const retryById = new Map(
      retrying.map(({ row }, index) => [row.id, retryPolicy[index]]),
    );
    const dlqTransferById = new Map(
      retrying
        .filter(({ row }) =>
          retryById.get(row.id).exhausted && consumer.deadLetterQueue !== undefined
        )
        .map(({ row }) => [row.id, crypto.randomUUID()]),
    );
    const sql = this._open();
    this.ctx.storage.transactionSync(() => {
      for (const { row, retry } of decisions) {
        const policy = retryById.get(row.id);
        if (row.purge_on_settle !== 0 || !retry ||
            (policy.exhausted && consumer.deadLetterQueue === undefined)) {
          sql.exec(
            `DELETE FROM ${__QUEUE_MESSAGES}
              WHERE seq = ? AND lease_id = ? AND lease_generation = ?`,
            row.seq,
            body.leaseId,
            row.lease_generation,
          );
          continue;
        }
        if (policy.exhausted) {
          sql.exec(
            `UPDATE ${__QUEUE_MESSAGES}
                SET attempts = attempts + 1, lease_id = NULL,
                    leased_until = NULL, dlq_target = ?, dlq_transfer_id = ?,
                    transfer_kind = 'dead-letter'
              WHERE seq = ? AND lease_id = ? AND lease_generation = ?`,
            consumer.deadLetterQueue,
            dlqTransferById.get(row.id),
            row.seq,
            body.leaseId,
            row.lease_generation,
          );
          continue;
        }
        sql.exec(
          `UPDATE ${__QUEUE_MESSAGES}
              SET attempts = attempts + 1, visible_at = ?,
                  lease_id = NULL, leased_until = NULL
            WHERE seq = ? AND lease_id = ? AND lease_generation = ?`,
          policy.at,
          row.seq,
          body.leaseId,
          row.lease_generation,
        );
      }
    });
    try {
      await this._driveDlq();
    } catch (error) {
      console.error("Queue DLQ transfer deferred:", error);
    }
    await this._rearm();
    return true;
  }

  async _purge() {
    const now = Date.now();
    const sql = this._open();
    let deleted = 0;
    let leased = 0;
    this.ctx.storage.transactionSync(() => {
      let after = 0;
      while (true) {
        const rows = sql.exec(
          `SELECT seq, lease_id, leased_until FROM ${__QUEUE_MESSAGES}
            WHERE seq > ?
            ORDER BY seq
            LIMIT 256`,
          after,
        ).toArray();
        if (rows.length === 0) break;
        after = rows[rows.length - 1].seq;
        const plan = __queuePolicy({
          op: "purge",
          now,
          rows: rows.map((row) => ({
            seq: String(row.seq),
            leaseIdPresent: row.lease_id !== null,
            leasedUntil: row.leased_until,
          })),
        });
        for (const seq of plan.delete) {
          sql.exec(
            `DELETE FROM ${__QUEUE_MESSAGES}
              WHERE seq = ?
                AND (lease_id IS NULL OR leased_until IS NULL OR leased_until <= ?)`,
            Number(seq),
            now,
          );
          deleted += 1;
        }
        for (const seq of plan.markForSettle) {
          sql.exec(
            `UPDATE ${__QUEUE_MESSAGES} SET purge_on_settle = 1
              WHERE seq = ? AND lease_id IS NOT NULL AND leased_until > ?`,
            Number(seq),
            now,
          );
          leased += 1;
        }
      }
    });
    await this._rearm(now);
    return { deleted, leased, metrics: this._metrics(now) };
  }

  async _setPaused(paused) {
    this._setMeta("paused", paused ? "1" : null);
    await this._rearm();
    return { paused, ...this._metrics() };
  }

  _operatorLimit(value, fallback) {
    const limit = value ?? fallback;
    if (!Number.isInteger(limit) || limit < 1 || limit > 100) {
      throw __queueError("limit must be an integer from 1 through 100");
    }
    return limit;
  }

  _peek(limit) {
    const now = Date.now();
    const cutoff = now - __queueLimits().retentionMs;
    const rows = this._open().exec(
      `SELECT id, body, content_type, size, enqueued_at, visible_at, attempts,
              lease_id, leased_until, purge_on_settle, dlq_target,
              dead_letter_source
         FROM ${__QUEUE_MESSAGES}
        WHERE enqueued_at > ?
        ORDER BY visible_at, seq
        LIMIT ?`,
      cutoff,
      limit,
    ).toArray();
    return {
      messages: rows.map((row) => ({
        id: row.id,
        bodyBase64: $$btoa(
          row.body instanceof Uint8Array ? row.body : new Uint8Array(row.body),
        ),
        contentType: row.content_type,
        size: row.size,
        enqueuedAt: row.enqueued_at,
        visibleAt: row.visible_at,
        attempts: row.attempts,
        state: row.dlq_target !== null
          ? "moving"
          : row.purge_on_settle !== 0
          ? "purging"
          : row.lease_id !== null && row.leased_until > now
          ? "leased"
          : row.visible_at <= now
          ? "visible"
          : "delayed",
        leasedUntil: row.lease_id !== null && row.leased_until > now
          ? row.leased_until
          : null,
        transferTarget: row.dlq_target,
        deadLetterSource: row.dead_letter_source,
      })),
    };
  }

  async _redrive(limit) {
    await this._driveDlq(100);
    const now = Date.now();
    const cutoff = now - __queueLimits().retentionMs;
    const candidates = this._open().exec(
      `SELECT seq, dead_letter_source
         FROM ${__QUEUE_MESSAGES}
        WHERE dead_letter_source IS NOT NULL
          AND dlq_target IS NULL
          AND purge_on_settle = 0
          AND enqueued_at > ?
          AND (lease_id IS NULL OR leased_until <= ?)
        ORDER BY visible_at, seq
        LIMIT ?`,
      cutoff,
      now,
      limit,
    ).toArray();
    const transfers = candidates.map((row) => ({
      ...row,
      transferId: crypto.randomUUID(),
    }));
    this.ctx.storage.transactionSync(() => {
      for (const transfer of transfers) {
        this._open().exec(
          `UPDATE ${__QUEUE_MESSAGES}
              SET dlq_target = ?, dlq_transfer_id = ?, transfer_kind = 'redrive',
                  lease_id = NULL, leased_until = NULL
            WHERE seq = ? AND dead_letter_source = ? AND dlq_target IS NULL
              AND purge_on_settle = 0
              AND (lease_id IS NULL OR leased_until <= ?)`,
          transfer.dead_letter_source,
          transfer.transferId,
          transfer.seq,
          transfer.dead_letter_source,
          now,
        );
      }
    });
    await this._rearm(now);
    await this._driveDlq(100);
    await this._rearm();
    return { redriven: transfers.length, metrics: this._metrics() };
  }

  async fetch(request) {
    const path = new URL(request.url).pathname;
    if (request.method !== "POST") {
      return new Response("Queue route not found", { status: 404 });
    }
    let body;
    try {
      body = await request.json();
    } catch {
      return new Response("invalid Queue request", { status: 400 });
    }
    try {
      if (path === "/__qNotRun") { // SHIELD
        return await this._giveBack([body]) // SHIELD
          ? new Response(null, { status: 204 })
          : new Response("stale Queue lease", { status: 409 }); // SHIELD
      } // SHIELD
      if (path === "/__qSettle") {
        return await this._settle(body)
          ? new Response(null, { status: 204 })
          : new Response("stale Queue settlement", { status: 409 });
      }
      if (body.op === "info") {
        const metrics = this._metrics();
        const stored = this._open().exec(
          `SELECT stored_count FROM ${__QUEUE_STATS} WHERE id = 1`,
        ).toArray()[0].stored_count;
        return Response.json({ result: { ...metrics, stored, paused: this._paused() } });
      }
      if (body.op === "purge") {
        return Response.json({ result: await this._purge() });
      }
      if (body.op === "pause") {
        return Response.json({ result: await this._setPaused(true) });
      }
      if (body.op === "resume") {
        return Response.json({ result: await this._setPaused(false) });
      }
      if (body.op === "peek") {
        return Response.json({
          result: this._peek(this._operatorLimit(body.limit, 10)),
        });
      }
      if (body.op === "redrive") {
        return Response.json({
          result: await this._redrive(this._operatorLimit(body.limit, 100)),
        });
      }
      return Response.json(
        { error: `QUEUE_ERROR: unknown operation ${JSON.stringify(body.op)}` },
        { status: 400 },
      );
    } catch (error) {
      return Response.json(
        { error: String(error?.message ?? error) },
        { status: 400 },
      );
    }
  }
}

__runtimeClass("__Queue", __QueueCell);

class Queue {
  constructor(queue, cellName, deliveryDelay) {
    Object.defineProperties(this, {
      _queue: { value: queue },
      _cellName: { value: cellName },
      _deliveryDelay: { value: deliveryDelay },
    });
  }

  get _stub() {
    return __cell.makeNamespace("__Queue").getByName(this._cellName);
  }

  async _send(entries) {
    const metrics = await this._stub.__queueSend({ entries });
    return { metadata: { metrics: __queueMetricsView(metrics) } };
  }

  send(body, options = {}) {
    const encoded = __queueEncode(body, options.contentType);
    return this._send([{
      ...encoded,
      delaySeconds: __queueDelay(options.delaySeconds, this._deliveryDelay),
    }]);
  }

  sendBatch(messages, options = {}) {
    if (messages === null || messages === undefined ||
        typeof messages[Symbol.iterator] !== "function") {
      throw __queueError("sendBatch() needs an iterable of messages");
    }
    const entries = [];
    let bytes = 0;
    const batchDelay = __queueDelay(options.delaySeconds, this._deliveryDelay);
    for (const message of messages) {
      if (entries.length >= __queueLimits().maxBatchMessages) {
        throw __queueError(
          `a batch has at most ${__queueLimits().maxBatchMessages} messages`,
        );
      }
      if (message === null || typeof message !== "object" || !("body" in message)) {
        throw __queueError("each batch entry needs a body");
      }
      const encoded = __queueEncode(message.body, message.contentType);
      bytes += encoded.size;
      if (bytes > __queueLimits().maxBatchBytes) {
        throw __queueError(
          `a batch is at most ${__queueLimits().maxBatchBytes} bytes, got ${bytes}`,
        );
      }
      entries.push({
        ...encoded,
        delaySeconds: __queueDelay(message.delaySeconds, batchDelay),
      });
    }
    if (entries.length === 0) {
      throw __queueError("sendBatch() needs at least one message");
    }
    return this._send(entries);
  }

  async metrics() {
    return __queueMetricsView(await this._stub.__queueMetrics());
  }
}

__cellobjects.__makeQueue = (queue, cellName, deliveryDelay) =>
  new Queue(queue, cellName, deliveryDelay);

const __d1IsFamilyError = (message) =>
  /^D1_([A-Z]+_)*(ERROR|NOTFOUND): /.test(String(message));

const __d1Error = (message, cause) => {
  const error = new Error("D1_ERROR: " + String(message));
  error.cause = cause !== undefined ? cause : new Error(String(message));
  return error;
};

const __d1Failure = (failure) => {
  const error = new Error(failure.family + ": " + failure.message);
  error.cause = new Error(failure.message);
  return error;
};

const __d1Run = (scope, request) => {
  const response = JSON.parse(__d1_run(scope, JSON.stringify(request)));
  if (response.error) throw __d1Failure(response.error);
  return response.ok;
};

class __D1DatabaseCell {
  constructor(ctx) {
    this.ctx = ctx;
  }
  __d1Query(statements) {
    const scope = __sqlScope(this.ctx.storage.sql); // SHIELD
    return statements.map((statement) =>
      __d1Run(scope, {
        mode: "prepared",
        sql: String(statement.sql),
        params: statement.params || [],
        first: !!statement.first,
      })
    );
  }
  __d1Batch(statements) {
    return __d1Run(__sqlScope(this.ctx.storage.sql), { // SHIELD
      mode: "batch",
      statements: statements.map((statement) => ({
        sql: String(statement.sql),
        params: statement.params || [],
      })),
    });
  }
  async fetch(request) {
    let body;
    try {
      body = await request.json();
    } catch {
      return Response.json({ error: "D1_ERROR: invalid request body" }, { status: 400 });
    }
    try {
      let result;
      if (body.migrate !== undefined) {
        result = this.__d1Migrate(
          String(body.migrate.name),
          String(body.migrate.sql),
          String(body.migrate.table || "d1_migrations"),
        );
      } else if (body.exec !== undefined) {
        result = __d1Run(__sqlScope(this.ctx.storage.sql), { // SHIELD
          mode: "exec",
          sql: String(body.exec.sql),
          rows: !!body.exec.rows,
        });
      } else {
        result = this.__d1Query(body.statements || []);
      }
      return Response.json({ result });
    } catch (error) {
      return Response.json({ error: String(error && error.message || error) }, { status: 400 });
    }
  }
  __d1Exec(source) {
    const result = __d1Run(__sqlScope(this.ctx.storage.sql), { // SHIELD
      mode: "exec",
      sql: String(source),
      rows: false,
    });
    return { count: result.count, duration: result.duration };
  }
  __d1Migrate(name, source, table) {
    return __d1Run(__sqlScope(this.ctx.storage.sql), { // SHIELD
      mode: "migrate",
      name,
      sql: source,
      table,
    });
  }
}

__runtimeClass("__D1Database", __D1DatabaseCell);

const __d1BindValue = (value) => {
  const kind = typeof value;
  if (kind === "number") {
    return Number.isFinite(value) ? value : null;
  }
  if (kind === "string") return value;
  if (kind === "boolean") return value ? 1 : 0;
  if (kind === "object") {
    if (value === null) return value;
    if (
      Array.isArray(value) &&
      value.every((byte) => typeof byte === "number" && byte >= 0 && byte < 256)
    ) {
      return value;
    }
    if (value instanceof ArrayBuffer) {
      return Array.from(new Uint8Array(value));
    }
    if (ArrayBuffer.isView(value)) return Array.from(Uint8Array.from(value));
  }
  const error = new Error(
    `D1_TYPE_ERROR: Type '${kind}' not supported for value '${value}'`,
  );
  error.cause = new Error(`Type '${kind}' not supported for value '${value}'`);
  throw error;
};

class D1PreparedStatement {
  constructor(database, sql, params) {
    Object.defineProperty(this, "_database", { value: database });
    Object.defineProperty(this, "_sql", { value: sql });
    Object.defineProperty(this, "_params", { value: params });
  }
  bind(...values) {
    return new D1PreparedStatement(
      this._database,
      this._sql,
      values.map(__d1BindValue),
    );
  }
  async _run(first) {
    const results = await this._database._query([
      { sql: this._sql, params: this._params, first },
    ]);
    return results[0];
  }
  async all() {
    const result = await this._run();
    return {
      success: true,
      meta: result.meta,
      results: result.rows.map((row) => __d1Shape(result.columns, row)),
    };
  }
  async run() {
    return await this.all();
  }
  async first(column) {
    const result = await this._run(true);
    if (result.rows.length === 0) return null;
    const row = __d1Shape(result.columns, result.rows[0]);
    if (column === undefined) return row;
    if (row[column] === undefined) {
      const error = new Error(
        `D1_COLUMN_NOTFOUND: Column not found (${column})`,
      );
      error.cause = new Error("Column not found");
      throw error;
    }
    return row[column];
  }
  async raw(options) {
    const result = await this._run();
    return options && options.columnNames
      ? [result.columns, ...result.rows]
      : result.rows;
  }
}

const __d1Shape = (columns, row) =>
  Object.fromEntries(row.map((value, index) => [columns[index], value]));

const __d1PublicResult = (result) => ({
  success: true,
  meta: result.meta,
  results: result.rows.map((row) => __d1Shape(result.columns, row)),
});

const __d1PrimaryBookmark = "cellobjects:primary";

class D1DatabaseSession {
  constructor(database, constraintOrBookmark) {
    Object.defineProperty(this, "_database", { value: database });
    const value = constraintOrBookmark == null
      ? "first-unconstrained"
      : String(constraintOrBookmark).trim();
    if (!value) {
      throw new Error("D1_SESSION_ERROR: invalid bookmark or constraint");
    }
    Object.defineProperty(this, "_bookmark", {
      value: value === "first-primary" || value === "first-unconstrained" ? null : value,
      writable: true,
    });
  }
  _advanceBookmark() {
    this._bookmark = __d1PrimaryBookmark;
  }
  async _query(statements) {
    const results = await this._database._query(statements);
    this._advanceBookmark();
    return results;
  }
  prepare(sql) {
    return new D1PreparedStatement(this, String(sql), []);
  }
  async batch(statements) {
    const results = await this._database._batch(statements);
    this._advanceBookmark();
    return results;
  }
  getBookmark() {
    return this._bookmark;
  }
}

class D1Database {
  constructor(databaseName) {
    Object.defineProperty(this, "_databaseName", { value: databaseName });
  }
  get _stub() {
    return __cell.makeNamespace("__D1Database").getByName(this._databaseName);
  }
  async _query(statements) {
    try {
      return await this._stub.__d1Query(statements);
    } catch (error) {
      if (__d1IsFamilyError(error && error.message)) throw error;
      throw __d1Error(String(error && error.message || error), error);
    }
  }
  async _batch(statements) {
    try {
      const encoded = statements.map((statement) => ({
        sql: statement._sql,
        params: statement._params,
      }));
      const results = await this._stub.__d1Batch(encoded);
      return results.map(__d1PublicResult);
    } catch (error) {
      if (__d1IsFamilyError(error && error.message)) throw error;
      throw __d1Error(String(error && error.message || error), error);
    }
  }
  prepare(sql) {
    return new D1PreparedStatement(this, String(sql), []);
  }
  async exec(sql) {
    try {
      return await this._stub.__d1Exec(String(sql));
    } catch (error) {
      if (__d1IsFamilyError(error && error.message)) throw error;
      throw __d1Error(String(error && error.message || error), error);
    }
  }
  async batch(statements) {
    return await this._batch(statements);
  }
  withSession(constraintOrBookmark) {
    return new D1DatabaseSession(this, constraintOrBookmark);
  }
  async dump() {
    throw __d1Error(
      "dump() is not implemented in cellobjects; the database is a SQLite file in " +
        "your own bucket",
    );
  }
}

const __makeD1Database = __cellobjects.__makeD1Database =
  (databaseName) => new D1Database(databaseName);

const __D1_OPEN_IDENTITY_MAX = 256; // SHIELD
const __D1_OPEN_CONTROL = /[\u0000-\u001f\u007f]/; // SHIELD
class D1DatabaseOpener { // SHIELD
  constructor(binding) { // SHIELD
    Object.defineProperty(this, "_binding", { value: binding }); // SHIELD
  } // SHIELD
  get(identity) { // SHIELD
    if (typeof identity !== "string") { // SHIELD
      throw new TypeError(`${this._binding}.get(): a database identity is a string, not ${typeof identity}`); // SHIELD
    } // SHIELD
    if (identity.length === 0 || identity.length > __D1_OPEN_IDENTITY_MAX) { // SHIELD
      throw new TypeError(
        `${this._binding}.get(): a database identity is 1 to ${__D1_OPEN_IDENTITY_MAX} characters, not ${identity.length}`, // SHIELD
      ); // SHIELD
    } // SHIELD
    if (__D1_OPEN_CONTROL.test(identity)) { // SHIELD
      throw new TypeError(`${this._binding}.get(): a database identity has no control characters`); // SHIELD
    } // SHIELD
    return new D1Database(identity); // SHIELD
  } // SHIELD
} // SHIELD
__cellobjects.__makeD1Opener = (binding) => Object.freeze(new D1DatabaseOpener(binding)); // SHIELD

const __WF_VALUE_CAP = 1 << 20;
const __WF_NAME_RE = /^[a-zA-Z0-9_][a-zA-Z0-9-_]*$/;
const __wfError = (message) => new Error("WORKFLOW_ERROR: " + message);
const __wfNever = new Promise(() => {});
const __wfTerminal = (status) =>
  status === "complete" || status === "errored" || status === "terminated";
const __WF_RETRY_LIMIT_CAP = 10000;
const __WF_STEP_NAME_LIMIT = 256;
const __WF_MAX_WAIT_MS = 365 * 86400000;
const __WF_MIN_EVENT_TIMEOUT_MS = 1000;
const __WF_RETENTION_MAX_MS = 30 * 86400000;
const __WF_LOCATION_HINTS = new Set([
  "wnam", "enam", "sam", "weur", "eeur", "apac", "apac-ne", "apac-se",
  "oc", "afr", "me",
]);
const __WF_STALL_GRACE_MS = 60000;
const __WF_UNITS = {
  second: 1000,
  minute: 60000,
  hour: 3600000,
  day: 86400000,
  week: 604800000,
  month: 30 * 86400000,
  year: 365 * 86400000,
};
const __wfDuration = (value, what) => {
  if (typeof value === "number" && Number.isFinite(value) && value >= 0) return value;
  if (typeof value !== "string") {
    throw __wfError(
      `invalid duration for ${what}: ${JSON.stringify(value)}; use milliseconds ` +
        'or "<n> <second|minute|hour|day|week|month|year>[s]"',
    );
  }
  const match = /^\s*(\d+(?:\.\d+)?)\s+(second|minute|hour|day|week|month|year)s?\s*$/
    .exec(value);
  if (!match) {
    throw __wfError(
      `invalid duration for ${what}: ${JSON.stringify(value)}; use milliseconds ` +
        'or "<n> <second|minute|hour|day|week|month|year>[s]"',
    );
  }
  return Number(match[1]) * __WF_UNITS[match[2]];
};
const __wfRetentionDuration = (value, what) => {
  const durationMs = __wfDuration(value, what);
  if (durationMs > __WF_RETENTION_MAX_MS) {
    throw __wfError(
      `${what} is ${durationMs} ms, above cellobjects's 30-day retention limit`,
    );
  }
  return durationMs;
};
const __wfOwnObject = (value) =>
  value !== null && typeof value === "object" && !Array.isArray(value);
const __wfUnknownKey = (value, allowed) =>
  Object.keys(value).find((key) => !allowed.includes(key));
const __wfStepName = (name) => {
  if (
    typeof name !== "string" || name.length > __WF_STEP_NAME_LIMIT ||
    /[\x00-\x1f]/.test(name)
  ) {
    throw __wfError(
      `invalid step name ${JSON.stringify(name)}: use at most ` +
        `${__WF_STEP_NAME_LIMIT} characters and no control characters`,
    );
  }
};
const __wfEventType = (type) => {
  if (typeof type !== "string" || type.length > 100 || !__WF_NAME_RE.test(type)) {
    throw __wfError(
      `invalid event type ${JSON.stringify(type)}: use at most 100 letters, ` +
        "digits, hyphens, or underscores",
    );
  }
};
const __wfSleepDuration = (duration, name) => {
  const durationMs = __wfDuration(
    duration,
    `the duration of sleep ${JSON.stringify(name)}`,
  );
  if (durationMs > __WF_MAX_WAIT_MS) {
    throw __wfError(
      `sleep ${JSON.stringify(name)} is ${durationMs} ms, above the upstream ` +
        "limit of 365 days",
    );
  }
  return durationMs;
};
const __wfSleepUntil = (timestamp, name) => {
  const at = timestamp instanceof Date ? timestamp.getTime() : timestamp;
  if (typeof at !== "number" || !Number.isFinite(at)) {
    throw __wfError(
      `invalid sleepUntil timestamp for ${JSON.stringify(name)}: use a Date ` +
        "or a UNIX timestamp in milliseconds",
    );
  }
  const delay = at - Date.now();
  if (delay > __WF_MAX_WAIT_MS) {
    throw __wfError(
      `sleepUntil ${JSON.stringify(name)} is ${delay} ms away, above the ` +
        "upstream limit of 365 days",
    );
  }
  return at;
};
const __wfWaitOptions = (options, name) => {
  if (!__wfOwnObject(options)) {
    throw __wfError(`invalid waitForEvent options for ${JSON.stringify(name)}`);
  }
  __wfEventType(options.type);
  const timeout = options.timeout ?? "24 hours";
  const timeoutMs = __wfDuration(
    timeout,
    `the timeout of waitForEvent ${JSON.stringify(name)}`,
  );
  if (timeoutMs < __WF_MIN_EVENT_TIMEOUT_MS || timeoutMs > __WF_MAX_WAIT_MS) {
    throw __wfError(
      `the timeout of waitForEvent ${JSON.stringify(name)} is ${timeoutMs} ms; ` +
        "upstream allows 1 second to 365 days",
    );
  }
  return { type: options.type, timeout, timeoutMs };
};
const __wfEventOptions = (options) => {
  if (!__wfOwnObject(options)) {
    throw __wfError("sendEvent() needs an event object");
  }
  __wfEventType(options.type);
  if (options.payload !== undefined) __wfCheckValue(options.payload, "the event payload");
  return { type: options.type, payload: options.payload };
};
const __wfRetentionOptions = (retention, what) => {
  if (retention === undefined) {
    return {
      successMs: __WF_RETENTION_MAX_MS,
      errorMs: __WF_RETENTION_MAX_MS,
    };
  }
  if (!__wfOwnObject(retention)) {
    throw __wfError(`${what} option retention must be an object`);
  }
  const unknown = __wfUnknownKey(retention, ["successRetention", "errorRetention"]);
  if (unknown !== undefined) {
    throw __wfError(
      `${what} option retention has an unknown field ${JSON.stringify(unknown)}`,
    );
  }
  return {
    successMs: retention.successRetention === undefined
      ? __WF_RETENTION_MAX_MS
      : __wfRetentionDuration(
        retention.successRetention,
        `${what} successRetention`,
      ),
    errorMs: retention.errorRetention === undefined
      ? __WF_RETENTION_MAX_MS
      : __wfRetentionDuration(retention.errorRetention, `${what} errorRetention`),
  };
};
const __wfLocationHint = (hint, what) => {
  if (hint !== undefined && !__WF_LOCATION_HINTS.has(hint)) {
    throw __wfError(
      `${what} has invalid locationHint ${JSON.stringify(hint)}`,
    );
  }
  return hint;
};
const __wfRestartOptions = (options) => {
  if (options === undefined) return {};
  if (!__wfOwnObject(options)) {
    throw __wfError("restart() options must be an object");
  }
  const unknown = __wfUnknownKey(options, ["from"]);
  if (unknown !== undefined) {
    throw __wfError(`restart() has an unknown option ${JSON.stringify(unknown)}`);
  }
  if (options.from === undefined) return {};
  const from = options.from;
  if (!__wfOwnObject(from)) {
    throw __wfError("restart() option from must be an object");
  }
  const fromUnknown = __wfUnknownKey(from, ["name", "count", "type"]);
  if (fromUnknown !== undefined) {
    throw __wfError(
      `restart() option from has an unknown field ${JSON.stringify(fromUnknown)}`,
    );
  }
  __wfStepName(from.name);
  const count = from.count ?? 1;
  if (!Number.isInteger(count) || count < 1) {
    throw __wfError("restart() option from.count must be a positive integer");
  }
  const type = from.type ?? "do";
  if (!["do", "sleep", "waitForEvent"].includes(type)) {
    throw __wfError(
      'restart() option from.type must be "do", "sleep", or "waitForEvent"',
    );
  }
  return { from: { name: from.name, count, type } };
};
const __wfStepConfig = (config, name) => {
  if (!__wfOwnObject(config)) {
    throw __wfError(`invalid config for step ${JSON.stringify(name)}: use an object`);
  }
  let unknown = __wfUnknownKey(config, ["retries", "timeout", "sensitive"]);
  if (unknown !== undefined) {
    throw __wfError(
      `invalid config for step ${JSON.stringify(name)}: unknown option ` +
        JSON.stringify(unknown),
    );
  }
  const retries = config.retries;
  if (retries !== undefined) {
    if (!__wfOwnObject(retries)) {
      throw __wfError(`invalid retries config for step ${JSON.stringify(name)}`);
    }
    unknown = __wfUnknownKey(retries, ["limit", "delay", "backoff"]);
    if (unknown !== undefined) {
      throw __wfError(
        `invalid retries config for step ${JSON.stringify(name)}: unknown option ` +
          JSON.stringify(unknown),
      );
    }
    if (
      typeof retries.limit !== "number" || !Number.isFinite(retries.limit) ||
      retries.limit < 0
    ) {
      throw __wfError(
        `invalid retries config for step ${JSON.stringify(name)}: ` +
          "limit must be a non-negative number",
      );
    }
    if (retries.limit > __WF_RETRY_LIMIT_CAP) {
      throw __wfError(
        `invalid retries config for step ${JSON.stringify(name)}: limit is above ` +
          String(__WF_RETRY_LIMIT_CAP),
      );
    }
    if (typeof retries.delay !== "function") {
      __wfDuration(retries.delay, `the retries config delay of step ${JSON.stringify(name)}`);
    }
    if (
      retries.backoff !== undefined &&
      !["constant", "linear", "exponential"].includes(retries.backoff)
    ) {
      throw __wfError(
        `invalid retries config for step ${JSON.stringify(name)}: ` +
          "backoff must be constant, linear, or exponential",
      );
    }
  }
  if (config.timeout !== undefined) {
    const timeout = __wfDuration(
      config.timeout,
      `the config timeout of step ${JSON.stringify(name)}`,
    );
    if (timeout === 0) {
      throw __wfError(
        `invalid config timeout for step ${JSON.stringify(name)}: use a value above zero`,
      );
    }
  }
  if (config.sensitive !== undefined && config.sensitive !== "output") {
    throw __wfError(
      `invalid config sensitive value for step ${JSON.stringify(name)}: use "output"`,
    );
  }
  return {
    ...config,
    ...(retries === undefined ? {} : { retries: { ...retries } }),
  };
};
const __wfEncodeValue = (value, what) => {
  try {
    return __sc_encode(value);
  } catch (error) {
    const failure = __wfError(
      `${what} is not serializable: ${String(error && error.message || error)}. ` +
        "It must survive structured clone; a ReadableStream return is not implemented in cellobjects.",
    );
    failure.__wfPermanent = true;
    throw failure;
  }
};
const __wfCheckEncodedValue = (bytes, what) => {
  if (bytes.byteLength > __WF_VALUE_CAP) {
    const failure = __wfError(
      `${what} is ${bytes.byteLength} bytes, above the 1 MiB limit; ` +
        "store large output externally and return a reference",
    );
    failure.__wfPermanent = true;
    throw failure;
  }
};
const __wfCheckValue = (value, what) =>
  __wfCheckEncodedValue(__wfEncodeValue(value, what), what);
const __wfErrorRecord = (error) => ({
  name: String(error && error.name || "Error"),
  message: String(error && error.message || error),
});
const __wfReviveError = (record) => {
  const error = new Error(record.message);
  error.name = record.name;
  return error;
};
const __wfLedgerPrefix = (generation) => `__wf.${generation}.`;
const __wfEventPrefix = (generation) =>
  __wfLedgerPrefix(generation) + "event.";
const __wfEventKey = (generation, sequence) =>
  __wfEventPrefix(generation) + String(sequence).padStart(9, "0");
const __wfRetentionMs = (meta, status) =>
  status === "complete"
    ? (meta.retention?.successMs ?? __WF_RETENTION_MAX_MS)
    : (meta.retention?.errorMs ?? __WF_RETENTION_MAX_MS);
const __wfFinishRetention = (meta, transaction) => {
  meta.endedMs = Date.now();
  meta.expiresMs = meta.endedMs + __wfRetentionMs(meta, meta.status);
  transaction.setAlarm(meta.expiresMs);
};
const __wfKindCheck = (record, kind, name) => {
  if (record === undefined || record.kind === kind) return record;
  const failure = __wfError(
    `step ${JSON.stringify(name)} replays as ${kind} but its ledger record ` +
      `was written by ${record.kind}; a step keeps one kind across replays`,
  );
  failure.__wfPermanent = true;
  throw failure;
};
const __wfStepKey = Symbol("cellobjects.wfStep");
const __wfEnclosingStep = () => {
  const frame = __als_get();
  return frame === undefined ? undefined : frame.get(__wfStepKey);
};
const __wfEnterStep = (name, fn) => {
  const prior = __als_get();
  const frame = new Map(prior);
  frame.set(__wfStepKey, name);
  __als_set(frame);
  try {
    return fn();
  } finally {
    __als_set(prior);
  }
};

const __wfTimeout = (promise, ms, name, attempt) =>
  new Promise((resolve, reject) => {
    const timer = setTimeout(
      () =>
        reject(new Error(
          `step ${JSON.stringify(name)} timed out after ${ms} ms (attempt ${attempt})`,
        )),
      ms,
    );
    promise.then(
      (value) => { clearTimeout(timer); resolve(value); },
      (error) => { clearTimeout(timer); reject(error); },
    );
  });

const __wfTrackStorageFailures = (storage, driver) => {
  const tracked = Object.create(storage);
  for (const name of ["delete", "list", "deleteAll", "sync", "setAlarm", // SHIELD
    "getAlarm", "deleteAlarm", "transaction"]) { // SHIELD
    Object.defineProperty(tracked, name, {
      value: (...args) => storage[name](...args), // SHIELD
    }); // SHIELD
  } // SHIELD
  for (const name of ["get", "put", "transactionSync"]) {
    Object.defineProperty(tracked, name, {
      value(...args) {
        try {
          const result = storage[name](...args);
          if (result !== null && typeof result === "object" &&
            typeof result.then === "function") {
            return result.catch((error) => {
              driver.storageFailure ??= error;
              throw error;
            });
          }
          return result;
        } catch (error) {
          driver.storageFailure ??= error;
          throw error;
        }
      },
    });
  }
  return tracked;
};

const __wfMakeStep = (driver) => {
  const storage = driver.storage;
  const frame = (name, body) => {
    if (driver.finished) return __wfNever;
    const enclosing = __wfEnclosingStep();
    if (enclosing !== undefined) {
      const failure = __wfError(
        `step ${JSON.stringify(name)} cannot start inside the callback of ` +
          `step ${JSON.stringify(enclosing)}; a step callback must not use ` +
          "the step API",
      );
      failure.__wfPermanent = true;
      return Promise.reject(failure);
    }
    const count = (driver.counts.get(name) ?? 0) + 1;
    driver.counts.set(name, count);
    const ordinal = ++driver.ordinal;
    const key = driver.ledgerPrefix + `step.${count}.${name}`;
    driver.clearStall();
    driver.running += 1;
    return new Promise((resolve, reject) => {
      (async () => {
        const meta = await storage.get("__wf.meta");
        if (
          meta === undefined || meta.generation !== driver.generation ||
          __wfTerminal(meta.status) || meta.status === "paused" ||
          meta.status === "waitingForPause"
        ) {
          return { pause: true };
        }
        return await body(key, count, ordinal);
      })().then(
        (result) => {
          driver.running -= 1;
          driver.clearStall();
          if (result.pause === true) {
            driver.pauseRequested = true;
            driver.check();
            return;
          }
          if (result.block !== undefined) {
            if (!driver.finished) {
              driver.blocked.push({ at: result.block, kind: result.kind });
            }
            driver.check();
            return;
          }
          driver.check();
          resolve(result.value);
        },
        (error) => {
          driver.running -= 1;
          driver.clearStall();
          driver.check();
          reject(error);
        },
      );
    });
  };
  const doStep = (name, configOrCallback, callbackOrRollback, maybeRollback) => {
    const hasConfig = typeof configOrCallback !== "function";
    let config = hasConfig ? (configOrCallback ?? {}) : {};
    const callback = hasConfig ? callbackOrRollback : configOrCallback;
    const rollback = hasConfig ? maybeRollback : callbackOrRollback;
    try {
      __wfStepName(name);
      config = __wfStepConfig(config, name);
    } catch (error) {
      return Promise.reject(error);
    }
    if (rollback !== undefined) {
      return Promise.reject(__wfError(
        "step rollbackOptions are not implemented in cellobjects; remove the rollback handler",
      ));
    }
    if (config.sensitive !== undefined) {
      return Promise.reject(__wfError(
        "sensitive step output is not implemented in cellobjects; remove `sensitive`",
      ));
    }
    if (typeof callback !== "function") {
      return Promise.reject(__wfError("step.do needs a callback function"));
    }
    return frame(name, async (key, count, ordinal) => {
      const record = __wfKindCheck(await storage.get(key), "do", name);
      if (record !== undefined && record.status === "completed") {
        return { value: record.value };
      }
      if (record !== undefined && record.status === "failed") {
        throw __wfReviveError(record.error);
      }
      if (record !== undefined && record.nextAt > Date.now()) {
        return { block: record.nextAt, kind: "retry" };
      }
      const attempt = (record === undefined ? 0 : record.attempt) + 1;
      const historyOrdinal = record?.ordinal ?? ordinal;
      const retries = config.retries ??
        { limit: 5, delay: 10000, backoff: "exponential" };
      const timeout = config.timeout ?? "10 minutes";
      const timeoutMs = __wfDuration(
        timeout,
        `the timeout of step ${JSON.stringify(name)}`,
      );
      const contextRetries = typeof retries.delay === "function"
        ? { limit: retries.limit, ...(retries.backoff === undefined
          ? {}
          : { backoff: retries.backoff }) }
        : retries;
      const context = {
        step: { name, count },
        attempt,
        config: { retries: contextRetries, timeout },
      };
      try {
        await storage.put(key, {
          kind: "do",
          status: "running",
          attempt: attempt - 1,
          ordinal: historyOrdinal,
        });
        const value = await __wfTimeout(
          __wfEnterStep(name, async () => callback(context)),
          timeoutMs,
          name,
          attempt,
        );
        if (value !== undefined) {
          __wfCheckValue(value, `the return value of step ${JSON.stringify(name)}`);
        }
        await storage.put(key, {
          kind: "do",
          status: "completed",
          value,
          ordinal: historyOrdinal,
        });
        return { value };
      } catch (error) {
        const permanent = error instanceof NonRetryableError ||
          (error !== null && typeof error === "object" &&
            (error.name === "NonRetryableError" || error.__wfPermanent === true)) ||
          attempt > retries.limit;
        if (permanent) {
          await storage.put(key, {
            kind: "do",
            status: "failed",
            error: __wfErrorRecord(error),
            ordinal: historyOrdinal,
          });
          throw error;
        }
        const dynamic = typeof retries.delay === "function";
        const delay = dynamic
          ? await __wfEnterStep(name, () => retries.delay({ ctx: context, error }))
          : retries.delay;
        const base = __wfDuration(
          delay,
          `the retry delay of step ${JSON.stringify(name)}`,
        );
        const factor = retries.backoff === "exponential"
          ? 2 ** (attempt - 1)
          : retries.backoff === "linear"
          ? attempt
          : 1;
        const nextAt = Date.now() + base * factor;
        await storage.put(key, {
          kind: "do",
          status: "retrying",
          attempt,
          nextAt,
          ordinal: historyOrdinal,
        });
        return { block: nextAt, kind: "retry" };
      }
    });
  };
  const sleepUntilDeadline = (name, key, ordinal, deadline) => (async () => {
    const record = __wfKindCheck(await storage.get(key), "sleep", name);
    if (record !== undefined && record.status === "completed") {
      return { value: undefined };
    }
    const historyOrdinal = record?.ordinal ?? ordinal;
    let at = record === undefined ? undefined : record.deadline;
    if (at === undefined) {
      at = deadline();
      if (at - Date.now() > __WF_MAX_WAIT_MS) {
        throw __wfError(
          `sleep ${JSON.stringify(name)} ends ${at - Date.now()} ms from now, ` +
            "above the upstream limit of 365 days",
        );
      }
      await storage.put(key, {
        kind: "sleep",
        status: "sleeping",
        deadline: at,
        ordinal: historyOrdinal,
      });
    }
    if (at <= Date.now()) {
      await storage.put(key, {
        kind: "sleep",
        status: "completed",
        ordinal: historyOrdinal,
      });
      return { value: undefined };
    }
    return { block: at, kind: "sleep" };
  })();
  return {
    do: doStep,
    sleep: (name, duration) => {
      let durationMs;
      try {
        __wfStepName(name);
        durationMs = __wfSleepDuration(duration, name);
      } catch (error) {
        return Promise.reject(error);
      }
      return frame(name, (key, _count, ordinal) =>
        sleepUntilDeadline(
          name,
          key,
          ordinal,
          () => Date.now() + durationMs,
        ));
    },
    sleepUntil: (name, timestamp) => {
      let at;
      try {
        __wfStepName(name);
        at = __wfSleepUntil(timestamp, name);
      } catch (error) {
        return Promise.reject(error);
      }
      return frame(name, (key, _count, ordinal) =>
        sleepUntilDeadline(name, key, ordinal, () => {
          if (at - Date.now() < 0) {
            throw __wfError(
              `sleepUntil ${JSON.stringify(name)} needs a future timestamp`,
            );
          }
          return at;
        }));
    },
    waitForEvent: (name, options) => {
      let checked;
      try {
        __wfStepName(name);
        checked = __wfWaitOptions(options, name);
      } catch (error) {
        return Promise.reject(error);
      }
      return frame(name, async (key, _count, ordinal) => {
        let record = __wfKindCheck(await storage.get(key), "event", name);
        if (record !== undefined && record.status === "completed") {
          return { value: record.value };
        }
        if (record !== undefined && record.status === "failed") {
          throw __wfReviveError(record.error);
        }
        if (record === undefined) {
          record = {
            kind: "event",
            status: "waiting",
            type: checked.type,
            deadline: Date.now() + checked.timeoutMs,
            ordinal,
          };
          await storage.put(key, record);
        }
        if (record.deadline <= Date.now()) {
          const error = new Error(
            `waitForEvent ${JSON.stringify(name)} timed out waiting for an event ` +
              `of type ${JSON.stringify(record.type)}`,
          );
          await storage.put(key, {
            kind: "event",
            status: "failed",
            error: __wfErrorRecord(error),
            ordinal: record.ordinal,
          });
          throw error;
        }
        const consumed = storage.transactionSync(() => {
          const current = __wfKindCheck(storage.kv.get(key), "event", name);
          if (current !== undefined && current.status === "completed") {
            return { value: current.value };
          }
          if (current !== undefined && current.status === "failed") {
            throw __wfReviveError(current.error);
          }
          for (const [eventKey, event] of storage.kv.list({
            prefix: __wfEventPrefix(driver.generation),
          })) {
            if (event.type !== current.type) continue;
            const value = {
              payload: event.payload,
              timestamp: new Date(event.timestampMs),
              type: event.type,
            };
            storage.kv.delete(eventKey);
            storage.kv.put(key, {
              kind: "event",
              status: "completed",
              value,
              ordinal: current.ordinal,
            });
            return { value };
          }
        });
        if (consumed !== undefined) return consumed;
        return { block: record.deadline, kind: "event" };
      });
    },
  };
};

const __WorkflowCell = (() => {
  class StorageTransaction {
    constructor(storage) {
      this.kv = storage.kv;
      this._scope = __storageScope(storage); // SHIELD
    }
    setAlarm(t) {
      __alarm_set(this._scope, t instanceof Date ? t.getTime() : Number(t));
    }
    deleteAlarm() {
      __alarm_delete(this._scope);
    }
  }
  const transactionSync = (storage, callback) =>
    storage.transactionSync(() => callback(new StorageTransaction(storage)));
  const clearInstance = (transaction) => {
    for (const [key] of transaction.kv.list({ prefix: "__wf." })) {
      transaction.kv.delete(key);
    }
    transaction.deleteAlarm();
  };
  const expireTerminal = (transaction, meta, now) => {
    if (!__wfTerminal(meta.status)) return false;
    if (meta.expiresMs === undefined) {
      meta.endedMs = now;
      meta.expiresMs = now + __wfRetentionMs(meta, meta.status);
      transaction.kv.put("__wf.meta", meta);
    }
    if (meta.expiresMs > now) return false;
    clearInstance(transaction);
    return true;
  };

  return class __WorkflowCell {
  constructor(state) {
    this._state = state;
  }
  async __wfCreate({
    workflowName,
    instanceId,
    params,
    retention,
    locationHint,
    skipExisting = false,
  }) {
    const storage = this._state.storage;
    if (params !== undefined) __wfCheckValue(params, "the workflow params");
    const result = transactionSync(storage, (transaction) => {
      let meta = transaction.kv.get("__wf.meta");
      if (meta !== undefined && expireTerminal(transaction, meta, Date.now())) {
        meta = undefined;
      }
      if (meta !== undefined && skipExisting) return { id: instanceId, created: false };
      if (meta !== undefined) {
        throw __wfError(
          `instance ${JSON.stringify(instanceId)} already exists with status ` +
            JSON.stringify(meta.status),
        );
      }
      const generation = crypto.randomUUID();
      transaction.kv.put("__wf.meta", {
        workflowName,
        instanceId,
        params,
        retention,
        ...(locationHint === undefined ? {} : { locationHint }),
        generation,
        createdMs: Date.now(),
        status: "queued",
      });
      transaction.setAlarm(Date.now());
      return { id: instanceId, created: true };
    });
    return result;
  }
  async __wfStatus() {
    const meta = transactionSync(this._state.storage, (transaction) => {
      const current = transaction.kv.get("__wf.meta");
      if (current === undefined) return undefined;
      return expireTerminal(transaction, current, Date.now()) ? undefined : current;
    });
    if (meta === undefined) throw __wfError("instance does not exist");
    const status = { status: meta.status, rollback: null };
    if (meta.error !== undefined) status.error = meta.error;
    if (meta.output !== undefined) status.output = meta.output;
    return status;
  }
  async __wfDelete() {
    const storage = this._state.storage;
    const deleted = transactionSync(storage, (transaction) => {
      const meta = transaction.kv.get("__wf.meta");
      if (meta === undefined) return false;
      if (expireTerminal(transaction, meta, Date.now())) return false;
      clearInstance(transaction);
      return true;
    });
    if (!deleted) throw __wfError("instance does not exist");
    this._state.abort(new Error("WORKFLOW_INSTANCE_DELETED"));
  }
  async __wfPause() {
    const storage = this._state.storage;
    transactionSync(storage, (transaction) => {
      const meta = transaction.kv.get("__wf.meta");
      if (meta === undefined) throw __wfError("instance does not exist");
      if (__wfTerminal(meta.status) || meta.status === "paused" ||
          meta.status === "waitingForPause") return;
      if (meta.status === "running") {
        meta.status = "waitingForPause";
        transaction.setAlarm(Date.now());
      } else {
        meta.status = "paused";
        meta.pausedMs = Date.now();
        transaction.deleteAlarm();
      }
      transaction.kv.put("__wf.meta", meta);
    });
  }
  async __wfResume() {
    const storage = this._state.storage;
    transactionSync(storage, (transaction) => {
      const meta = transaction.kv.get("__wf.meta");
      if (meta === undefined) throw __wfError("instance does not exist");
      if (meta.status === "waitingForPause") {
        meta.status = "running";
        transaction.kv.put("__wf.meta", meta);
        transaction.setAlarm(Date.now());
        return;
      }
      if (meta.status !== "paused") {
        throw __wfError(
          `cannot resume an instance with status ${JSON.stringify(meta.status)}`,
        );
      }
      const offset = Math.max(0, Date.now() - (meta.pausedMs ?? Date.now()));
      for (const [key, record] of transaction.kv.list({
        prefix: __wfLedgerPrefix(meta.generation) + "step.",
      })) {
        if (record.status === "retrying") record.nextAt += offset;
        if (record.status === "sleeping" || record.status === "waiting") {
          record.deadline += offset;
        }
        transaction.kv.put(key, record);
      }
      delete meta.pausedMs;
      meta.status = "queued";
      transaction.kv.put("__wf.meta", meta);
      transaction.setAlarm(Date.now());
    });
  }
  async __wfRestart(options) {
    const checked = __wfRestartOptions(options);
    const storage = this._state.storage;
    transactionSync(storage, (transaction) => {
      const meta = transaction.kv.get("__wf.meta");
      if (meta === undefined) throw __wfError("instance does not exist");
      const oldPrefix = __wfLedgerPrefix(meta.generation);
      let targetOrdinal;
      if (checked.from !== undefined) {
        const expectedKind = checked.from.type === "waitForEvent"
          ? "event"
          : checked.from.type;
        let occurrence = 0;
        const history = [...transaction.kv.list({ prefix: oldPrefix + "step." })]
          .filter(([, record]) => Number.isInteger(record.ordinal))
          .sort((left, right) => left[1].ordinal - right[1].ordinal);
        for (const [key, record] of history) {
          const marker = oldPrefix + "step.";
          const suffix = key.slice(marker.length);
          const dot = suffix.indexOf(".");
          const name = dot < 0 ? "" : suffix.slice(dot + 1);
          if (record.kind !== expectedKind || name !== checked.from.name) continue;
          occurrence += 1;
          if (occurrence === checked.from.count) {
            targetOrdinal = record.ordinal;
            break;
          }
        }
        if (targetOrdinal === undefined) {
          throw __wfError(
            `restart() could not find ${checked.from.type} step ` +
              `${JSON.stringify(checked.from.name)} occurrence ${checked.from.count}`,
          );
        }
      }
      const generation = crypto.randomUUID();
      const newPrefix = __wfLedgerPrefix(generation);
      if (targetOrdinal !== undefined) {
        for (const [key, record] of transaction.kv.list({ prefix: oldPrefix + "step." })) {
          if (Number.isInteger(record.ordinal) && record.ordinal < targetOrdinal) {
            transaction.kv.put(newPrefix + key.slice(oldPrefix.length), record);
          }
        }
      }
      for (const [key] of transaction.kv.list({ prefix: oldPrefix })) {
        transaction.kv.delete(key);
      }
      meta.generation = generation;
      meta.status = "queued";
      delete meta.pausedMs;
      delete meta.output;
      delete meta.error;
      transaction.kv.put("__wf.meta", meta);
      transaction.setAlarm(Date.now());
    });
  }
  async __wfTerminate() {
    const storage = this._state.storage;
    transactionSync(storage, (transaction) => {
      const meta = transaction.kv.get("__wf.meta");
      if (meta === undefined) throw __wfError("instance does not exist");
      if (__wfTerminal(meta.status)) {
        throw __wfError(
          `cannot terminate an instance with status ${JSON.stringify(meta.status)}`,
        );
      }
      meta.status = "terminated";
      __wfFinishRetention(meta, transaction);
      transaction.kv.put("__wf.meta", meta);
    });
  }
  async __wfSendEvent(options) {
    const storage = this._state.storage;
    const { type, payload } = __wfEventOptions(options);
    transactionSync(storage, (transaction) => {
      const meta = transaction.kv.get("__wf.meta");
      if (meta === undefined) throw __wfError("instance does not exist");
      if (__wfTerminal(meta.status)) {
        throw __wfError(
          `cannot send an event to an instance with status ${JSON.stringify(meta.status)}`,
        );
      }
      const sequenceKey = __wfLedgerPrefix(meta.generation) + "eventSeq";
      const sequence = transaction.kv.get(sequenceKey) ?? 0;
      transaction.kv.put(sequenceKey, sequence + 1);
      transaction.kv.put(__wfEventKey(meta.generation, sequence), {
        type,
        payload,
        timestampMs: Date.now(),
      });
      if (meta.status !== "paused" && meta.status !== "waitingForPause") {
        transaction.setAlarm(Date.now());
      }
    });
  }
  async alarm() {
    const storage = this._state.storage;
    if (this._wfDriving !== undefined) {
      this._wfNudge = Date.now();
      await this._wfDriving.catch(() => {});
      if (this._wfNudge !== undefined) {
        this._wfNudge = undefined;
        const meta = await storage.get("__wf.meta");
        if (
          meta !== undefined && !__wfTerminal(meta.status) &&
          meta.status !== "paused" && meta.status !== "waitingForPause"
        ) {
          await storage.setAlarm(Date.now());
        }
      }
      return;
    }
    const meta = await storage.get("__wf.meta");
    if (meta === undefined) {
      await storage.deleteAlarm();
      return;
    }
    if (__wfTerminal(meta.status)) {
      transactionSync(storage, (transaction) => {
        const current = transaction.kv.get("__wf.meta");
        if (current === undefined) {
          transaction.deleteAlarm();
          return;
        }
        if (!expireTerminal(transaction, current, Date.now())) {
          transaction.setAlarm(current.expiresMs);
        }
      });
      return;
    }
    if (meta.status === "paused") {
      await storage.deleteAlarm();
      return;
    }
    if (meta.status === "waitingForPause") {
      transactionSync(storage, (transaction) => {
        const current = transaction.kv.get("__wf.meta");
        if (current === undefined || current.generation !== meta.generation ||
            current.status !== "waitingForPause") return;
        current.status = "paused";
        current.pausedMs = Date.now();
        transaction.kv.put("__wf.meta", current);
        transaction.deleteAlarm();
      });
      return;
    }
    const driving = this._drive(meta);
    this._wfDriving = driving;
    try {
      await driving;
    } finally {
      this._wfDriving = undefined;
    }
  }
  async _drive(meta) {
    const storage = this._state.storage;
    const settle = (mutate) => transactionSync(storage, (transaction) => {
      const current = transaction.kv.get("__wf.meta");
      if (current === undefined || __wfTerminal(current.status) ||
          current.generation !== meta.generation) return false;
      mutate(current, transaction);
      transaction.kv.put("__wf.meta", current);
      return true;
    });
    const className = __cell.workflows[meta.workflowName];
    const cls = className === undefined ? undefined : __cf.exports[className];
    if (typeof cls !== "function" ||
        typeof (cls.prototype && cls.prototype.run) !== "function") {
      settle((current, transaction) => {
        current.status = "errored";
        current.error = {
          name: "Error",
          message: className === undefined
            ? `workflow ${JSON.stringify(meta.workflowName)} is not declared ` +
              "in this deployment's `workflows`"
            : `workflow class ${JSON.stringify(className)} is not a module ` +
              "export with a run() method; export it and extend " +
              "WorkflowEntrypoint",
        };
        __wfFinishRetention(current, transaction);
      });
      return;
    }
    const driver = {
      storage: undefined,
      storageFailure: undefined,
      generation: meta.generation,
      ledgerPrefix: __wfLedgerPrefix(meta.generation),
      counts: new Map(),
      ordinal: 0,
      running: 0,
      blocked: [],
      pauseRequested: false,
      finished: false,
      checkQueued: false,
      stallTimer: undefined,
      clearStall() {
        if (this.stallTimer !== undefined) {
          clearTimeout(this.stallTimer);
          this.stallTimer = undefined;
        }
      },
    };
    driver.storage = __wfTrackStorageFailures(storage, driver);
    const outcome = new Promise((resolve) => {
      driver.finish = (result) => {
        if (driver.finished) return;
        driver.finished = true;
        driver.clearStall();
        resolve(result);
      };
    });
    driver.check = () => {
      if (driver.checkQueued || driver.finished) return;
      driver.checkQueued = true;
      setTimeout(() => {
        driver.checkQueued = false;
        if (driver.finished || driver.running !== 0) return;
        if (driver.pauseRequested) {
          driver.finish({ kind: "pause" });
          return;
        }
        if (driver.blocked.length > 0) {
          driver.finish({ kind: "suspend" });
          return;
        }
        if (driver.stallTimer !== undefined) return;
        driver.stallTimer = setTimeout(() => {
          driver.stallTimer = undefined;
          if (driver.finished || driver.running !== 0 || driver.blocked.length > 0) {
            return;
          }
          driver.finish({
            kind: "error",
            error: __wfError(
              "run() has been awaiting something that is not a step for " +
                (__WF_STALL_GRACE_MS / 1000) + " seconds while no step is " +
                "running or blocked; a replay cannot resume this wait, so " +
                "wrap long async work in step.do",
            ),
          });
        }, __WF_STALL_GRACE_MS);
      }, 0);
    };
    if (
      meta.status !== "running" &&
      !(await settle((current) => {
        current.status = "running";
      }))
    ) {
      return;
    }
    const step = __wfMakeStep(driver);
    const event = {
      payload: meta.params,
      timestamp: new Date(meta.createdMs),
      instanceId: meta.instanceId,
      workflowName: meta.workflowName,
    };
    const ctx = {
      waitUntil: __registerWaitUntil,
      passThroughOnException() {},
    };
    (async () => new cls(ctx, __cell.env).run(event, step))().then(
      (value) => driver.finish({ kind: "complete", value }),
      (error) => driver.finish({ kind: "error", error }),
    );
    let result = await outcome;
    if (driver.storageFailure !== undefined) {
      throw driver.storageFailure;
    }
    const currentMeta = await storage.get("__wf.meta");
    if (
      result.kind === "pause" ||
      (currentMeta !== undefined &&
        currentMeta.generation === meta.generation &&
        currentMeta.status === "waitingForPause")
    ) {
      settle((current, transaction) => {
        if (current.status !== "waitingForPause") return;
        current.status = "paused";
        current.pausedMs = Date.now();
        transaction.deleteAlarm();
      });
      return;
    }
    if (result.kind === "suspend") {
      let at = Math.min(...driver.blocked.map((entry) => entry.at));
      const nudge = await storage.getAlarm();
      if (nudge !== null) at = Math.min(at, nudge);
      if (this._wfNudge !== undefined) {
        at = Math.min(at, this._wfNudge);
        this._wfNudge = undefined;
      }
      settle((current, transaction) => {
        current.status = "waiting";
        transaction.setAlarm(at);
      });
      return;
    }
    if (result.kind === "complete") {
      try {
        if (result.value !== undefined) {
          __wfCheckValue(result.value, "the run() return value");
        }
      } catch (error) {
        result = { kind: "error", error };
      }
      if (result.kind === "complete") {
        settle((current, transaction) => {
          current.status = "complete";
          if (result.value !== undefined) current.output = result.value;
          __wfFinishRetention(current, transaction);
        });
        return;
      }
    }
    settle((current, transaction) => {
      current.status = "errored";
      current.error = __wfErrorRecord(result.error);
      __wfFinishRetention(current, transaction);
    });
  }
  };
})();
__runtimeClass("__Workflow", __WorkflowCell);

class NonRetryableError extends Error {
  constructor(message, name = "NonRetryableError") {
    super(message);
    this.name = name;
  }
}
__cellobjects.__cfWorkflows = { NonRetryableError };
__cellobjects.__pythonHost = {
  condemnIsolate: (reason) => __isolate_condemn(String(reason)),
};

const __wfValidInstanceId = (id) =>
  typeof id === "string" && id.length >= 1 && id.length <= 100 &&
  __WF_NAME_RE.test(id);
const __wfCreateOptions = (options, what, validateParams = true) => {
  if (!__wfOwnObject(options)) {
    throw __wfError(`${what} needs an object`);
  }
  const retention = __wfRetentionOptions(options.retention, what);
  const locationHint = __wfLocationHint(options.locationHint, what);
  const id = options.id === undefined ? crypto.randomUUID() : options.id;
  if (!__wfValidInstanceId(id)) {
    throw __wfError(
      `invalid instance id ${JSON.stringify(id)}: use letters, digits, ` +
        "\"-\" and \"_\" (not starting with \"-\"), at most 100 characters",
    );
  }
  if (validateParams && options.params !== undefined) {
    __wfCheckValue(options.params, "the workflow params");
  }
  return { id, params: options.params, retention, locationHint };
};

class WorkflowInstance {
  constructor(workflowName, id) {
    Object.defineProperty(this, "_workflowName", { value: workflowName });
    this.id = id;
  }
  get _stub() {
    return __cell.makeNamespace("__Workflow." + __cell.script)
      .getByName(this._workflowName + "/" + this.id);
  }
  async status() {
    return await this._stub.__wfStatus();
  }
  async terminate(options) {
    if (options && options.rollback) {
      throw __wfError(
        "terminate({rollback: true}) is not implemented in cellobjects; step " +
          "rollbackOptions are not implemented, so no handler could run",
      );
    }
    await this._stub.__wfTerminate();
  }
  async sendEvent(options) {
    await this._stub.__wfSendEvent(__wfEventOptions(options));
  }
  async pause() {
    await this._stub.__wfPause();
  }
  async resume() {
    await this._stub.__wfResume();
  }
  async restart(options) {
    await this._stub.__wfRestart(__wfRestartOptions(options));
  }
  async delete() {
    try {
      await this._stub.__wfDelete();
    } catch (error) {
      if (!String(error && error.message || error).includes("WORKFLOW_INSTANCE_DELETED")) {
        throw error;
      }
    }
  }
}

class Workflow {
  constructor(workflowName) {
    Object.defineProperty(this, "_workflowName", { value: workflowName });
  }
  async _create(options, skipExisting) {
    const { id, params, retention, locationHint } = options;
    const instance = new WorkflowInstance(this._workflowName, id);
    const result = await instance._stub.__wfCreate({
      workflowName: this._workflowName,
      instanceId: id,
      params,
      retention,
      locationHint,
      skipExisting,
    });
    return result.created ? instance : undefined;
  }
  async create(options = {}) {
    return await this._create(__wfCreateOptions(options, "create()"), false);
  }
  async createBatch(batch) {
    if (!Array.isArray(batch)) {
      throw __wfError("createBatch() needs an array of create options");
    }
    if (batch.length > 100) {
      throw __wfError(
        `createBatch() accepts at most 100 instances, got ${batch.length}`,
      );
    }
    if (batch.length === 0) {
      throw __wfError("createBatch() needs at least one instance");
    }
    const optionsList = batch.map((options, index) =>
      __wfCreateOptions(options, `createBatch() item ${index}`, false));
    const creatable = [];
    for (const options of optionsList) {
      let encoded;
      try {
        if (options.params !== undefined) {
          encoded = __wfEncodeValue(options.params, "the workflow params");
        }
      } catch {
        continue;
      }
      if (encoded !== undefined) {
        __wfCheckEncodedValue(encoded, "the workflow params");
      }
      creatable.push(options);
    }
    const created = [];
    for (const options of creatable) {
      const instance = await this._create(options, true);
      if (instance !== undefined) created.push(instance);
    }
    return created;
  }
  async get(id) {
    if (!__wfValidInstanceId(id)) {
      throw __wfError(`invalid instance id ${JSON.stringify(id)}`);
    }
    const instance = new WorkflowInstance(this._workflowName, id);
    await instance._stub.__wfStatus();
    return instance;
  }
  async deleteBatch(instanceIds) {
    if (!Array.isArray(instanceIds)) {
      throw __wfError("deleteBatch() needs an array of instance ids");
    }
    if (instanceIds.length < 1 || instanceIds.length > 100) {
      throw __wfError(
        `deleteBatch() accepts 1 to 100 instance ids, got ${instanceIds.length}`,
      );
    }
    for (const id of instanceIds) {
      if (!__wfValidInstanceId(id)) {
        throw __wfError(`invalid instance id ${JSON.stringify(id)}`);
      }
    }
    const uniqueIds = [...new Set(instanceIds)];
    const settled = await Promise.allSettled(uniqueIds.map(async (id) => {
      const instance = new WorkflowInstance(this._workflowName, id);
      await instance.delete();
    }));
    const results = new Map(uniqueIds.map((id, index) => [id, settled[index]]));
    const output = { deleted: [], errors: [] };
    for (const id of instanceIds) {
      const result = results.get(id);
      if (result.status === "fulfilled") {
        output.deleted.push({ id });
        continue;
      }
      const notFound = String(result.reason && result.reason.message || result.reason)
        .includes("instance does not exist");
      output.errors.push({
        id,
        code: notFound ? 10400 : 10001,
        message: notFound
          ? "workflows.api.error.instance.not_found"
          : "workflows.api.error.internal_server",
      });
    }
    return output;
  }
}

const __makeWorkflow = __cellobjects.__makeWorkflow =
  (workflowName) => new Workflow(workflowName);
const __cf = __cellobjects.__cf = {
  DurableObject: class DurableObject {
    constructor(ctx, env) { this.ctx = ctx; this.env = env; }
  },
  RpcTarget: class RpcTarget {
    constructor() {
      Object.defineProperty(this, "__cellobjectsRpcTarget", {
        value: __rpcNoClone, enumerable: true,
      });
    }
  },
  WorkerEntrypoint: class WorkerEntrypoint {
    constructor(ctx, env) { this.ctx = ctx; this.env = env; }
  },
  WorkflowEntrypoint: class WorkflowEntrypoint {
    constructor(ctx, env) { this.ctx = ctx; this.env = env; }
  },
  RpcStub: class RpcStub {
    constructor(target) {
      if (target === null ||
          (typeof target !== "object" && typeof target !== "function"))
        throw new TypeError(
          "RpcStub requires an object or function.");
      return __makeStub(
        __newEntry(target), typeof target === "function");
    }
  },
  RpcPromise: class RpcPromise extends Promise {},
  RpcProperty: class RpcProperty {},
  ServiceStub: class ServiceStub {},
  waitUntil(promise) {
    if (!__wait_until_active())
      throw new Error(
        "Disallowed operation called within global scope.");
    __registerWaitUntil(promise);
  },
  exports: {},
  get env() { return __cell.env; },
};
const __stubCache = new Map();
const __nodeStubFor = __cellobjects.__nodeStubFor = (path) => {
  let stub = __stubCache.get(path);
  if (stub) return stub;
  stub = new Proxy(function () {}, {
    get: (_t, p) => {
      if (p === "then") return undefined;
      if (p === Symbol.toPrimitive || p === "toString" || p === "valueOf")
        return () => "";
      if (p === Symbol.toStringTag) return "NodeStub";
      if (p === Symbol.iterator) return function* () {};
      if (typeof p !== "string") return undefined;
      return __nodeStubFor(path + "." + p);
    },
    apply() { throw new Error(path + " is not implemented in cellobjects"); },
    construct() { throw new Error(path + " is not implemented in cellobjects"); },
  });
  __stubCache.set(path, stub);
  return stub;
};
__cellobjects.__nodeStub = __nodeStubFor("node builtin");
if (!globalThis.Event) {
  globalThis.Event = class Event {
    #type; #bubbles; #cancelable; #composed;
    #defaultPrevented = false;
    #eventPhase = 0;
    #target; #currentTarget; #path;
    #stop = false; #stopImmediate = false; #dispatching = false;
    #trusted = false;
    constructor(type, init = {}) {
      if (arguments.length === 0)
        throw new TypeError(
          "Failed to construct 'Event': 1 argument required, but only " +
          "0 present.");
      if (init !== undefined && init !== null &&
          typeof init !== "object")
        throw new TypeError(
          "Failed to construct 'Event': The provided value is not of " +
          "type 'EventInit'.");
      const options = init || {};
      this.#type = `${type}`;
      this.#bubbles = !!options.bubbles;
      this.#cancelable = !!options.cancelable;
      this.#composed = !!options.composed;
    }
    get type() { return this.#type; }
    get bubbles() { return this.#bubbles; }
    get cancelable() { return this.#cancelable; }
    get composed() { return this.#composed; }
    get defaultPrevented() { return this.#defaultPrevented; }
    get eventPhase() { return this.#eventPhase; }
    get target() { return this.#target; }
    get currentTarget() { return this.#currentTarget; }
    get isTrusted() { return this.#trusted; }
    get timeStamp() { return 0; }
    get returnValue() { return !this.#defaultPrevented; }
    get cancelBubble() { return this.#stop; }
    set cancelBubble(value) { if (value) this.#stop = true; }
    composedPath() { return this.#path ? this.#path.slice() : []; }
    preventDefault() {
      if (this.#cancelable) this.#defaultPrevented = true;
    }
    stopPropagation() { this.#stop = true; }
    stopImmediatePropagation() {
      this.#stop = true;
      this.#stopImmediate = true;
    }
    get _dispatching() { return this.#dispatching; }
    get _stopImmediate() { return this.#stopImmediate; }
    _trust() { this.#trusted = true; }
    _begin(target) {
      this.#dispatching = true;
      this.#target = target;
      this.#currentTarget = target;
      this.#eventPhase = 2;
      this.#path = [target];
      this.#stop = false;
      this.#stopImmediate = false;
    }
    _end() {
      this.#eventPhase = 0;
      this.#dispatching = false;
    }
  };
  {
    const phases = {
      NONE: 0, CAPTURING_PHASE: 1, AT_TARGET: 2, BUBBLING_PHASE: 3,
    };
    for (const [name, value] of Object.entries(phases)) {
      const d = { value, writable: false, enumerable: true,
        configurable: false };
      Object.defineProperty(globalThis.Event, name, d);
      Object.defineProperty(globalThis.Event.prototype, name, d);
    }
  }
}
if (!globalThis.CustomEvent) {
  globalThis.CustomEvent = class CustomEvent extends Event {
    constructor(type, init = {}) {
      super(type, init);
      this.detail = init.detail === undefined ? null : init.detail;
    }
  };
}
if (!globalThis.ExtendableEvent) {
  globalThis.ExtendableEvent = class ExtendableEvent extends Event {
    constructor() {
      throw new TypeError("Illegal constructor");
    }
  };
}
const __eventHandlerEntry = Symbol("eventHandlerEntry");
const __getEventHandler = (target, type) =>
  (target._listeners.get(type) || [])
    .find((entry) => entry[__eventHandlerEntry])?.callback ?? null;
const __setEventHandler = (target, type, callback) => {
  const list = target._listeners.get(type) || [];
  const entry = list.find((item) => item[__eventHandlerEntry]);
  if (typeof callback !== "function") {
    if (entry) list.splice(list.indexOf(entry), 1);
    return;
  }
  if (entry) {
    entry.callback = callback;
  } else {
    list.push({ callback, once: false, [__eventHandlerEntry]: true });
    target._listeners.set(type, list);
  }
};
if (!globalThis.EventTarget) {
  globalThis.EventTarget = class EventTarget {
    constructor() { this._listeners = new Map(); }
    addEventListener(type, callback, options = {}) {
      if (callback === null || callback === undefined) return;
      if (typeof callback !== "function" &&
          typeof callback.handleEvent !== "function")
        throw new TypeError(
          "Failed to execute 'addEventListener' on 'EventTarget': " +
          "parameter 2 is not of type 'EventListener'.");
      const object = typeof options === "object" && options !== null;
      if (object ? options.capture || options.passive : !!options)
        throw new TypeError(
          "Cells does not support the 'capture' or 'passive' options " +
          "on addEventListener().");
      const signal = object ? options.signal : undefined;
      if (signal && signal.aborted) return;
      const key = String(type);
      const list = this._listeners.get(key) || [];
      if (list.some((e) => e.callback === callback)) return;
      list.push({ callback, once: object && !!options.once });
      this._listeners.set(key, list);
      if (signal)
        signal.addEventListener("abort", () =>
          this.removeEventListener(key, callback), { once: true });
    }
    removeEventListener(type, callback, options = {}) {
      const object = typeof options === "object" && options !== null;
      if (object ? options.capture : !!options)
        throw new TypeError(
          "Cells does not support the 'capture' option on " +
          "removeEventListener().");
      const list = this._listeners.get(String(type));
      if (!list) return;
      const index = list.findIndex((e) => e.callback === callback);
      if (index >= 0) list.splice(index, 1);
    }
    dispatchEvent(event) {
      if (!(event instanceof Event))
        throw new TypeError("argument is not an Event");
      if (event._dispatching)
        throw new DOMException(
          "The event is already being dispatched.",
          "InvalidStateError");
      event._begin(this);
      for (const item of (this._listeners.get(event.type) || []).slice()) {
        if (event._stopImmediate) break;
        if (item.once)
          this.removeEventListener(event.type, item.callback);
        if (typeof item.callback === "function")
          item.callback.call(this, event);
        else item.callback.handleEvent(event);
      }
      const handler = this["on" + event.type];
      const hasEventHandler = (this._listeners.get(event.type) || [])
        .some((item) => item[__eventHandlerEntry]);
      if (!hasEventHandler && !event._stopImmediate &&
          typeof handler === "function")
        handler.call(this, event);
      event._end();
      return !event.defaultPrevented;
    }
  };
}
if (typeof globalThis.addEventListener !== "function") {
  const globalTarget = new EventTarget();
  for (const name of
    ["addEventListener", "removeEventListener", "dispatchEvent"])
    globalThis[name] = globalTarget[name].bind(globalTarget);
}
if (!globalThis.MessageEvent) {
  globalThis.MessageEvent = class MessageEvent extends Event {
    constructor(type, init = {}) {
      super(type, init);
      this.data = init.data;
      this.origin = String(init.origin || "");
      this.lastEventId = String(init.lastEventId || "");
    }
  };
}
if (!globalThis.CloseEvent) {
  globalThis.CloseEvent = class CloseEvent extends Event {
    constructor(type, init = {}) {
      super(type, init);
      this.code = Number(init.code || 0);
      this.reason = String(init.reason || "").toWellFormed
        ? String(init.reason || "").toWellFormed()
        : String(init.reason || "").replace(
          /[\uD800-\uDFFF]/g,
          (unit, index, whole) => {
            const code = unit.charCodeAt(0);
            const next = whole.charCodeAt(index + 1);
            const prev = whole.charCodeAt(index - 1);
            const paired = code <= 0xDBFF
              ? next >= 0xDC00 && next <= 0xDFFF
              : prev >= 0xD800 && prev <= 0xDBFF;
            return paired ? unit : "\uFFFD";
          },
        );
      this.wasClean = !!init.wasClean;
    }
  };
}
if (!globalThis.DOMException) {
  globalThis.DOMException = class DOMException extends Error {
    constructor(message = "", name = "Error") { super(message); this.name = name; }
  };
  {
    const codes = [
      ["INDEX_SIZE_ERR", 1], ["DOMSTRING_SIZE_ERR", 2],
      ["HIERARCHY_REQUEST_ERR", 3], ["WRONG_DOCUMENT_ERR", 4],
      ["INVALID_CHARACTER_ERR", 5], ["NO_DATA_ALLOWED_ERR", 6],
      ["NO_MODIFICATION_ALLOWED_ERR", 7], ["NOT_FOUND_ERR", 8],
      ["NOT_SUPPORTED_ERR", 9], ["INUSE_ATTRIBUTE_ERR", 10],
      ["INVALID_STATE_ERR", 11], ["SYNTAX_ERR", 12],
      ["INVALID_MODIFICATION_ERR", 13], ["NAMESPACE_ERR", 14],
      ["INVALID_ACCESS_ERR", 15], ["VALIDATION_ERR", 16],
      ["TYPE_MISMATCH_ERR", 17], ["SECURITY_ERR", 18],
      ["NETWORK_ERR", 19], ["ABORT_ERR", 20],
      ["URL_MISMATCH_ERR", 21], ["QUOTA_EXCEEDED_ERR", 22],
      ["TIMEOUT_ERR", 23], ["INVALID_NODE_TYPE_ERR", 24],
      ["DATA_CLONE_ERR", 25],
    ];
    for (const [name, value] of codes) {
      const d = { value, writable: false, enumerable: true,
        configurable: false };
      Object.defineProperty(globalThis.DOMException, name, d);
      Object.defineProperty(globalThis.DOMException.prototype, name, d);
    }
    const legacy = {
      IndexSizeError: 1, HierarchyRequestError: 3, WrongDocumentError: 4,
      InvalidCharacterError: 5, NoModificationAllowedError: 7,
      NotFoundError: 8, NotSupportedError: 9, InUseAttributeError: 10,
      InvalidStateError: 11, SyntaxError: 12, InvalidModificationError: 13,
      NamespaceError: 14, InvalidAccessError: 15, TypeMismatchError: 17,
      SecurityError: 18, NetworkError: 19, AbortError: 20,
      URLMismatchError: 21, QuotaExceededError: 22, TimeoutError: 23,
      InvalidNodeTypeError: 24, DataCloneError: 25,
    };
    Object.defineProperty(globalThis.DOMException.prototype, "code", {
      get() { return legacy[this.name] ?? 0; },
      enumerable: true, configurable: true,
    });
  }
}
if (!globalThis.AbortSignal) {
  const __abortBrand = Symbol("abortSignal");
  globalThis.AbortSignal = class AbortSignal extends EventTarget {
    constructor() {
      if (arguments[0] !== __abortBrand) {
        throw new TypeError("Illegal constructor");
      }
      super();
      this.aborted = false;
      this.reason = undefined;
      this.__cellobjectsHost = __rpcNoClone;
    }
    throwIfAborted() { if (this.aborted) throw this.reason; }
    static abort(reason = new DOMException("This operation was aborted", "AbortError")) {
      const c = new AbortController(); c.abort(reason); return c.signal;
    }
    static timeout(ms) {
      const c = new AbortController();
      __op_timer_unrefed(Number(ms) || 0).then(() => { // SHIELD
        try { // SHIELD
          c.abort(new DOMException(
            "The operation was aborted due to timeout", "TimeoutError",
          ));
        } catch {}
      }, () => {});
      return c.signal;
    }
    static any(signals) {
      const c = new AbortController();
      for (const signal of signals) {
        if (signal.aborted) { c.abort(signal.reason); break; }
        signal.addEventListener("abort", () => c.abort(signal.reason), { once: true });
      }
      return c.signal;
    }
  };
  Object.defineProperty(globalThis.AbortSignal.prototype, "onabort", {
    configurable: true,
    enumerable: true,
    get() {
      if (!(this instanceof globalThis.AbortSignal))
        throw new TypeError("Illegal invocation");
      return __getEventHandler(this, "abort");
    },
    set(value) {
      if (!(this instanceof globalThis.AbortSignal))
        throw new TypeError("Illegal invocation");
      __setEventHandler(this, "abort", value);
    },
  });
  globalThis.AbortController = class AbortController {
    constructor() { this.signal = new AbortSignal(__abortBrand); }
    abort(reason = new DOMException("This operation was aborted", "AbortError")) {
      __abortSignal(this.signal, reason);
    }
  };
}
if (!globalThis.Blob) {
  const __blobNoClone = () => {};
  globalThis.Blob = class Blob {
    constructor(parts = [], options = {}) {
      if (options && options.endings !== undefined)
        throw new Error(
          "The 'endings' field on 'Options' is not implemented.");
      this.size = 0;
      const rawType = String(options.type || "");
      this.type = /^[\u0020-\u007e]*$/.test(rawType)
        ? rawType.toLowerCase() : "";
      this.__cellobjectsHost = __blobNoClone;
      const sources = [];
      for (const part of parts) {
        if (part instanceof Blob) sources.push(part._bytes);
        else if (part instanceof ArrayBuffer ||
                 ArrayBuffer.isView(part)) sources.push(part);
        else sources.push(new TextEncoder().encode(String(part)));
      }
      const chunks = sources.map((source) =>
        source instanceof Uint8Array ? source
          : source instanceof ArrayBuffer ? new Uint8Array(source)
            : new Uint8Array(
              source.buffer, source.byteOffset, source.byteLength));
      let total = 0;
      for (const chunk of chunks) total += chunk.byteLength;
      const LIMIT = 134217728;
      if (total > LIMIT)
        throw new RangeError(
          `Blob size ${total} exceeds limit ${LIMIT}`);
      const bytes = new Uint8Array(total);
      let offset = 0;
      for (const chunk of chunks) {
        bytes.set(chunk, offset);
        offset += chunk.byteLength;
      }
      Object.defineProperty(this, "_bytes", {
        value: bytes, writable: true, configurable: true,
      });
      this.size = total;
    }
    async arrayBuffer() { return this._bytes.slice().buffer; }
    async bytes() { return this._bytes.slice(); }
    async text() { return new TextDecoder().decode(this._bytes); }
    stream() {
      const bytes = this._bytes;
      return new ReadableStream({
        start(controller) {
          if (bytes.byteLength) controller.enqueue(bytes.slice());
          controller.close();
        },
      });
    }
    [Symbol.for("nodejs.util.inspect.custom")]() {
      return `Blob { size: ${this.size}, type: '${this.type}' }`;
    }
    slice(start = 0, end = this.size, type = "") {
      const norm = (n, fallback) => {
        n = n === undefined ? fallback : Number(n);
        return n < 0 ? Math.max(this.size + n, 0) : Math.min(n, this.size);
      };
      const a = norm(start, 0), b = norm(end, this.size);
      return new Blob(
        [this._bytes.subarray(a, Math.max(a, b))], { type });
    }
    get [Symbol.toStringTag]() { return "Blob"; }
  };
}
if (!globalThis.File) {
  globalThis.File = class File extends Blob {
    #name;
    #lastModified;
    constructor(parts, name, options = {}) {
      if (arguments.length < 2)
        throw new TypeError(
          "Failed to construct 'File': 2 arguments required, but " +
          `only ${arguments.length} present.`);
      super(parts, options);
      this.#name = String(name);
      const lm = options == null ? undefined : options.lastModified;
      if (lm === undefined) this.#lastModified = Date.now();
      else {
        const n = +lm;
        this.#lastModified = Number.isFinite(n) ? Math.trunc(n) : 0;
      }
    }
    get name() { return this.#name; }
    get lastModified() { return this.#lastModified; }
    get [Symbol.toStringTag]() { return "File"; }
    [Symbol.for("nodejs.util.inspect.custom")]() {
      return `File { name: '${this.name}', ` +
        `lastModified: ${this.lastModified}, size: ${this.size}, ` +
        `type: '${this.type}' }`;
    }
  };
  for (const key of ["name", "lastModified"]) {
    const desc =
      Object.getOwnPropertyDescriptor(File.prototype, key);
    desc.enumerable = true;
    Object.defineProperty(File.prototype, key, desc);
  }
}
if (!globalThis.FormData) {
const __CR = 13, __LF = 10, __DASH = 45;
const __bytesIndexOf = (haystack, needle, from) => {
  const last = haystack.length - needle.length;
  outer: for (let i = from; i <= last; i++) {
    for (let j = 0; j < needle.length; j++)
      if (haystack[i + j] !== needle[j]) continue outer;
    return i;
  }
  return -1;
};
const __delimiterIndex = (bytes, delimiter, from) => {
  for (let at = from;;) {
    const found = __bytesIndexOf(bytes, delimiter, at);
    if (found < 0) return -1;
    if (found === 0 || bytes[found - 1] === __LF) return found;
    at = found + 1;
  }
};
const __CD_NAME =
  /(?:^|;)\s*name\s*=\s*(?:"((?:[^"\\]|\\.)*)"|([^;]*))/i;
const __CD_FILENAME =
  /(?:^|;)\s*filename\s*=\s*(?:"((?:[^"\\]|\\.)*)"|([^;]*))/i;
__cellobjects.__parseFormData = (bytes, contentType) => {
  const ct = String(contentType || "");
  if (/^\s*application\/x-www-form-urlencoded/i.test(ct)) {
    const charset = /;\s*charset\s*=\s*"?([^";]+)/i.exec(ct);
    if (charset && !/^utf-?8$/i.test(charset[1].trim()))
      throw new TypeError(
        `Unsupported charset "${charset[1].trim()}". FormData can only ` +
        "parse UTF-8 encoded bodies.");
    const form = new FormData();
    for (const [key, value] of new URLSearchParams(
      new TextDecoder().decode(bytes)))
      form.append(key, value);
    return form;
  }
  if (!/^\s*multipart\/form-data/i.test(ct))
    throw new TypeError(
      "Unrecognized Content-Type header value. FormData can only " +
      "parse the following MIME types: multipart/form-data, " +
      "application/x-www-form-urlencoded");
  const found = /boundary\s*=\s*(?:"([^"]*)"|([^;]+))/i.exec(ct);
  if (!found)
    throw new TypeError(
      "No boundary was found in the multipart/form-data " +
      "Content-Type header.");
  const boundary = (found[1] !== undefined ? found[1] : found[2]).trim();
  const form = new FormData();
  const delimiter = new TextEncoder().encode("--" + boundary);
  let cursor = __delimiterIndex(bytes, delimiter, 0);
  if (cursor < 0)
    throw new TypeError(
      "No boundary delimiter was found in the multipart/form-data body.");
  cursor += delimiter.length;
  for (;;) {
    if (bytes[cursor] === __DASH && bytes[cursor + 1] === __DASH) break;
    const lineBreak = bytes[cursor] === __CR && bytes[cursor + 1] === __LF
      ? 2
      : bytes[cursor] === __LF ? 1 : 0;
    if (lineBreak === 0)
      throw new TypeError(
        "A boundary delimiter must be followed by CRLF, LF, or \"--\".");
    cursor += lineBreak;
    const partStart = cursor;
    const next = __delimiterIndex(bytes, delimiter, partStart);
    if (next < 0)
      throw new TypeError(
        "The multipart/form-data body ended without a closing boundary " +
        "delimiter.");
    let chunkEnd = next;
    if (chunkEnd > partStart && bytes[chunkEnd - 1] === __LF) {
      chunkEnd -= 1;
      if (chunkEnd > partStart && bytes[chunkEnd - 1] === __CR) chunkEnd -= 1;
    }
    cursor = next + delimiter.length;
    let headerEnd = -1, bodyStart = -1;
    for (let i = partStart; i < chunkEnd; i++) {
      const first = bytes[i] === __CR && bytes[i + 1] === __LF
        ? 2
        : bytes[i] === __LF ? 1 : 0;
      if (first === 0) continue;
      const after = i + first;
      const second = bytes[after] === __CR && bytes[after + 1] === __LF
        ? 2
        : bytes[after] === __LF ? 1 : 0;
      if (second === 0) continue;
      headerEnd = i;
      bodyStart = after + second;
      break;
    }
    if (headerEnd < 0)
      throw new TypeError(
        "A FormData part's headers must be terminated by a blank line.");
    const rawHeaders = new TextDecoder().decode(
      bytes.subarray(partStart, headerEnd));
    const body = bytes.subarray(bodyStart, chunkEnd);
    let disposition = null;
    let type = "";
    for (const line of rawHeaders.split(/\r?\n/)) {
      const colon = line.indexOf(":");
      if (colon < 0) continue;
      const name = line.slice(0, colon).trim().toLowerCase();
      const value = line.slice(colon + 1).trim();
      if (name === "content-disposition") disposition = value;
      else if (name === "content-type") type = value;
    }
    if (disposition === null)
      throw new TypeError(
        "Content-Disposition header is required for each FormData " +
        "part.");
    const kind = disposition.split(";")[0].trim();
    if (kind.toLowerCase() !== "form-data")
      throw new TypeError(
        "Content-Disposition header for FormData part must have the " +
        "value \"form-data\", possibly followed by parameters. Got: " +
        "\"" + kind + "\"");
    const param = (pattern) => {
      const m = pattern.exec(disposition);
      if (!m) return undefined;
      const raw = m[1] !== undefined ? m[1] : (m[2] || "").trim();
      if (/\\$/.test(raw.replace(/\\\\/g, "")))
        throw new TypeError(
          "Name or filename can't end with backslash");
      return raw.replace(/\\(.)/g, "$1");
    };
    const name = param(__CD_NAME);
    if (name === undefined)
      throw new TypeError(
        "Content-Disposition header for FormData part must have a " +
        "name parameter.");
    const filename = param(__CD_FILENAME);
    if (filename === undefined)
      form.append(name, new TextDecoder().decode(body));
    else
      form.append(
        name, new File([body], filename, { type: type || "" }));
  }
  return form;
};
  const __formDataValue = (value, filename) => {
    if (!(value instanceof Blob)) return String(value);
    if (value instanceof File && filename === undefined) return value;
    return new File(
      [value],
      filename === undefined ? "blob" : String(filename),
      {
        type: value.type,
        lastModified:
          value instanceof File ? value.lastModified : undefined,
      },
    );
  };
  globalThis.FormData = class FormData {
    constructor() { this._entries = []; }
    append(name, value, filename) {
      this._entries.push(
        [String(name), __formDataValue(value, filename)]);
    }
    set(name, value, filename) {
      value = __formDataValue(value, filename);
      const key = String(name);
      const first = this._entries.findIndex(([k]) => k === key);
      if (first < 0) { this._entries.push([key, value]); return; }
      this._entries[first] = [key, value];
      for (let i = this._entries.length - 1; i > first; i--)
        if (this._entries[i][0] === key) this._entries.splice(i, 1);
    }
    get(name) {
      const row = this._entries.find(([key]) => key === String(name));
      return row ? row[1] : null;
    }
    getAll(name) {
      return this._entries.filter(([key]) => key === String(name)).map(([, value]) => value);
    }
    has(name) { return this._entries.some(([key]) => key === String(name)); }
    delete(name) {
      const key = String(name);
      for (let i = this._entries.length - 1; i >= 0; i--)
        if (this._entries[i][0] === key) this._entries.splice(i, 1);
    }
    _iterate(pick) {
      const self = this;
      let index = 0;
      const iterator = {
        next() {
          if (index >= self._entries.length)
            return { value: undefined, done: true };
          return { value: pick(self._entries[index++]), done: false };
        },
        [Symbol.iterator]() { return iterator; },
      };
      return iterator;
    }
    entries() { return this._iterate((e) => [e[0], e[1]]); }
    keys() { return this._iterate((e) => e[0]); }
    values() { return this._iterate((e) => e[1]); }
    [Symbol.iterator]() { return this.entries(); }
    forEach(callback, thisArg) {
      if (typeof callback !== "function")
        throw new TypeError(
          "Failed to execute 'forEach' on 'FormData': parameter 1 is " +
          "not of type 'Function'.");
      for (const [key, value] of this.entries())
        callback.call(thisArg, value, key, this);
    }
  };
}
if (!globalThis.ErrorEvent) {
  globalThis.ErrorEvent = class ErrorEvent extends Event {
    constructor(type, init = {}) {
      super(type, init);
      this.message = String(init.message ?? "");
      this.filename = String(init.filename ?? "");
      this.lineno = Number(init.lineno ?? 0);
      this.colno = Number(init.colno ?? 0);
      this.error = init.error;
    }
  };
}
for (const n of ["WebSocket", "EventTarget", "Event", "MessageEvent",
  "CloseEvent", "ErrorEvent", "SubtleCrypto", "TransformStream",
  "ReadableStream", "WritableStream", "ReadableStreamDefaultReader",
  "WritableStreamDefaultWriter",
  "ByteLengthQueuingStrategy", "CountQueuingStrategy",
  "TextEncoderStream", "TextDecoderStream"]) {
  if (!globalThis[n]) globalThis[n] = class {};
}
for (const n of ["BroadcastChannel", "FileReader"]) {
  if (!globalThis[n]) globalThis[n] = class {
    constructor() {
      throw new Error(n + " is not implemented in cellobjects");
    }
  };
}
const __sockets = __cellobjects.__sockets = new Map();
let __isSocket, __socketId, __socketTarget, __setSocketTarget; // SHIELD
let __socketScope, __setSocketScope; // SHIELD
let __minted = null; // SHIELD
const __WS_NOT_ACCEPTED = // SHIELD
  "You must call one of accept() or state.acceptWebSocket() on this " + // SHIELD
  "WebSocket before sending messages."; // SHIELD
const __wsCloseCode = (code) => { // SHIELD
  let value = Number(code); // SHIELD
  value = Number.isFinite(value) ? Math.trunc(value) : 0; // SHIELD
  if (value > 2147483647 || value < -2147483648) // SHIELD
    throw new TypeError(
      "Value out of range. Must be between -2147483648 and 2147483647 " + // SHIELD
      "(inclusive)."); // SHIELD
  if (!(value >= 1000 && value < 5000 && value !== 1004 && value !== 1005 && // SHIELD
      value !== 1006 && value !== 1015)) // SHIELD
    throw new DOMException(
      `Invalid WebSocket close code: ${value}.`, "InvalidAccessError"); // SHIELD
  return value;
};
const __WsBlob = globalThis.Blob; // SHIELD
const __wsBytes = (data) => { // SHIELD
  if (data instanceof ArrayBuffer) return new Uint8Array(data.slice(0));
  if (ArrayBuffer.isView(data)) // SHIELD
    return new Uint8Array(data.buffer.slice( // SHIELD
      data.byteOffset, data.byteOffset + data.byteLength)); // SHIELD
  if (data instanceof __WsBlob) return data._bytes.slice(); // SHIELD
  return null; // SHIELD
}; // SHIELD
function __reportListenerError(error) { // SHIELD
  try { // SHIELD
    console.error("Uncaught", error); // SHIELD
  } catch { // SHIELD
  } // SHIELD
} // SHIELD
const __WebSocket = globalThis.WebSocket = class WebSocket extends EventTarget { // SHIELD
  #id; // SHIELD
  #target = null; // SHIELD
  #boundTarget = null; // SHIELD
  #mintedCtx = 0; // SHIELD
  #mintedScope = ""; // SHIELD
  #scope = null; // SHIELD
  #ctx = 0; // SHIELD
  #owner = ""; // SHIELD
  #ownedHere() { // SHIELD
    if (this.#ctx !== 0 && __ws_request_context() !== this.#ctx) // SHIELD
      throw __dialScope() ? __objectCtxError("WebSocket") : __ctxError("WebSocket"); // SHIELD
    const owner = this.#scope || this.#owner; // SHIELD
    if (!owner) return; // SHIELD
    if (this.#target !== null && !this._closeSent && !this._incomingClosed && // SHIELD
        this.readyState !== WebSocket.READY_STATE_CLOSED) // SHIELD
      return; // SHIELD
    const running = __dialScope(); // SHIELD
    if (running !== owner) // SHIELD
      throw running ? __objectCtxError("WebSocket") : __ctxError("WebSocket"); // SHIELD
  } // SHIELD
  static { // SHIELD
    __isSocket = (ws) => ws !== null && typeof ws === "object" && #id in ws; // SHIELD
    __socketId = (ws) => ws.#id; // SHIELD
    __socketTarget = (ws) => ws.#target; // SHIELD
    __setSocketTarget = (ws, target) => { ws.#target = target; }; // SHIELD
    __socketScope = (ws) => ws.#scope; // SHIELD
    __setSocketScope = (ws, scope) => { ws.#scope = scope; }; // SHIELD
  } // SHIELD
  static CONNECTING = 0;
  static OPEN = 1;
  static CLOSING = 2;
  static CLOSED = 3;
  static READY_STATE_CONNECTING = 0;
  static READY_STATE_OPEN = 1;
  static READY_STATE_CLOSING = 2;
  static READY_STATE_CLOSED = 3;
  constructor(url, protocols = []) { // SHIELD
    const minted = __minted; // SHIELD
    __minted = null; // SHIELD
    super(); // SHIELD
    const dialed = minted === null; // SHIELD
    const boundTarget = dialed ? null : minted.target; // SHIELD
    if (dialed) url = String(url); // SHIELD
    const outbound = dialed || boundTarget !== null;
    this._outbound = outbound;
    this._dialed = dialed; // SHIELD
    this.#boundTarget = boundTarget; // SHIELD
    if (boundTarget !== null) {
      const running = __dialScope(); // SHIELD
      if (running) this.#mintedScope = running; // SHIELD
      else this.#mintedCtx = __ws_request_context(); // SHIELD
    } // SHIELD
    this._bound = false;
    this._pendingClose = null;
    this.#id = outbound ? __ws_alloc() : minted.id; // SHIELD
    this._attachmentBytes = null; // SHIELD
    this._accepted = false;
    this._hibernatable = false;
    this._closeSent = false; // SHIELD
    this._incomingClosed = false; // SHIELD
    this._handedOff = false; // SHIELD
    this._pending = [];
    this._loopback = null;
    this.readyState = outbound ? 0 : 1;
    this._binaryType = __cell.compat?.websocketStandardBinaryType
      ? "blob"
      : "arraybuffer";
    this.url = dialed ? url : null; // SHIELD
    this.protocol = "";
    this.extensions = "";
    if (boundTarget !== null) {
      this._polled = true;
      this.#target = boundTarget; // SHIELD
    }
    if (dialed) {
      let parsed;
      try {
        parsed = new URL(url);
      } catch {
        throw new DOMException(
          "WebSocket Constructor: The url is invalid.",
          "SyntaxError");
      }
      if (parsed.protocol !== "ws:" && parsed.protocol !== "wss:") {
        throw new DOMException(
          "WebSocket Constructor: The url scheme must be ws or wss.",
          "SyntaxError");
      }
      const scope = __dialScope(); // SHIELD
      this._polled = !scope;
      if (this._polled) this.#ctx = __ws_request_context(); // SHIELD
      const requested = typeof protocols === "string"
        ? [protocols]
        : Array.from(protocols, String);
      for (const value of requested) {
        if (!/^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$/.test(value)) {
          throw new DOMException(
            `WebSocket Constructor: The subprotocol '${value}' is invalid.`,
            "SyntaxError");
        }
      }
      if (new Set(requested).size !== requested.length) {
        throw new DOMException(
          "WebSocket Constructor: The subprotocols must be unique.",
          "SyntaxError");
      }
      __sockets.set(this.#id, this); // SHIELD
      let connection; // SHIELD
      try { // SHIELD
        connection = __ws_connect(this.#id, scope, url, JSON.stringify(requested)); // SHIELD
      } catch (error) {
        __sockets.delete(this.#id); // SHIELD
        throw error; // SHIELD
      } // SHIELD
      __registerWaitUntil(connection);
      connection.then((protocol) => {
        if (this.readyState === WebSocket.READY_STATE_CLOSING) {
          if (this._pendingClose) {
            const [code, reason] = this._pendingClose;
            __ws_close(this.#id, code, reason); // SHIELD
          } // SHIELD
          if (this._polled) this._startPump();
          return;
        }
        if (this.readyState !== WebSocket.READY_STATE_CONNECTING) return;
        this.protocol = protocol;
        if (!this._polled) return; // SHIELD
        this.readyState = WebSocket.READY_STATE_OPEN;
        try {
          this.dispatchEvent(new Event("open"));
        } catch (error) {
          __reportListenerError(error); // SHIELD
        } // SHIELD
        this._startPump(); // SHIELD
      }, (error) => {
        __sockets.delete(this.#id); // SHIELD
        let message = String(error?.message || error); // SHIELD
        if (message.startsWith(__EGRESS_REFUSAL_MARKER)) // SHIELD
          message = message.slice(__EGRESS_REFUSAL_MARKER.length); // SHIELD
        this.dispatchEvent(new ErrorEvent("error", { message, error })); // SHIELD
        this._incomingClosed = true; // SHIELD
        this.readyState = WebSocket.READY_STATE_CLOSED;
        const closed = new CloseEvent("close", { code: 1006, reason: "", wasClean: false }); // SHIELD
        closed._trust(); // SHIELD
        this.dispatchEvent(closed); // SHIELD
      });
    }
  }
  _startPump() {
    if (this._pumping) return;
    this._pumping = true;
    this._pump().catch(() => {});
  }
  async _pump() {
    try {
      for (;;) {
        const frame = await __ws_next(this.#id); // SHIELD
        const tag = frame[0];
        const body = frame.subarray(1);
        try {
          if (tag === 0) {
            this._dispatchMessage(new TextDecoder().decode(body));
          } else if (tag === 1) {
            this._dispatchMessage(
              body.buffer.slice(body.byteOffset, body.byteOffset + body.byteLength),
            );
          } else if (tag === 2) {
            if (this.readyState === WebSocket.READY_STATE_CONNECTING) {
              this.protocol = new TextDecoder().decode(body);
              this.readyState = WebSocket.READY_STATE_OPEN;
              this.dispatchEvent(new Event("open"));
            }
          } else {
            const info = JSON.parse(new TextDecoder().decode(body));
            this._dispatchClose(info.code, info.reason, info.wasClean);
            return;
          }
        } catch (error) {
          __reportListenerError(error); // SHIELD
          if (tag !== 0 && tag !== 1 && tag !== 2) return; // SHIELD
        } // SHIELD
      } // SHIELD
    } finally { // SHIELD
      this._releaseRequest(); // SHIELD
    } // SHIELD
  } // SHIELD
  _releaseRequest() { // SHIELD
    const release = this._endedResolve; // SHIELD
    if (!release) return; // SHIELD
    this._endedResolve = null; // SHIELD
    release(); // SHIELD
  }
  _flushToPeer() {
    const peer = this._loopback;
    if (!peer) return;
    for (const frame of this._pending.splice(0)) {
      if (frame[0] === "send") {
        queueMicrotask(() => peer._dispatchMessage(frame[1]));
      } else if (frame[0] === "send-binary") {
        const data = frame[1];
        const bytes = data instanceof ArrayBuffer
          ? data
          : data.buffer.slice(data.byteOffset, data.byteOffset + data.byteLength);
        queueMicrotask(() => peer._dispatchMessage(bytes));
      } else {
        queueMicrotask(() => peer._dispatchClose(frame[1], frame[2], true));
      }
    }
  }
  get binaryType() { return this._binaryType; }
  set binaryType(value) {
    if (value === "blob" || value === "arraybuffer") this._binaryType = value;
  }
  accept() {
    if (this._handedOff) // SHIELD
      throw new TypeError(
        "Can't accept() WebSocket that was already used in a response."); // SHIELD
    if (this._hibernatable) // SHIELD
      throw new TypeError("Can't accept() WebSocket after enabling hibernation."); // SHIELD
    this.#ownedHere(); // SHIELD
    if (this.#boundTarget !== null) { // SHIELD
      const running = __dialScope(); // SHIELD
      if (this.#mintedScope !== "" && running !== this.#mintedScope) // SHIELD
        throw running ? __objectCtxError("WebSocket") : __ctxError("WebSocket"); // SHIELD
      if (this.#mintedCtx !== 0 && (running || __ws_request_context() !== this.#mintedCtx)) // SHIELD
        throw running ? __objectCtxError("WebSocket") : __ctxError("WebSocket"); // SHIELD
    } // SHIELD
    if (this._accepted) return; // SHIELD
    this._accepted = true;
    if (this.#ctx === 0 && this.#owner === "") { // SHIELD
      const running = __dialScope(); // SHIELD
      if (running) this.#owner = running; // SHIELD
      else this.#ctx = __ws_request_context(); // SHIELD
    } // SHIELD
    if (this._peer && this._peer._accepted && !this._loopback) {
      this._loopback = this._peer;
      this._peer._loopback = this;
      this._flushToPeer();
      this._peer._flushToPeer();
    }
    if (this._outbound && this.readyState === WebSocket.READY_STATE_CONNECTING) {
      if (this.#boundTarget !== null && !this._bound) { // SHIELD
        this._bound = true;
        const scope = __dialScope(); // SHIELD
        if (scope) { // SHIELD
          this._polled = false; // SHIELD
          __sockets.set(this.#id, this); // SHIELD
        } // SHIELD
        const bound = __ws_bind_target( // SHIELD
          this.#id, // SHIELD
          __jsonStringify(this.#boundTarget), // SHIELD
          scope, // SHIELD
        ); // SHIELD
        bound?.then?.(undefined, () => this._dispatchClose(1006, "", false)); // SHIELD
      }
      this.readyState = WebSocket.READY_STATE_OPEN;
      if (this._polled) this._startPump();
    }
  }
  send(data) {
    this.#ownedHere(); // SHIELD
    if (this._closeSent) // SHIELD
      throw new TypeError("Can't call WebSocket send() after close()."); // SHIELD
    if (this._handedOff || this.readyState === WebSocket.READY_STATE_CLOSED) // SHIELD
      return;
    if (this._outbound) {
      if (this.readyState === WebSocket.READY_STATE_CONNECTING)
        throw new TypeError(__WS_NOT_ACCEPTED); // SHIELD
    } else if (!this._accepted && !this._hibernatable) { // SHIELD
      throw new TypeError(__WS_NOT_ACCEPTED); // SHIELD
    } // SHIELD
    const bytes = __wsBytes(data); // SHIELD
    const text = bytes === null ? String(data) : null; // SHIELD
    if (this._loopback) {
      const peer = this._loopback;
      const message = bytes === null ? text : bytes.buffer; // SHIELD
      queueMicrotask(() => peer._dispatchMessage(message));
      return;
    }
    if (!this._outbound && this._accepted && !this.#target) { // SHIELD
      this._pending.push(bytes === null ? ["send", text] : ["send-binary", bytes]); // SHIELD
      return; // SHIELD
    } // SHIELD
    if (bytes === null) __ws_send(this.#id, text); // SHIELD
    else __ws_send_binary(this.#id, bytes); // SHIELD
  } // SHIELD
  close(code, reason) { // SHIELD
    const wanted = code === undefined ? 1005 : __wsCloseCode(code); // SHIELD
    let said = ""; // SHIELD
    if (reason !== undefined) { // SHIELD
      said = String(reason); // SHIELD
      said = said.toWellFormed ? said.toWellFormed() : said; // SHIELD
      if (new TextEncoder().encode(said).length > 123) // SHIELD
        throw new DOMException(
          "WebSocket close reason must not be longer than 123 bytes when " + // SHIELD
          "UTF-8 encoded.", // SHIELD
          "SyntaxError");
      if (code === undefined) // SHIELD
        throw new DOMException(
          "If you specify a WebSocket close reason, you must also specify a " + // SHIELD
          "code.", // SHIELD
          "InvalidAccessError");
    }
    this.#ownedHere(); // SHIELD
    __ws_check_owner(this.#id); // SHIELD
    if (this._closeSent || this._handedOff) return; // SHIELD
    if (this._outbound) {
      if (this.readyState === WebSocket.READY_STATE_CLOSED) return;
      const connecting = this.readyState === WebSocket.READY_STATE_CONNECTING;
      if (connecting && !this._dialed) throw new TypeError(__WS_NOT_ACCEPTED); // SHIELD
      this._closeSent = true; // SHIELD
      this.readyState = WebSocket.READY_STATE_CLOSING;
      if (connecting) { // SHIELD
        this._pendingClose = [wanted, said]; // SHIELD
        return; // SHIELD
      } // SHIELD
      __ws_close(this.#id, wanted, said); // SHIELD
      return; // SHIELD
    } // SHIELD
    if (!this._accepted && !this._hibernatable) // SHIELD
      throw new TypeError(__WS_NOT_ACCEPTED); // SHIELD
    this._closeSent = true; // SHIELD
    this.readyState = this._incomingClosed // SHIELD
      ? WebSocket.READY_STATE_CLOSED // SHIELD
      : WebSocket.READY_STATE_CLOSING; // SHIELD
    if (this._loopback) {
      const peer = this._loopback;
      queueMicrotask(() => peer._dispatchClose(wanted, said, true)); // SHIELD
      return;
    }
    if (this._accepted && !this.#target) { // SHIELD
      this._pending.push(["close", wanted, said]); // SHIELD
      return; // SHIELD
    } // SHIELD
    __ws_close(this.#id, wanted, said); // SHIELD
  }
  _flushPending() {
    const pending = this._pending.splice(0);
    for (const frame of pending) {
      if (frame[0] === "send") __ws_send(this.#id, frame[1]); // SHIELD
      else if (frame[0] === "send-binary") {
        const data = frame[1];
        const bytes = data instanceof ArrayBuffer
          ? new Uint8Array(data)
          : new Uint8Array(data.buffer, data.byteOffset, data.byteLength);
        __ws_send_binary(this.#id, bytes); // SHIELD
      } // SHIELD
      else __ws_close(this.#id, frame[1], frame[2]); // SHIELD
    }
  }
  serializeAttachment(value) {
    this.#ownedHere(); // SHIELD
    const bytes = __sc_encode(value); // SHIELD
    __ws_attachment_set(this.#id, bytes); // SHIELD
    this._attachmentBytes = bytes; // SHIELD
  } // SHIELD
  deserializeAttachment() { // SHIELD
    return this._attachmentBytes === null // SHIELD
      ? null // SHIELD
      : __sc_decode(this._attachmentBytes); // SHIELD
  }
  _dispatchMessage(data) {
    if (this._binaryType === "blob" && data instanceof ArrayBuffer) {
      data = new Blob([data]);
    }
    const event = new MessageEvent("message", { data });
    event._trust();
    this.dispatchEvent(event);
  }
  _dispatchClose(code, reason, wasClean) {
    if (this.readyState === WebSocket.READY_STATE_CLOSED) return;
    this.readyState = WebSocket.READY_STATE_CLOSED;
    this._incomingClosed = true; // SHIELD
    __sockets.delete(this.#id); // SHIELD
    try { // SHIELD
      if (!wasClean) {
        this.dispatchEvent(new ErrorEvent("error", {
          message: reason
            ? `WebSocket closed abnormally: ${reason}`
            : "WebSocket closed abnormally",
        }));
      }
      const event = new CloseEvent("close", { code, reason, wasClean });
      event._trust();
      this.dispatchEvent(event);
    } finally {
      this._releaseRequest(); // SHIELD
      if (this._loopback && !this._closeSent) { // SHIELD
        this._closeSent = true; // SHIELD
        const peer = this._loopback;
        queueMicrotask(() => peer._dispatchClose(code, reason, true));
      }
    }
  }
};
for (const type of ["open", "message", "close", "error"]) { // SHIELD
  Object.defineProperty(__WebSocket.prototype, "on" + type, { // SHIELD
    configurable: true,
    enumerable: true,
    get() {
      if (!__isSocket(this)) throw new TypeError("Illegal invocation"); // SHIELD
      return __getEventHandler(this, type); // SHIELD
    },
    set(value) {
      if (!__isSocket(this)) throw new TypeError("Illegal invocation"); // SHIELD
      __setEventHandler(this, type, value); // SHIELD
    }, // SHIELD
  }); // SHIELD
} // SHIELD
const __mintSocket = (id, target) => { // SHIELD
  __minted = { id, target }; // SHIELD
  return new __WebSocket(); // SHIELD
};
const __makeSocket = __cellobjects.__makeSocket = (id) => __mintSocket(id, null); // SHIELD
const __boundSocket = (target) => // SHIELD
  __mintSocket(undefined, __target(target.id, target.scope, target.tunnel)); // SHIELD
const __socketFromRow = __cellobjects.__socketFromRow = (row, scope) => { // SHIELD
  let ws = __sockets.get(row.id); // SHIELD
  if (!ws) {
    ws = __makeSocket(row.id);
    __setSocketScope(ws, scope); // SHIELD
    if (row.closeSent) { // SHIELD
      ws._closeSent = true; // SHIELD
      ws.readyState = WebSocket.READY_STATE_CLOSING; // SHIELD
    } // SHIELD
    __sockets.set(row.id, ws); // SHIELD
  }
  ws._tags = row.tags || [];
  ws._hibernatable = true;
  if (row.attachment != null) {
    const bytes = new Uint8Array(row.attachment); // SHIELD
    try { // SHIELD
      __sc_decode(bytes); // SHIELD
      ws._attachmentBytes = bytes; // SHIELD
    } catch { // SHIELD
      ws._attachmentBytes = null; // SHIELD
    } // SHIELD
  } // SHIELD
  return ws; // SHIELD
}; // SHIELD
const __socketsOf = (scope, tag) => { // SHIELD
  const rows = __jsonParse(__ws_list(scope, tag)); // SHIELD
  const sockets = []; // SHIELD
  for (let i = 0; i < rows.length; i++) sockets[i] = __socketFromRow(rows[i], scope); // SHIELD
  return sockets; // SHIELD
}; // SHIELD
const __socketForEvent = (scope, wsId) => { // SHIELD
  const known = __sockets.get(wsId); // SHIELD
  if (known) return known; // SHIELD
  for (const ws of __socketsOf(scope)) if (__socketId(ws) === wsId) return ws; // SHIELD
  return __wsStub(wsId); // SHIELD
};
globalThis.WebSocketRequestResponsePair =
  class WebSocketRequestResponsePair {
    #request;
    #response;
    constructor(request, response) {
      this.#request = String(request);
      this.#response = String(response);
    }
    get request() { return this.#request; }
    get response() { return this.#response; }
  };
globalThis.WebSocketPair = function WebSocketPair() {
  const id = __ws_alloc();
  const client = __makeSocket(id);
  const server = __makeSocket(id);
  client._peer = server;
  server._peer = client;
  const pair = {}; // SHIELD
  Object.defineProperties(pair, { // SHIELD
    0: { value: client, enumerable: true }, // SHIELD
    1: { value: server, enumerable: true }, // SHIELD
    [Symbol.iterator]: { // SHIELD
      value() { // SHIELD
        return [client, server][Symbol.iterator]();
      },
    },
  });
  return pair;
};
const __NativeDate = Date;
let __ioTimestamp = 0;
const __CloudflareDate = function Date(...args) {
  if (new.target) {
    return Reflect.construct(
      __NativeDate,
      args.length === 0 ? [__ioTimestamp] : args,
      new.target,
    );
  }
  return new __NativeDate(__ioTimestamp).toString();
};
Object.defineProperties(__CloudflareDate, {
  length: { value: 7 },
  prototype: { value: __NativeDate.prototype },
  now: {
    value: () => __ioTimestamp,
    writable: true,
    configurable: true,
  },
  parse: {
    value: __NativeDate.parse,
    writable: true,
    configurable: true,
  },
  UTC: {
    value: __NativeDate.UTC,
    writable: true,
    configurable: true,
  },
});
Object.defineProperty(__NativeDate.prototype, "constructor", {
  value: __CloudflareDate,
  writable: true,
  configurable: true,
});
globalThis.Date = __CloudflareDate;
globalThis.performance = {
  now: () => __ioTimestamp,
  timeOrigin: 0,
  mark() {},
  measure() {},
};
__cellobjects.__advanceIoTime = (timestamp) => {
  __ioTimestamp = timestamp;
};
globalThis.self = globalThis;
if (!globalThis.navigator) globalThis.navigator = {
  userAgent: "Cloudflare-Workers", hardwareConcurrency: 1,
  language: "en", languages: ["en"],
};
if (!globalThis.queueMicrotask)
  globalThis.queueMicrotask = (f) => Promise.resolve().then(f);
if (!globalThis.scheduler)
  globalThis.scheduler = {
    wait: (ms) => new Promise((resolve) => setTimeout(resolve, Number(ms) || 0)),
  };
if (!globalThis.structuredClone) {
  const hostBrand = Symbol("Cells.structuredCloneHost");
  const deserializers = {
    Blob: (data) => new Blob([data.bytes], { type: data.mimeType }),
    File: (data) => new File([data.bytes], data.name, {
      type: data.mimeType,
      lastModified: data.lastModified,
    }),
    CryptoKey: (data) => new CryptoKey(
      data.keyType, data.algorithm, data.extractable, data.usages, data.material),
    DOMException: (data) => {
      const exception = new DOMException(data.message, data.name);
      if (data.stack !== undefined)
        Object.defineProperty(exception, "stack", {
          value: data.stack, configurable: true, writable: true,
        });
      return exception;
    },
  };
  const defineHostType = (prototype, serialize) => {
    if (!Object.prototype.hasOwnProperty.call(prototype, hostBrand))
      Object.defineProperty(prototype, hostBrand, { value: serialize });
  };
  const defineUnsupportedType = (constructor) => {
    if (typeof constructor === "function")
      defineHostType(constructor.prototype, null);
  };

  defineHostType(Blob.prototype, function() {
    return {
      type: "Blob", bytes: this._bytes,
      mimeType: this.type,
    };
  });
  defineHostType(File.prototype, function() {
    return {
      type: "File", bytes: this._bytes,
      mimeType: this.type, name: this.name,
      lastModified: this.lastModified,
    };
  });
  defineHostType(DOMException.prototype, function() {
    return {
      type: "DOMException", message: this.message,
      name: this.name, stack: this.stack,
    };
  });

  globalThis.structuredClone = function(value, options) {
    if (arguments.length < 1)
      throw new TypeError(
        "Failed to execute 'structuredClone': 1 argument required");
    const transfer = options?.transfer === undefined
      ? [] : Array.from(options.transfer);
    const seen = new Set();
    for (let index = 0; index < transfer.length; index++) {
      const item = transfer[index];
      if (!(item instanceof ArrayBuffer))
        throw new DOMException(
          `Value at index ${index} is not transferable`, "DataCloneError");
      if (item.detached)
        throw new DOMException(
          `ArrayBuffer at index ${index} is already detached`,
          "DataCloneError");
      if (seen.has(item))
        throw new DOMException(
          `ArrayBuffer at index ${index} is a duplicate`, "DataCloneError");
      seen.add(item);
    }

    if (typeof CryptoKey === "function")
      defineHostType(CryptoKey.prototype, function() {
        return {
          type: "CryptoKey", keyType: this.type,
          algorithm: this.algorithm, extractable: this.extractable,
          usages: this.usages, material: this.__cellobjectsMaterial,
        };
      });
    for (const constructor of [
      URL, URLSearchParams, Headers, FormData, Request, Response,
      typeof MessagePort === "function" ? MessagePort : undefined,
    ]) defineUnsupportedType(constructor);

    let result;
    try {
      result = __structured_clone(value, hostBrand, deserializers);
    } catch (error) {
      if (error instanceof TypeError)
        throw new DOMException(error.message, "DataCloneError");
      throw error;
    }
    for (const item of transfer) item.transfer();
    return result;
  };
}
const __zlibSync = (mode, data, options) => // SHIELD
  Buffer.from(__zlib(mode, Buffer.from(data), options?.maxOutputLength)); // SHIELD
__cellobjects.__zlibModule = {
  constants: {
    Z_NO_FLUSH: 0,
    Z_PARTIAL_FLUSH: 1,
    Z_SYNC_FLUSH: 2,
    Z_FULL_FLUSH: 3,
    Z_FINISH: 4,
    Z_BLOCK: 5,
  },
  gzipSync: (data, _options) => __zlibSync("gzip", data),
  gunzipSync: (data, options) => __zlibSync("gunzip", data, options), // SHIELD
  deflateSync: (data, _options) => __zlibSync("deflate", data),
  inflateSync: (data, options) => __zlibSync("inflate", data, options), // SHIELD
  deflateRawSync: (data, _options) => __zlibSync("deflateRaw", data),
  inflateRawSync: (data, options) => __zlibSync("inflateRaw", data, options), // SHIELD
};
if (!globalThis.process) globalThis.process = {
  env: {}, platform: "linux", arch: "x64", version: "v20.0.0",
  versions: { node: "20.0.0" }, cwd: () => "/",
  title: "workerd", argv: ["workerd"], argv0: "workerd", execArgv: [],
  execPath: "", pid: 1, ppid: 0, exitCode: undefined,
  allowedNodeEnvironmentFlags: new Set(),
  release: { name: "node", lts: true, sourceUrl: "", headersUrl: "" },
  channel: null, connected: false, debugPort: 0, domain: null,
  noDeprecation: false, traceDeprecation: false, throwDeprecation: false,
  sourceMapsEnabled: false, moduleLoadList: [],
  stdin: { fd: 0, isTTY: false },
  stdout: { fd: 1, isTTY: false, write: (s) => { __log(String(s)); return true; } },
  stderr: { fd: 2, isTTY: false, write: (s) => { __log(String(s)); return true; } },
  nextTick: (f, ...a) => queueMicrotask(() => f(...a)),
  on() {}, once() {}, off() {}, emit() {}, hrtime: () => [0, 0],
  emitWarning() {},
  ref() {}, unref() {}, uptime: () => 0,
  constrainedMemory: () => 0, availableMemory: () => 0,
  memoryUsage: () => ({
    rss: 0, heapTotal: 0, heapUsed: 0, external: 0, arrayBuffers: 0,
  }),
};
globalThis.process.exit = (code = 0) => {
  const actorScope = __currentActorScope();
  if (actorScope) {
    const instance = __cell.instances[actorScope];
    if (instance?.__cellobjectsState)
      instance.__cellobjectsState._reset( // SHIELD
        `The Node.js process.exit(${Number(code) || 0}) API was called.`, // SHIELD
        "__CELLOBJECTS_PROCESS_EXIT__:"); // SHIELD
  }
  __process_exit(Number(code) || 0, actorScope);
};
globalThis.process.getBuiltinModule =
  (id) => __builtin_module(String(id));
if (!globalThis.global) globalThis.global = globalThis;
const __registerWaitUntil = __cellobjects.__registerWaitUntil = (promise) => {
  const tracked = Promise.resolve(promise).catch((error) => {
    console.error("waitUntil rejected", error);
  });
  __wait_until(tracked);
};
const __entrypointContext = (props = {}) => ({ // SHIELD
  waitUntil: __registerWaitUntil,
  passThroughOnException() {},
  abort: __ctxAbortCurrent,
  props,
  get exports() { return __ctxExports(); },
});
const __beginEvent = __cellobjects.__beginEvent = (props = {}) => { // SHIELD
  __rpcSignalRefresh();
  __event_begin();
  return __entrypointContext(props);
};
const __endEvent = __cellobjects.__endEvent = () => __event_end();
const __fsPath = (value) => {
  if (value instanceof URL) {
    if (value.protocol !== "file:") {
      const error = new TypeError('The URL must be of scheme file');
      error.code = "ERR_INVALID_URL_SCHEME";
      throw error;
    }
    value = decodeURIComponent(value.pathname);
  } else if (globalThis.Buffer?.isBuffer(value)) {
    value = value.toString();
  } else if (typeof value !== "string") {
    const error = new TypeError(
      'The "path" argument must be of type string or an instance of Buffer or URL',
    );
    error.code = "ERR_INVALID_ARG_TYPE";
    throw error;
  }
  if (value.includes("\0")) {
    const error = new TypeError('The argument "path" must not contain null bytes');
    error.code = "ERR_INVALID_ARG_VALUE";
    throw error;
  }
  const absolute = value.startsWith("/") ? value : process.cwd() + "/" + value;
  const parts = [];
  for (const part of absolute.split("/")) {
    if (!part || part === ".") continue;
    if (part === "..") parts.pop();
    else parts.push(part);
  }
  return "/" + parts.join("/");
};
const __fsError = (code, syscall, path) => {
  const e = new Error(`${code}: ${syscall} '${path}'`);
  e.errno = { EPERM: -1, ENOENT: -2, EEXIST: -17, ENOTDIR: -20 }[code];
  e.code = code;
  e.syscall = syscall;
  e.path = path;
  return e;
};
const __enoent = (path = "") => { throw __fsError("ENOENT", "open", path); };
const __fsStatsBadge = Symbol("fs.Stats");
class __FsStats {
  constructor(badge, kind, size, bigint) {
    if (badge !== __fsStatsBadge) throw new TypeError("Illegal constructor");
    const file = kind === 3;
    this.dev = 0;
    this.ino = 0;
    this.mode = (file ? 0o100000 : 0o40000) | 0o444 | (kind === 2 ? 0o222 : 0);
    this.nlink = 1;
    this.uid = 0;
    this.gid = 0;
    this.rdev = 0;
    this.size = size;
    this.blksize = 0;
    this.blocks = 0;
    this.atimeMs = this.mtimeMs = this.ctimeMs = this.birthtimeMs = 0;
    this.atime = new Date(0);
    this.mtime = new Date(0);
    this.ctime = new Date(0);
    this.birthtime = new Date(0);
    Object.defineProperty(this, "__kind", { value: file ? "file" : "directory" });
    if (bigint) {
      for (const name of [
        "dev", "ino", "mode", "nlink", "uid", "gid", "rdev", "size",
        "blksize", "blocks", "atimeMs", "mtimeMs", "ctimeMs", "birthtimeMs",
      ]) this[name] = BigInt(this[name]);
      this.atimeNs = 0n;
      this.mtimeNs = 0n;
      this.ctimeNs = 0n;
      this.birthtimeNs = 0n;
    }
  }
  isFile() { return this.__kind === "file"; }
  isDirectory() { return this.__kind === "directory"; }
  isBlockDevice() { return false; }
  isCharacterDevice() { return false; }
  isSymbolicLink() { return false; }
  isFIFO() { return false; }
  isSocket() { return false; }
}
const __fsOptions = (options, names) => {
  if (options === undefined) return {};
  if (options === null || typeof options !== "object") {
    const error = new TypeError('The "options" argument must be of type object');
    error.code = "ERR_INVALID_ARG_TYPE";
    throw error;
  }
  for (const name of names) {
    if (options[name] !== undefined && typeof options[name] !== "boolean") {
      const error = new TypeError(`The "options.${name}" property must be of type boolean`);
      error.code = "ERR_INVALID_ARG_TYPE";
      throw error;
    }
  }
  return options;
};
const __fsMkdirSync = (value, options = {}) => {
  const path = __fsPath(value);
  if (typeof options === "number") options = { mode: options };
  options = __fsOptions(options, ["recursive"]);
  const result = __vfs_mkdir(path, options.recursive === true);
  if (result && !result.startsWith("/")) throw __fsError(result, "mkdir", path);
  return result || undefined;
};
const __fsStatSync = (value, options, syscall = "stat") => {
  const path = __fsPath(value);
  options = __fsOptions(options, ["bigint", "throwIfNoEntry"]);
  const [kind, size] = __vfs_stat(path);
  if (!kind) {
    if (options.throwIfNoEntry === false) return undefined;
    throw __fsError("ENOENT", syscall, path);
  }
  return new __FsStats(__fsStatsBadge, kind, size, options.bigint === true);
};
const __fsLstatSync = (value, options) => __fsStatSync(value, options, "lstat");
const __fsRealpathSync = (value) => {
  const path = __fsPath(value);
  if (!__vfs_stat(path)[0]) throw __fsError("ENOENT", "realpath", path);
  return path;
};
const __fsExistsSync = (value) => {
  try { return __vfs_stat(__fsPath(value))[0] !== 0; }
  catch { return false; }
};
const __fsReadFileSync = (value, options) => {
  const path = __fsPath(value);
  const encoding = typeof options === "string" ? options : options?.encoding;
  const bytes = __vfs_read_file(path);
  if (bytes === undefined) {
    if (__vfs_stat(path)[0]) throw __fsError("EISDIR", "read", path);
    throw __fsError("ENOENT", "open", path);
  }
  const buffer = Buffer.from(bytes);
  return encoding ? buffer.toString(encoding) : buffer;
};
const __fsConstants = Object.freeze({ F_OK: 0, X_OK: 1, W_OK: 2, R_OK: 4 });
const __fsMode = (mode) => {
  if (mode === undefined) return __fsConstants.F_OK;
  if (typeof mode !== "number") {
    const error = new TypeError('The "mode" argument must be of type number');
    error.code = "ERR_INVALID_ARG_TYPE";
    throw error;
  }
  if (!Number.isInteger(mode) || mode < 0 || mode > 7) {
    const error = new RangeError(
      `The value of "mode" is out of range. It must be >= 0 && <= 7. Received ${mode}`,
    );
    error.code = "ERR_OUT_OF_RANGE";
    throw error;
  }
  return mode;
};
const __fsAccessSync = (value, mode) => {
  const path = __fsPath(value);
  mode = __fsMode(mode);
  const [kind] = __vfs_stat(path);
  const denied = mode & __fsConstants.X_OK
    || !kind
    || (mode & __fsConstants.W_OK && kind !== 2);
  if (denied) throw __fsError("ENOENT", "access", path);
};
const __fsDeliver = (validate, run, callback, deliver) => {
  validate();
  if (typeof callback !== "function") {
    const error = new TypeError('The "cb" argument must be of type function');
    error.code = "ERR_INVALID_ARG_TYPE";
    throw error;
  }
  let result;
  try {
    result = run();
  } catch (error) {
    queueMicrotask(() => callback(error));
    return;
  }
  queueMicrotask(() => deliver(result));
};
const __fsCallback = (validate, run, callback) =>
  __fsDeliver(validate, run, callback, (result) => callback(null, result));
const __fsErrorOnlyCallback = (validate, run, callback) =>
  __fsDeliver(validate, run, callback, () => callback(null));
const __fsCallbackArgs = (options, callback) =>
  typeof options === "function" ? [undefined, options] : [options, callback];
const __fsAccess = (value, mode, callback) => {
  [mode, callback] = __fsCallbackArgs(mode, callback);
  __fsErrorOnlyCallback(
    () => { __fsPath(value); __fsMode(mode); },
    () => __fsAccessSync(value, mode),
    callback,
  );
};
const __fsStat = (value, options, callback) => {
  [options, callback] = __fsCallbackArgs(options, callback);
  __fsCallback(
    () => { __fsPath(value); __fsOptions(options, ["bigint", "throwIfNoEntry"]); },
    () => __fsStatSync(value, options),
    callback,
  );
};
const __fsLstat = (value, options, callback) => {
  [options, callback] = __fsCallbackArgs(options, callback);
  __fsCallback(
    () => { __fsPath(value); __fsOptions(options, ["bigint", "throwIfNoEntry"]); },
    () => __fsLstatSync(value, options),
    callback,
  );
};
const __fsRealpath = (value, options, callback) => {
  [options, callback] = __fsCallbackArgs(options, callback);
  __fsCallback(
    () => __fsPath(value),
    () => __fsRealpathSync(value),
    callback,
  );
};
const __fsReadFile = (value, options, callback) => {
  [options, callback] = __fsCallbackArgs(options, callback);
  __fsCallback(
    () => __fsPath(value),
    () => __fsReadFileSync(value, options),
    callback,
  );
};
const __fsMkdir = (value, options, callback) => {
  [options, callback] = __fsCallbackArgs(options, callback);
  __fsCallback(
    () => {
      __fsPath(value);
      if (typeof options !== "number") __fsOptions(options, ["recursive"]);
    },
    () => __fsMkdirSync(value, options),
    callback,
  );
};
const __fsPromisesSurface = {
  async access(...args) { return __fsAccessSync(...args); },
  async mkdir(...args) { return __fsMkdirSync(...args); },
  async stat(...args) { return __fsStatSync(...args); },
  async lstat(...args) { return __fsLstatSync(...args); },
  async realpath(...args) { return __fsRealpathSync(...args); },
  async readFile(...args) { return __fsReadFileSync(...args); },
};
const __fsNamespaceProxy = (surface, path, names, enoentNames = []) => {
  const namespaceNames = new Set([...Reflect.ownKeys(surface), ...names]);
  const enoentNameSet = new Set(enoentNames);
  return new Proxy(surface, {
    get: (target, p) => {
      if (Reflect.has(target, p)) return Reflect.get(target, p);
      if (enoentNameSet.has(p)) return __enoent;
      if (typeof p !== "string") return undefined;
      return __nodeStubFor(path + "." + p);
    },
    ownKeys: () => [...namespaceNames],
    set: (target, p, value) => Reflect.set(target, p, value),
    getOwnPropertyDescriptor: (target, p) =>
      Reflect.getOwnPropertyDescriptor(target, p) ??
        (namespaceNames.has(p)
          ? { configurable: true, enumerable: true }
          : undefined),
  });
};
const __fsPromises = __cellobjects.__fsPromises = __fsNamespaceProxy(
  __fsPromisesSurface,
  "node:fs/promises",
  [
    "appendFile", "chmod", "chown", "copyFile", "cp", "lchmod", "lchown",
    "link", "lutimes", "mkdtemp", "open", "opendir", "readdir", "readlink",
    "rename", "rm", "rmdir", "statfs", "symlink", "truncate", "unlink",
    "utimes", "watch", "writeFile",
  ],
);
const __fsSurface = {
  Stats: __FsStats,
  constants: __fsConstants,
  promises: __fsPromises,
  accessSync: __fsAccessSync,
  access: __fsAccess,
  existsSync: __fsExistsSync,
  mkdirSync: __fsMkdirSync,
  statSync: __fsStatSync,
  lstatSync: __fsLstatSync,
  realpathSync: __fsRealpathSync,
  readFileSync: __fsReadFileSync,
  stat: __fsStat,
  lstat: __fsLstat,
  realpath: __fsRealpath,
  readFile: __fsReadFile,
  mkdir: __fsMkdir,
};
const __fsNamespaceNames = [
  "Dir", "Dirent", "ReadStream", "WriteStream", "_toUnixTimestamp",
  "appendFile", "appendFileSync", "chmod", "chmodSync", "chown", "chownSync",
  "close", "closeSync", "copyFile", "copyFileSync", "cp", "cpSync",
  "createReadStream", "createWriteStream", "exists", "fchmod", "fchmodSync",
  "fchown", "fchownSync", "fdatasync", "fdatasyncSync", "fstat", "fstatSync",
  "fsync", "fsyncSync", "ftruncate", "ftruncateSync", "futimes", "futimesSync",
  "lchmod", "lchmodSync", "lchown", "lchownSync", "link", "linkSync",
  "lutimes", "lutimesSync", "mkdtemp", "mkdtempSync", "open", "openSync",
  "opendir", "opendirSync", "read", "readSync", "readdir", "readdirSync",
  "readlink", "readlinkSync", "readv", "readvSync", "rename", "renameSync",
  "rm", "rmSync", "rmdir", "rmdirSync", "statfs", "statfsSync", "symlink",
  "symlinkSync", "truncate", "truncateSync", "unlink", "unlinkSync",
  "unwatchFile", "utimes", "utimesSync", "watch", "watchFile", "write",
  "writeFile", "writeFileSync", "writeSync", "writev", "writevSync",
];
__cellobjects.__fs = __fsNamespaceProxy(
  __fsSurface,
  "node:fs",
  __fsNamespaceNames,
  ["readdirSync", "readlinkSync"],
);
const __bridgeResponseStream = (body, requestControllers) => {
  const streamId = __response_stream_create();
  const pump = (async () => {
    const reader = body.getReader();
    const consumerClosed = __response_stream_closed(streamId)
      .then((status) => status === "cancelled"
        ? { consumerClosed: true }
        : new Promise(() => {}));
    const cancelProducer = async () => {
      const reason = new Error("The client has disconnected");
      for (const controller of requestControllers || []) {
        if (!controller.signal.aborted) controller.abort(reason);
      }
      try {
        await reader.cancel(reason);
      } catch {}
      await __response_stream_close(streamId, "");
    };
    try {
      for (;;) {
        const result = await Promise.race([
          reader.read().then((read) => ({ read })),
          consumerClosed,
        ]);
        if (result.consumerClosed) {
          await cancelProducer();
          return;
        }
        if (result.read.done) {
          await __response_stream_close(streamId, "");
          return;
        }
        const bytes = __bodyBytes(result.read.value);
        for (let offset = 0; offset < bytes.byteLength; offset += 64 * 1024) {
          await __response_stream_write(
            streamId,
            bytes.subarray(offset, offset + 64 * 1024),
          );
        }
      }
    } catch (error) {
      if (String(error).includes("response stream consumer canceled")) {
        await cancelProducer();
        return;
      }
      await __response_stream_close(streamId, String(error));
    }
  })();
  __registerWaitUntil(pump);
  return streamId;
};
__cellobjects.__readResponse = (r) => {
  if (!__isResponse(r)) { // SHIELD
    return {
      status: 200,
      bodyBytes: new TextEncoder().encode(String(r)),
      bodyStreamId: 0,
      headersJson: "[]",
      wsTargetJson: "null",
      workerSocketId: 0,
    };
  }
  if (r.type === "error" || r.status === 0)
    return { error: __ERROR_RESPONSE_MESSAGE };
  let workerSocketId = 0;
  const wsTarget = __responseTarget(r) || // SHIELD
    (__isSocket(r.webSocket) ? __socketTarget(r.webSocket) : null) || null; // SHIELD
  if (r.status === 101 && r.webSocket && wsTarget === null) {
    const server = r.webSocket._peer;
    if (__isSocket(server) && server._accepted) { // SHIELD
      workerSocketId = __socketId(server); // SHIELD
      __ws_prepare_worker_handoff(workerSocketId);
      __setSocketTarget(server, __target(workerSocketId, "")); // SHIELD
      server._polled = true;
      __sockets.set(workerSocketId, server);
      __registerWaitUntil(new Promise((resolve) => { server._endedResolve = resolve; })); // SHIELD
      server._startPump();
      server._flushPending();
    }
  }
  if (r.status === 101 && __isSocket(r.webSocket)) r.webSocket._handedOff = true; // SHIELD
  const bodyStreamId = r._bodyBytes === null
    ? typeof r.body?.__cellobjectsStreamId === "number" &&
        !r.__cellobjectsRequestControllers
      ? r.body.__cellobjectsStreamId
      : __bridgeResponseStream(
        r.body,
        r.__cellobjectsRequestControllers,
      )
    : 0;
  if (bodyStreamId) {
    return {
      status: r.status,
      bodyBytes: new Uint8Array(),
      bodyStreamId,
      headersJson: JSON.stringify(Array.from(r.headers)),
      wsTargetJson: __jsonStringify(wsTarget), // SHIELD
      workerSocketId,
    };
  }
  const bytes = r._bodyBytes;
  return {
    status: r.status,
    bodyBytes: bytes instanceof Uint8Array ? bytes : new Uint8Array(bytes),
    bodyStreamId: 0,
    headersJson: JSON.stringify(Array.from(r.headers)),
    wsTargetJson: __jsonStringify(wsTarget), // SHIELD
    workerSocketId,
  };
};
