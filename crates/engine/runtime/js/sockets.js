// Lines that end in "SHIELD" are new or changed by Reactive Technologies LLC,
// Copyright 2026. What is new in them is under the PolyForm Shield License 1.0.0
// only: see LICENSE at the top of the repository. The other lines stay under the
// licenses that NOTICE and THIRD-PARTY-NOTICES.txt name.

(function () {
  const {
    FinalizationRegistry, Promise, ReadableStream, URL, WeakRef, WritableStream, // SHIELD
  } = globalThis; // SHIELD
  const { defineProperty } = Object; // SHIELD
  const { apply } = Reflect; // SHIELD

  const unsupported = () => new TypeError( // SHIELD
    "Specified address is empty string, contains unsupported " +
      "characters or is too long.");

  const parseAddress = (address) => {
    let hostname, port, remoteAddress; // SHIELD
    if (typeof address === "string") {
      if (address.length > 255) throw unsupported(); // SHIELD
      let url;
      try {
        url = new URL("fake://" + address);
      } catch {
        throw new TypeError("Specified address could not be parsed.");
      }
      if (!url.hostname) {
        throw new TypeError("Specified address is missing hostname.");
      }
      if (!url.port) {
        throw new TypeError("Specified address is missing port.");
      }
      hostname = url.hostname;
      port = Number(url.port);
      remoteAddress = address; // SHIELD
    } else {
      hostname = String(address?.hostname ?? "");
      if (!hostname) {
        throw new TypeError("Specified address is missing hostname.");
      }
      const given = address.port; // SHIELD
      if (given === undefined || given === null) { // SHIELD
        throw new TypeError("Specified address is missing port.");
      }
      port = Number(given); // SHIELD
      if (!Number.isInteger(port) || port < 0 || port > 65535) { // SHIELD
        throw new TypeError(
          "Specified address has a port outside 0 to 65535: " + String(given)); // SHIELD
      } // SHIELD
      remoteAddress = hostname + ":" + port; // SHIELD
    } // SHIELD
    if (remoteAddress.length > 255 || // SHIELD
        !/^[a-zA-Z0-9.\-_[\]:]+$/.test(remoteAddress)) { // SHIELD
      throw unsupported(); // SHIELD
    } // SHIELD
    return { hostname, port, remoteAddress }; // SHIELD
  }; // SHIELD

  const parseOptions = (options) => { // SHIELD
    const secureTransport = options?.secureTransport ?? "off"; // SHIELD
    if (secureTransport !== "off" && secureTransport !== "on" && // SHIELD
        secureTransport !== "starttls") { // SHIELD
      throw new TypeError(
        "Unsupported value in secureTransport socket option: " +
          String(secureTransport)); // SHIELD
    } // SHIELD
    const protocol = options?.protocol ?? "tcp"; // SHIELD
    if (protocol !== "tcp") { // SHIELD
      throw new TypeError(
        "connect() opens TCP connections only: protocol " + String(protocol) + // SHIELD
          " is not supported"); // SHIELD
    } // SHIELD
    return { // SHIELD
      secureTransport,
      allowHalfOpen: !!options?.allowHalfOpen, // SHIELD
      highWaterMark: Number(options?.highWaterMark ?? Infinity), // SHIELD
    }; // SHIELD
  }; // SHIELD

  const deferred = () => { // SHIELD
    let resolve, reject;
    const promise = new Promise((yes, no) => { resolve = yes; reject = no; }); // SHIELD
    promise.catch(() => {}); // SHIELD
    return { promise, resolve, reject };
  };

  const asError = (reason) => { // SHIELD
    try { // SHIELD
      if (reason instanceof Error) return reason;
      if (reason !== undefined) return new Error(String(reason)); // SHIELD
    } catch {} // SHIELD
    return new Error("The socket was aborted."); // SHIELD
  }; // SHIELD

  const guard = (target, refused, methods) => { // SHIELD
    for (const [name, rejects] of methods) { // SHIELD
      const method = target[name]; // SHIELD
      const value = function (...args) { // SHIELD
        const error = refused(); // SHIELD
        if (error === undefined) return apply(method, this, args); // SHIELD
        if (rejects) return Promise.reject(error); // SHIELD
        throw error; // SHIELD
      }; // SHIELD
      defineProperty(target, name, { configurable: true, writable: true, value }); // SHIELD
    } // SHIELD
  }; // SHIELD

  const guardLock = (stream, refused, name, methods) => { // SHIELD
    let locked = stream._locked; // SHIELD
    let holder = null; // SHIELD
    defineProperty(stream, "_asksWho", { value: true }); // SHIELD
    defineProperty(stream, "_locked", { // SHIELD
      get: () => locked, // SHIELD
      set(value) { // SHIELD
        const error = refused(); // SHIELD
        if (error !== undefined) throw error; // SHIELD
        locked = value; // SHIELD
      }, // SHIELD
    }); // SHIELD
    defineProperty(stream, name, { // SHIELD
      get: () => holder, // SHIELD
      set(value) { // SHIELD
        if (value !== null) guard(value, refused, methods); // SHIELD
        holder = value; // SHIELD
      }, // SHIELD
    }); // SHIELD
  }; // SHIELD

  const guardReadable = (stream, refused) => { // SHIELD
    guardLock(stream, refused, "_reader", [["read", true], ["releaseLock", false]]); // SHIELD
    const { tee, values } = stream; // SHIELD
    defineProperty(stream, "tee", { // SHIELD
      value(...args) {
        const branches = apply(tee, stream, args); // SHIELD
        for (const branch of branches) guardReadable(branch, refused); // SHIELD
        return branches; // SHIELD
      }, // SHIELD
    }); // SHIELD
    guard(stream, refused, [["_cancel", true], ["pipeTo", true], ["pipeThrough", false]]); // SHIELD
    const iterate = (...args) => { // SHIELD
      const error = refused(); // SHIELD
      if (error !== undefined) throw error; // SHIELD
      const iterator = apply(values, stream, args); // SHIELD
      guard(iterator, refused, [["next", true], ["return", true], ["throw", true]]); // SHIELD
      return iterator;
    };
    for (const name of ["values", Symbol.asyncIterator]) { // SHIELD
      defineProperty(stream, name, { value: iterate }); // SHIELD
    } // SHIELD
  }; // SHIELD

  const unreachable = new FinalizationRegistry((number) => __tcp_let_go(number)); // SHIELD

  class Inner { // SHIELD
    #number; // SHIELD
    settings; // SHIELD
    readable; // SHIELD
    writable; // SHIELD
    opened = deferred(); // SHIELD
    closed = deferred(); // SHIELD
    upgraded = false; // SHIELD
    #opening = true; // SHIELD
    #dialed; // SHIELD
    #entries = []; // SHIELD
    #waiting = 0; // SHIELD
    #ending; // SHIELD
    #ended = false; // SHIELD
    #readDone = false; // SHIELD
    #reading; // SHIELD
    #readFailed = false; // SHIELD
    #failure; // SHIELD
    #over = false; // SHIELD
    #writerClosed = false; // SHIELD
    #socketClosed = false; // SHIELD
    #listens = false; // SHIELD
    #next; // SHIELD
    #previous; // SHIELD

    constructor(settings) { // SHIELD
      this.settings = settings; // SHIELD
      this.readable = new ReadableStream({
        __proto__: null,
        type: "bytes",
        pull: () => (this.#reading = this.#read()), // SHIELD
        cancel: () => this.#cancel(), // SHIELD
      }, { __proto__: null, highWaterMark: 0 }); // SHIELD
      const writable = new WritableStream( // SHIELD
        { __proto__: null, abort: (error) => this.#abort(error) }, // SHIELD
        { __proto__: null, highWaterMark: settings.highWaterMark }); // SHIELD
      this.writable = writable;
      const abort = writable._abort; // SHIELD
      const own = (name, descriptor) => defineProperty( // SHIELD
        writable, name, { configurable: false, ...descriptor }); // SHIELD
      own("_write", { value: (chunk) => this.#write(chunk) }); // SHIELD
      own("_close", { value: () => this.#closeWriter() }); // SHIELD
      own("_abort", { // SHIELD
        value: (reason) => { // SHIELD
          const error = this.#refused(); // SHIELD
          if (error !== undefined) return Promise.reject(error); // SHIELD
          return apply(abort, writable, [asError(reason)]); // SHIELD
        }, // SHIELD
      }); // SHIELD
      own("_queueSize", { get: () => this.#waiting, set() {} }); // SHIELD
      const refused = () => this.#refused(); // SHIELD
      guardLock(writable, refused, "_writer", [["releaseLock", false]]); // SHIELD
      guardReadable(this.readable, refused); // SHIELD
    } // SHIELD

    begin(number, answer) { // SHIELD
      this.#number = number; // SHIELD
      this.#dialed = this.#dial(answer); // SHIELD
      unreachable.register(this, number); // SHIELD
    } // SHIELD

    #refused(asks = false) { // SHIELD
      if (this.#next !== undefined) return this.#next.#refused(asks); // SHIELD
      if (this.#over) return undefined; // SHIELD
      const refusal = __tcp_refusal(this.#number, asks); // SHIELD
      if (refusal === undefined) return undefined; // SHIELD
      if (refusal[1] !== "") this.#abort(new Error(refusal[1])); // SHIELD
      return new Error(refusal[0]); // SHIELD
    } // SHIELD

    async #dial(answer) { // SHIELD
      try { // SHIELD
        const letGo = await answer; // SHIELD
        if (letGo !== "") throw new Error(letGo); // SHIELD
      } catch (error) {
        if (this.#over) return; // SHIELD
        this.#failure = error; // SHIELD
        this.closed.reject(error); // SHIELD
        this.opened.reject(error); // SHIELD
        this.#failReads(); // SHIELD
        this.#failWrites(); // SHIELD
        this.#finish(); // SHIELD
        return; // SHIELD
      } // SHIELD
      this.#opening = false; // SHIELD
      this.opened.resolve({ // SHIELD
        remoteAddress: this.settings.remoteAddress, // SHIELD
        localAddress: undefined, // SHIELD
      }); // SHIELD
    } // SHIELD

    #tell() { // SHIELD
      if (this.#over) return; // SHIELD
      while (this.#entries[0]?.answered) { // SHIELD
        const entry = this.#entries.shift(); // SHIELD
        this.#waiting -= entry.size; // SHIELD
        if (entry.failed) entry.reject(this.#failure); // SHIELD
        else entry.resolve(); // SHIELD
      } // SHIELD
      if (this.#ending === undefined) this.writable._updateBackpressure(); // SHIELD
      if (this.#entries.length > 0) return; // SHIELD
      if (this.#failure !== undefined) { // SHIELD
        this.writable._errorStream(this.#failure); // SHIELD
        this.closed.reject(this.#failure); // SHIELD
        if (this.#readFailed) this.#failReads(); // SHIELD
        if (this.#readDone) this.#finish(); // SHIELD
      } else if (this.#ended && this.#readDone) { // SHIELD
        this.closed.resolve(); // SHIELD
        this.#finish(); // SHIELD
      } // SHIELD
    } // SHIELD

    #fail(error) { // SHIELD
      if (this.#over) return; // SHIELD
      this.#failure ??= error; // SHIELD
      this.#tell(); // SHIELD
    } // SHIELD

    #letGo(answer) { // SHIELD
      if (typeof answer !== "string" || answer === "") return false; // SHIELD
      this.#abort(new Error(answer)); // SHIELD
      return true; // SHIELD
    } // SHIELD

    #finish() { // SHIELD
      this.#over = true; // SHIELD
      __tcp_abort(this.#number); // SHIELD
    } // SHIELD

    async #wait(size, answer, resolve, reject) { // SHIELD
      const entry = { size, resolve, reject, answered: false, failed: false }; // SHIELD
      this.#entries.push(entry); // SHIELD
      this.#waiting += size; // SHIELD
      let failure; // SHIELD
      try { // SHIELD
        if (this.#letGo(await answer)) return; // SHIELD
      } catch (error) {
        failure = error; // SHIELD
      } // SHIELD
      await this.#dialed; // SHIELD
      if (this.#over) return; // SHIELD
      entry.answered = true; // SHIELD
      if (size === 0 && this.#socketClosed && this.#failure === undefined) { // SHIELD
        failure = undefined; // SHIELD
      } // SHIELD
      if (failure === undefined) return this.#tell(); // SHIELD
      entry.failed = true; // SHIELD
      this.#fail(failure); // SHIELD
    } // SHIELD

    #write(chunk) { // SHIELD
      const refused = this.#refused(); // SHIELD
      if (refused !== undefined) return Promise.reject(refused); // SHIELD
      if (this.#failure !== undefined) return Promise.reject(this.#failure); // SHIELD
      if (this.#ending !== undefined) { // SHIELD
        return Promise.reject(new TypeError(
          "This WritableStream belongs to an object that is closing.")); // SHIELD
      } // SHIELD
      let sent; // SHIELD
      try { // SHIELD
        sent = __tcp_write(this.#number, chunk); // SHIELD
      } catch (error) {
        return Promise.reject(error);
      }
      if (typeof sent[1] === "string") { // SHIELD
        this.#abort(new Error(sent[1])); // SHIELD
        return Promise.reject(this.#failure); // SHIELD
      } // SHIELD
      if (sent[0] === 0) return Promise.resolve(); // SHIELD
      return new Promise((resolve, reject) => {
        this.#wait(sent[0], sent[1], resolve, reject); // SHIELD
        this.writable._updateBackpressure(); // SHIELD
      }); // SHIELD
    } // SHIELD

    #stopWriting(answer) { // SHIELD
      this.#noteEnding(); // SHIELD
      this.#wait(0, answer, () => this.#closeWritable(), () => {}); // SHIELD
    } // SHIELD

    #noteEnding() { // SHIELD
      this.#ending = deferred(); // SHIELD
      this.writable._closeRequest = this.#ending; // SHIELD
      this.writable._writer?._resolveReady(); // SHIELD
    } // SHIELD

    #closeWritable() { // SHIELD
      this.#ended = true; // SHIELD
      const { writable } = this; // SHIELD
      writable._closeRequest = null; // SHIELD
      writable._inFlightClose = this.#ending; // SHIELD
      writable._finishClose(); // SHIELD
    } // SHIELD

    #end() { // SHIELD
      if (this.#ending !== undefined || this.#failure !== undefined) return; // SHIELD
      let answer; // SHIELD
      try { // SHIELD
        answer = __tcp_end(this.#number); // SHIELD
      } catch (error) {
        return this.#abort(error); // SHIELD
      } // SHIELD
      if (typeof answer === "string") return this.#abort(new Error(answer)); // SHIELD
      this.#stopWriting(answer); // SHIELD
    } // SHIELD

    #closeWriter() { // SHIELD
      const refused = this.#refused(); // SHIELD
      if (refused !== undefined) return Promise.reject(refused); // SHIELD
      if (this.#failure !== undefined) return Promise.reject(this.#failure); // SHIELD
      if (this.#writerClosed) { // SHIELD
        return Promise.reject(new TypeError("Stream already closing"));
      }
      this.#writerClosed = true; // SHIELD
      this.#end(); // SHIELD
      return this.#ending?.promise ?? Promise.reject(this.#failure); // SHIELD
    } // SHIELD

    #failWrites() { // SHIELD
      for (const entry of this.#entries.splice(0)) entry.reject(this.#failure); // SHIELD
      this.#waiting = 0; // SHIELD
      this.writable._errorStream(this.#failure); // SHIELD
    } // SHIELD

    #abort(error) { // SHIELD
      if (this.#next !== undefined) return this.#next.#abort(error); // SHIELD
      this.#previous?.#cut(error); // SHIELD
      this.#cut(error); // SHIELD
    } // SHIELD

    #cut(error) { // SHIELD
      if (this.#over) return; // SHIELD
      this.#failure ??= error; // SHIELD
      this.#failWrites(); // SHIELD
      this.#failReads(); // SHIELD
      this.closed.reject(this.#failure); // SHIELD
      this.opened.reject(this.#failure); // SHIELD
      this.#finish(); // SHIELD
    } // SHIELD

    async #read() { // SHIELD
      await this.#dialed; // SHIELD
      if (this.#readDone) return; // SHIELD
      let piece; // SHIELD
      try { // SHIELD
        piece = await __tcp_read(this.#number); // SHIELD
      } catch (error) {
        if (this.#readDone) return; // SHIELD
        this.#readFailed = true; // SHIELD
        this.#fail(error); // SHIELD
        return; // SHIELD
      } // SHIELD
      if (this.#readDone || this.#letGo(piece)) return; // SHIELD
      if (piece === "") this.#peerEnded(); // SHIELD
      else this.readable._byteCtl.enqueue(piece); // SHIELD
    } // SHIELD

    #peerEnded() { // SHIELD
      this.#endReads(); // SHIELD
      if (!this.settings.allowHalfOpen) this.#end(); // SHIELD
      this.#tell(); // SHIELD
    } // SHIELD

    #endReads() { // SHIELD
      if (this.#readDone) return; // SHIELD
      this.#readDone = true; // SHIELD
      try { // SHIELD
        this.readable._byteCtl.close(); // SHIELD
      } catch { // SHIELD
      } // SHIELD
    } // SHIELD

    #failReads() { // SHIELD
      this.#readDone = true; // SHIELD
      this.readable._byteCtl.error(this.#failure); // SHIELD
    } // SHIELD

    #cancel() { // SHIELD
      this.#readDone = true; // SHIELD
      __tcp_cancel(this.#number); // SHIELD
      this.#tell(); // SHIELD
    } // SHIELD

    listen() { // SHIELD
      if (this.#listens || this.#refused(true) !== undefined) return; // SHIELD
      this.#listens = true; // SHIELD
      Inner.#hear(new WeakRef(this), this.#dialed, this.closed.resolve); // SHIELD
    } // SHIELD

    static async #hear(ref, dialed, gone) { // SHIELD
      await dialed; // SHIELD
      for (;;) { // SHIELD
        const ends = Inner.#ends(ref); // SHIELD
        if (ends === undefined) return; // SHIELD
        let ended, failure; // SHIELD
        try { // SHIELD
          ended = await ends; // SHIELD
        } catch (error) {
          failure = error; // SHIELD
        } // SHIELD
        const told = Inner.#toldOf(ref, ended, failure); // SHIELD
        if (told === undefined) return gone(); // SHIELD
        if (await told) return; // SHIELD
      } // SHIELD
    } // SHIELD

    static #ends(ref) { // SHIELD
      const inner = ref.deref(); // SHIELD
      if (inner === undefined || inner.#over || inner.upgraded || // SHIELD
          inner.#failure !== undefined) return undefined; // SHIELD
      return __tcp_closed(inner.#number, inner.#readDone); // SHIELD
    } // SHIELD

    static #toldOf(ref, ended, failure) { // SHIELD
      return ref.deref()?.#hears(ended, failure); // SHIELD
    } // SHIELD

    async #hears(ended, failure) { // SHIELD
      if (this.#over || this.upgraded || this.#letGo(ended)) return; // SHIELD
      await this.#reading; // SHIELD
      if (this.#over || this.upgraded) return; // SHIELD
      if (failure !== undefined && this.#socketClosed) return true; // SHIELD
      if (failure === undefined) this.#peerEnded(); // SHIELD
      else this.#fail(failure); // SHIELD
    } // SHIELD

    close() { // SHIELD
      const refused = this.#refused(); // SHIELD
      if (refused !== undefined) return Promise.reject(refused); // SHIELD
      if (this.#socketClosed || this.upgraded) return this.closed.promise; // SHIELD
      this.#socketClosed = true; // SHIELD
      if (this.#failure !== undefined && this.#entries.length === 0) { // SHIELD
        this.#failReads(); // SHIELD
        this.#finish(); // SHIELD
        return Promise.resolve();
      }
      const idle = this.#opening && this.#entries.length === 0; // SHIELD
      if (idle && this.#previous === undefined) { // SHIELD
        this.opened.reject( // SHIELD
          new Error("The socket was closed before it was open.")); // SHIELD
        this.#endReads(); // SHIELD
        this.#noteEnding(); // SHIELD
        this.#closeWritable(); // SHIELD
        this.closed.resolve(); // SHIELD
        this.#finish(); // SHIELD
        return this.closed.promise; // SHIELD
      } // SHIELD
      this.#endReads(); // SHIELD
      __tcp_cancel(this.#number); // SHIELD
      this.#end(); // SHIELD
      this.#tell(); // SHIELD
      return this.closed.promise; // SHIELD
    } // SHIELD

    startTls(options) { // SHIELD
      const { hostname, secureTransport } = this.settings; // SHIELD
      const name = String(options?.expectedServerHostname ?? hostname); // SHIELD
      const refused = this.#refused(); // SHIELD
      if (refused !== undefined) throw refused; // SHIELD
      if (secureTransport === "on") { // SHIELD
        throw new TypeError("Cannot startTls on a TLS socket.");
      }
      if (this.#failure !== undefined || // SHIELD
          (this.#ending !== undefined && !this.upgraded)) { // SHIELD
        throw new TypeError(
          "The connection was closed before startTls could be started.");
      }
      if (secureTransport !== "starttls") { // SHIELD
        throw new TypeError(
          "The `secureTransport` socket option must be set to 'starttls' " +
            "for startTls to be used.");
      }
      if (this.upgraded) { // SHIELD
        throw new TypeError("startTls has already been called on this socket."); // SHIELD
      } // SHIELD
      if (this.writable._locked) { // SHIELD
        throw new TypeError(
          "This WritableStream is currently locked to a writer."); // SHIELD
      } // SHIELD
      const next = new Inner({ ...this.settings, secureTransport: "on" }); // SHIELD
      const started = __tcp_starttls(this.#number, name); // SHIELD
      this.upgraded = true; // SHIELD
      this.#endReads(); // SHIELD
      this.#stopWriting(started[1]); // SHIELD
      this.#next = next; // SHIELD
      next.#previous = this; // SHIELD
      next.begin(started[0], this.#upgrade(started[2])); // SHIELD
      return next; // SHIELD
    } // SHIELD

    async #upgrade(answer) { // SHIELD
      answer.catch(() => {}); // SHIELD
      try { // SHIELD
        await this.#ending.promise; // SHIELD
      } finally { // SHIELD
        this.#next.#previous = undefined; // SHIELD
        this.#next = undefined; // SHIELD
      } // SHIELD
      return answer; // SHIELD
    } // SHIELD
  } // SHIELD

  const key = Symbol("Socket"); // SHIELD

  class Socket {
    #inner;
    constructor(given, inner) { // SHIELD
      if (given !== key) throw new TypeError("Illegal constructor"); // SHIELD
      this.#inner = inner; // SHIELD
    } // SHIELD
    get readable() { return this.#inner.readable; } // SHIELD
    get writable() { return this.#inner.writable; } // SHIELD
    get opened() { return this.#inner.opened.promise; } // SHIELD
    get closed() {
      this.#inner.listen(); // SHIELD
      return this.#inner.closed.promise; // SHIELD
    } // SHIELD
    get upgraded() { return this.#inner.upgraded; } // SHIELD
    get secureTransport() { return this.#inner.settings.secureTransport; } // SHIELD
    close() { return this.#inner.close(); } // SHIELD
    startTls(options = undefined) {
      return new Socket(key, this.#inner.startTls(options)); // SHIELD
    }
  }

  const connect = (address, options = undefined) => {
    const { hostname, port, remoteAddress } = parseAddress(address); // SHIELD
    const settings = { hostname, remoteAddress, ...parseOptions(options) }; // SHIELD
    const inner = new Inner(settings); // SHIELD
    let dialed; // SHIELD
    try { // SHIELD
      dialed = // SHIELD
        __tcp_connect(hostname, port, settings.secureTransport === "on"); // SHIELD
    } catch (error) {
      dialed = [0, Promise.reject(error)]; // SHIELD
    } // SHIELD
    if (typeof dialed === "string") throw new Error(dialed); // SHIELD
    inner.begin(dialed[0], dialed[1]); // SHIELD
    return new Socket(key, inner); // SHIELD
  };

  __cellobjects.__cfSockets = { connect };
})();
