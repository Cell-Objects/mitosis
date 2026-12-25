(() => {
  const getFrame = __als_get;
  const setFrame = __als_set;

  const call = (frame, fn, thisArg, args) => {
    const prior = getFrame();
    setFrame(frame);
    try {
      return Reflect.apply(fn, thisArg, args);
    } finally {
      setFrame(prior);
    }
  };

  class AsyncLocalStorage {
    #name;
    #defaultValue;
    constructor(options) {
      if (options !== undefined && options !== null) {
        this.#defaultValue = options.defaultValue;
        if (options.name !== undefined) this.#name = `${options.name}`;
      }
    }
    get name() {
      return this.#name ?? "";
    }
    getStore() {
      const frame = getFrame();
      if (frame !== undefined && frame.has(this)) return frame.get(this);
      return this.#defaultValue;
    }
    run(store, callback, ...args) {
      const frame = new Map(getFrame());
      frame.set(this, store);
      return call(frame, callback, globalThis, args);
    }
    exit(callback, ...args) {
      return this.run(undefined, callback, ...args);
    }
    enterWith() {
      throw new Error("asyncLocalStorage.enterWith() is not implemented");
    }
    disable() {
      throw new Error("asyncLocalStorage.disable() is not implemented");
    }
    static bind(fn) {
      const frame = getFrame();
      return (...args) => call(frame, fn, globalThis, args);
    }
    static snapshot() {
      const frame = getFrame();
      return (fn, ...args) => {
        if (typeof fn !== "function")
          throw new TypeError("The first argument must be a function");
        return call(frame, fn, globalThis, args);
      };
    }
  }

  class AsyncResource {
    #frame;
    constructor(_type, options) {
      if (options && options.triggerAsyncId !== undefined)
        throw new Error("The triggerAsyncId option is not implemented");
      this.#frame = getFrame();
    }
    runInAsyncScope(fn, thisArg, ...args) {
      return call(this.#frame, fn, thisArg ?? globalThis, args);
    }
    bind(fn, thisArg) {
      const frame = this.#frame;
      const bound = (...args) => call(frame, fn, thisArg ?? globalThis, args);
      bound.asyncResource = this;
      return bound;
    }
    static bind(fn, type, thisArg) {
      return new AsyncResource(type ?? "AsyncResource").bind(fn, thisArg);
    }
    asyncId() {
      return 0;
    }
    triggerAsyncId() {
      return 0;
    }
    emitDestroy() {}
  }

  class AsyncHook {
    enable() {
      return this;
    }
    disable() {
      return this;
    }
  }

  const asyncWrapProviders = Object.fromEntries(
    ("NONE DIRHANDLE DNSCHANNEL ELDHISTOGRAM FILEHANDLE " +
      "FILEHANDLECLOSEREQ BLOBREADER FSEVENTWRAP FSREQCALLBACK " +
      "FSREQPROMISE GETADDRINFOREQWRAP GETNAMEINFOREQWRAP HEAPSNAPSHOT " +
      "HTTP2SESSION HTTP2STREAM HTTP2PING HTTP2SETTINGS " +
      "HTTPINCOMINGMESSAGE HTTPCLIENTREQUEST LOCKS JSSTREAM JSUDPWRAP " +
      "MESSAGEPORT PIPECONNECTWRAP PIPESERVERWRAP PIPEWRAP PROCESSWRAP " +
      "PROMISE QUERYWRAP QUIC_ENDPOINT QUIC_LOGSTREAM QUIC_SESSION " +
      "QUIC_STREAM QUIC_UDP SHUTDOWNWRAP SIGNALWRAP STATWATCHER " +
      "STREAMPIPE TCPCONNECTWRAP TCPSERVERWRAP TCPWRAP TTYWRAP " +
      "UDPSENDWRAP UDPWRAP SIGINTWATCHDOG WORKER WORKERCPUPROFILE " +
      "WORKERCPUUSAGE WORKERHEAPPROFILE WORKERHEAPSNAPSHOT " +
      "WORKERHEAPSTATISTICS WRITEWRAP ZLIB CHECKPRIMEREQUEST " +
      "PBKDF2REQUEST KEYPAIRGENREQUEST KEYGENREQUEST KEYEXPORTREQUEST " +
      "ARGON2REQUEST CIPHERREQUEST DERIVEBITSREQUEST HASHREQUEST " +
      "RANDOMBYTESREQUEST RANDOMPRIMEREQUEST SCRYPTREQUEST SIGNREQUEST " +
      "TLSWRAP VERIFYREQUEST QUIC_PACKET")
      .split(" ")
      .map((name) => [name, 0]),
  );

  __cellobjects.__asyncHooksModule = {
    AsyncLocalStorage,
    AsyncResource,
    asyncWrapProviders,
    createHook: () => new AsyncHook(),
    executionAsyncId: () => 0,
    triggerAsyncId: () => 0,
    executionAsyncResource: () => Object.create(null),
  };
})();
