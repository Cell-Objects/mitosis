// Lines that end in "SHIELD" are new or changed by Reactive Technologies LLC,
// Copyright 2026. What is new in them is under the PolyForm Shield License 1.0.0
// only: see LICENSE at the top of the repository. The other lines stay under the
// licenses that NOTICE and THIRD-PARTY-NOTICES.txt name.

(function() {
function _readResult(value, done) {
  const r = { value, done };
  Object.defineProperty(r, 'then', {
    value: undefined,
    enumerable: false,
    writable: true,
    configurable: true,
  });
  return r;
}

const _rsc_brand = Symbol("ReadableStreamController");

const RELEASED =
  "This ReadableStream reader has been released.";

class ReadableStreamDefaultController {
  #stream;
  #closeRequested = false;
  #errored = false;
  constructor(brand, stream) {
    if (brand !== _rsc_brand)
      throw new TypeError(
        "ReadableStreamDefaultController cannot be " +
        "constructed directly");
    this.#stream = stream;
  }
  enqueue(chunk) {
    if (this.#closeRequested || this.#errored ||
        this.#stream._closed)
      throw new TypeError(
        "Cannot enqueue a closed/errored stream");
    let size = 1;
    if (this.#stream._sizeFn) {
      try { size = this.#stream._sizeFn(chunk); }
      catch (e) { this.error(e); throw e; }
      if (typeof size !== 'number') {
        const err = new TypeError(
          "The value cannot be converted because " +
          "it is not an integer.");
        this.error(err);
        throw err;
      }
      if (!Number.isFinite(size) || size < 0) {
        const err = new RangeError(
          "invalid strategy size: " + size);
        this.error(err);
        throw err;
      }
    }
    this.#stream._queue.push(chunk);
    this.#stream._queueSizes.push(size);
    this.#stream._queueTotalSize += size;
    this.#stream._resolveRead();
    this.#stream._maybePull();
  }
  close() {
    if (this.#closeRequested || this.#errored ||
        this.#stream._closed)
      throw new TypeError("Already closed");
    this.#closeRequested = true;
    this.#stream._closeRequested = true;
    if (this.#stream._queue.length === 0)
      this.#stream._finishClose();
    else
      this.#stream._resolveRead();
  }
  error(e) {
    if (this.#errored || this.#stream._closed) return;
    this.#errored = true;
    this.#stream._error = e;
    this.#stream._errored = true;
    this.#stream._queue = [];
    this.#stream._queueSizes = [];
    this.#stream._queueTotalSize = 0;
    this.#stream._rejectClosed(e);
    for (const r of this.#stream._readRequests)
      r.reject(e);
    this.#stream._readRequests = [];
  }
  get desiredSize() {
    if (this.#errored) return null;
    if (this.#closeRequested) return 0;
    return this.#stream._hwm -
           this.#stream._queueTotalSize;
  }
}

class ReadableStreamDefaultReader {
  #stream;
  #released = false;

  constructor(stream) {
    if (!(stream instanceof ReadableStream))
      throw new TypeError(
        "ReadableStreamDefaultReader requires a " +
        "ReadableStream argument");
    if (stream._locked)
      throw new TypeError("ReadableStream is locked");
    this.#stream = stream;
    stream._locked = true;
    stream._reader = this;
  }

  read() {
    if (this.#released)
      return Promise.reject(
        new TypeError(RELEASED));
    const s = this.#stream;
    s._disturbed = true;
    if (s._errored)
      return Promise.reject(s._error);
    if (s._closed)
      return Promise.resolve(
        _readResult(undefined, true));
    if (s._queue.length > 0) {
      const chunk = s._queue.shift();
      const sz = s._queueSizes.shift() ?? 0;
      s._queueTotalSize -= sz;
      if (s._queueTotalSize < 0) s._queueTotalSize = 0;
      if (s._queue.length === 0 && s._closeRequested)
        s._finishClose();
      s._maybePull();
      return Promise.resolve(
        _readResult(chunk, false));
    }
    return new Promise((resolve, reject) => {
      s._readRequests.push({ resolve, reject });
      s._maybePull();
    });
  }

  releaseLock() {
    if (!this.#released) {
      const s = this.#stream;
      for (const r of s._readRequests)
        r.reject(new TypeError(RELEASED));
      s._readRequests = [];
      s._locked = false;
      s._reader = null;
      this.#released = true;
    }
  }

  get closed() {
    if (this.#released)
      return Promise.reject(
        new TypeError(RELEASED));
    return this.#stream._closedPromise;
  }

  cancel(reason) {
    if (this.#released)
      return Promise.reject(
        new TypeError(RELEASED));
    return this.#stream._cancel(reason);
  }
}

class ReadableStream {
  _queue = [];
  _queueSizes = [];
  _queueTotalSize = 0;
  _closed = false;
  _closeRequested = false;
  _errored = false;
  _error = null;
  _locked = false;
  _source = null;
  _controller = null;
  _reader = null;
  _readRequests = [];
  _hwm = 1;
  _pulling = false;
  _pullAgain = false;
  _started = false;

  _closedPromise;
  _closedResolve;
  _closedReject;

  constructor(underlyingSource, queuingStrategy) {
    this._closedPromise = new Promise((res, rej) => {
      this._closedResolve = res;
      this._closedReject = rej;
    });
    this._closedPromise.catch(() => {});
    let hwm;
    let sizeFn;
    if (queuingStrategy !== undefined) {
      const s = queuingStrategy.size;
      if (s !== undefined && typeof s !== 'function')
        throw new TypeError(
          'strategy.size must be a function');
      sizeFn = s;
      const h = queuingStrategy.highWaterMark;
      if (h !== undefined) {
        const n = Number(h);
        if (Number.isNaN(n) || n < 0)
          throw new TypeError(
            'highWaterMark must be non-negative');
        hwm = n;
      }
    }
    this._hwm = hwm === undefined ? 1 : hwm;
    this._sizeFn = sizeFn;
    if (underlyingSource === null ||
        (underlyingSource !== undefined &&
         typeof underlyingSource !== 'object'))
      throw new TypeError("Invalid source");
    const src = underlyingSource || {};
    if (src.expectedLength !== undefined)
      this._expectedLength = Number(src.expectedLength);
    if (src.type !== undefined) {
      const t = String(src.type);
      if (t !== 'bytes')
        throw new TypeError(
          `Invalid type '${t}'`);
      ReadableByteStreamController
        ._setup(this, src, hwm);
      return;
    }
    const pullFn = src.pull;
    const startFn = src.start;
    const cancelFn = src.cancel;
    if (cancelFn !== undefined &&
        typeof cancelFn !== 'function')
      throw new TypeError(
        "cancel must be a function");
    if (pullFn !== undefined &&
        typeof pullFn !== 'function')
      throw new TypeError(
        "pull must be a function");
    if (startFn !== undefined &&
        typeof startFn !== 'function')
      throw new TypeError(
        "start must be a function");
    this._source = src;
    this._startFn = startFn;
    this._pullFn = pullFn;
    this._cancelFn = cancelFn;
    this._controller =
      new ReadableStreamDefaultController(
        _rsc_brand, this);
    if (!this._startFn) {
      this._started = true;
      this._maybePull();
      return;
    }
    let startResult;
    try {
      startResult =
        this._startFn.call(this._source, this._controller);
    } catch (e) {
      startResult = Promise.reject(e);
    }
    Promise.resolve(startResult).then(
      () => {
        this._started = true;
        this._maybePull();
      },
      (e) => {
        this._controller.error(e);
      }
    );
  }

  _resolveRead() {
    while (this._readRequests.length > 0 &&
           this._queue.length > 0) {
      const r = this._readRequests.shift();
      const chunk = this._queue.shift();
      const sz = this._queueSizes.shift() ?? 0;
      this._queueTotalSize -= sz;
      if (this._queueTotalSize < 0) this._queueTotalSize = 0;
      r.resolve(_readResult(chunk, false));
    }
    if (this._queue.length === 0 &&
        this._closeRequested)
      this._finishClose();
  }

  _finishClose() {
    if (this._closed) return;
    this._closed = true;
    for (const r of this._readRequests)
      r.resolve(_readResult(undefined, true));
    this._readRequests = [];
    if (this._closedResolve) {
      this._closedResolve();
      this._closedResolve = null;
    }
  }

  _rejectClosed(e) {
    if (this._closedReject) {
      this._closedReject(e);
      this._closedReject = null;
      this._closedResolve = null;
    }
  }

  _maybePull() {
    if (!this._started || this._closed ||
        this._errored || this._closeRequested)
      return;
    if (!this._pullFn) return;
    const desiredSize = this._hwm -
      this._queue.length;
    if (desiredSize <= 0 &&
        this._readRequests.length === 0)
      return;
    if (this._pulling) {
      this._pullAgain = true;
      return;
    }
    this._pulling = true;
    let result;
    try {
      result = this._pullFn.call(
        this._source, this._controller);
    } catch (e) {
      this._pulling = false;
      this._controller.error(e);
      return;
    }
    Promise.resolve(result).then(
      () => {
        this._pulling = false;
        if (this._pullAgain) {
          this._pullAgain = false;
          this._maybePull();
        }
      },
      (e) => {
        this._pulling = false;
        this._controller.error(e);
      }
    );
  }

  getReader(options) {
    if (options !== undefined && options !== null) {
      if (options.mode !== undefined)
        throw new TypeError(
          `Invalid reader mode '${options.mode}'`);
    }
    return new ReadableStreamDefaultReader(this);
  }

  get locked() { return this._locked; }

  _cancel(reason) {
    this._queue = [];
    this._queueSizes = [];
    this._queueTotalSize = 0;
    this._disturbed = true;
    if (this._cancelRejectsReads) {
      for (const r of this._readRequests)
        r.reject(reason);
      this._readRequests = [];
    }
    this._finishClose();
    if (this._cancelFn) {
      let result;
      try {
        result = this._cancelFn.call(
          this._source, reason);
      } catch (e) {
        return Promise.reject(e);
      }
      return Promise.resolve(result)
        .then(() => undefined);
    }
    return Promise.resolve(undefined);
  }

  cancel(reason) {
    if (this._locked)
      return Promise.reject(new TypeError(
        "Cannot cancel a locked ReadableStream"));
    return this._cancel(reason);
  }

  tee(cloneForBranch2 = false) {
    const isBytes = this._byteCtl !== undefined;
    const reader = this.getReader();
    let closed = false;
    let canceled1 = false, canceled2 = false;
    let reason1, reason2;
    let reading = false;

    const makeBranch = (first) => {
      const src = {
        pull: pullAlgorithm,
        cancel: (reason) => {
          if (first) { canceled1 = true; reason1 = reason; }
          else { canceled2 = true; reason2 = reason; }
          if (canceled1 && canceled2)
            return reader.cancel([reason1, reason2]);
        },
      };
      if (isBytes) src.type = 'bytes';
      return new ReadableStream(src);
    };
    const branch1 = makeBranch(true);
    const branch2 = makeBranch(false);
    const controllers = [
      branch1._controller,
      branch2._controller,
    ];

    function pullAlgorithm() {
      if (reading || closed) return Promise.resolve();
      reading = true;
      return reader.read().then(
        ({ value, done }) => {
          reading = false;
          if (done) {
            if (closed) return;
            closed = true;
            if (!canceled1) controllers[0].close();
            if (!canceled2) controllers[1].close();
            return;
          }
          if (!canceled1)
            controllers[0].enqueue(isBytes && !canceled2
              ? new Uint8Array(value) : value);
          if (!canceled2)
            controllers[1].enqueue(cloneForBranch2
              ? structuredClone(value) : value);
        },
        (e) => {
          reading = false;
          if (!closed) {
            closed = true;
            if (!canceled1)
              controllers[0].error(e);
            if (!canceled2)
              controllers[1].error(e);
          }
        }
      );
    }

    reader.closed.catch(e => {
      if (!closed) {
        closed = true;
        if (!canceled1) controllers[0].error(e);
        if (!canceled2) controllers[1].error(e);
      }
    });

    return [branch1, branch2];
  }

  pipeTo(destination, options) {
    if (!('_queue' in this) ||
        !(this instanceof ReadableStream))
      return Promise.reject(new TypeError(
        "pipeTo called on non-ReadableStream"));
    if (destination === null ||
        typeof destination !== 'object' ||
        !('_sink' in destination) ||
        !(destination instanceof WritableStream))
      return Promise.reject(new TypeError(
        "pipeTo destination must be WritableStream"));
    let preventClose = false;
    let preventAbort = false;
    let preventCancel = false;
    let signal;
    if (options != null) {
      preventClose = !!options.preventClose;
      preventAbort = !!options.preventAbort;
      preventCancel = !!options.preventCancel;
      signal = options.signal;
    }
    if (this._locked)
      return Promise.reject(new TypeError(
        "ReadableStream is locked"));
    if (destination._locked)
      return Promise.reject(new TypeError(
        "WritableStream is locked"));
    if (signal && signal.aborted) {
      const err = signal.reason || new DOMException(
        "The operation was aborted", "AbortError");
      if (!preventCancel) this._cancel(err);
      if (!preventAbort) destination.abort(err);
      return Promise.reject(err);
    }
    let writer, reader; // SHIELD
    try { // SHIELD
      writer = destination.getWriter(); // SHIELD
      reader = this.getReader(); // SHIELD
    } catch (error) {
      writer?.releaseLock(); // SHIELD
      return Promise.reject(error);
    }
    this._disturbed = true;
    const source = this;
    let shuttingDown = false;
    let currentWrite = Promise.resolve();
    return new Promise((resolve, reject) => {
      let abortListener;
      if (signal) {
        abortListener = () => {
          const err = signal.reason ||
            new DOMException(
              "The operation was aborted",
              "AbortError");
          shutdownWith(err, !preventAbort,
            !preventCancel);
        };
        if (source._asksWho || destination._asksWho) { // SHIELD
          const shutdown = abortListener; // SHIELD
          new Promise((yes) => { abortListener = yes; }) // SHIELD
            .then(shutdown); // SHIELD
        } // SHIELD
        signal.addEventListener(
          'abort', abortListener);
      }
      function finish(isError, error) {
        reader.releaseLock();
        writer.releaseLock();
        if (signal && abortListener)
          signal.removeEventListener(
            'abort', abortListener);
        if (isError) reject(error);
        else resolve(undefined);
      }
      function shutdownWith(
        err, doAbort, doCancel) {
        if (shuttingDown) return;
        shuttingDown = true;
        currentWrite.then(doActions, doActions);
        function doActions() {
          const actions = [];
          if (doAbort)
            actions.push(writer.abort(err).then(
              () => {}, ae => { err = ae; }));
          if (doCancel)
            actions.push(reader.cancel(err)
              .catch(() => {}));
          Promise.all(actions)
            .then(() => finish(true, err));
        }
      }
      reader.closed.catch(re => {
        if (shuttingDown) return;
        shutdownWith(re, !preventAbort, false);
      });
      const hasEnded = () => destination._closing() || // SHIELD
        destination._state === 'closed'; // SHIELD
      function endWithDestination() { // SHIELD
        shutdownWith(new TypeError( // SHIELD
          "The destination of pipeTo() closed before " + // SHIELD
          "its source"), false, !preventCancel); // SHIELD
      } // SHIELD
      function destinationEnded() { // SHIELD
        if (source._errored || source._closed) return; // SHIELD
        endWithDestination(); // SHIELD
      } // SHIELD
      writer.closed.then(destinationEnded, we => { // SHIELD
        if (shuttingDown) return;
        shutdownWith(we, false, !preventCancel);
      });
      if (hasEnded()) destinationEnded(); // SHIELD
      function waitForReady() {
        if (shuttingDown) return;
        writer.ready.then(pumpRead, () => {});
      }
      function pumpRead() {
        if (shuttingDown) return;
        reader.read().then(({ value, done }) => {
          if (shuttingDown) return;
          if (done) {
            if (!preventClose) {
              writer.close().then(
                () => finish(false),
                e => finish(true, e));
            } else {
              finish(false);
            }
            return;
          }
          const writeP = writer.write(value)
            .catch(we => { // SHIELD
              if (hasEnded()) endWithDestination(); // SHIELD
              else if (destination._state === 'writable') // SHIELD
                shutdownWith(we, !preventAbort, // SHIELD
                  !preventCancel);
            });
          currentWrite = writeP;
          writeP.then(() => {
            if (shuttingDown) return;
            waitForReady();
          });
        }, () => {});
      }
      waitForReady();
    });
  }

  pipeThrough(transform, options) {
    if (!(this instanceof ReadableStream))
      throw new TypeError(
        "pipeThrough called on non-ReadableStream");
    if (typeof transform !== 'object' ||
        transform === null)
      throw new TypeError(
        "pipeThrough argument must be an object");
    if (!(transform.readable instanceof
          ReadableStream))
      throw new TypeError(
        "transform.readable must be ReadableStream");
    if (!(transform.writable instanceof
          WritableStream))
      throw new TypeError(
        "transform.writable must be WritableStream");
    if (this._locked)
      throw new TypeError(
        "ReadableStream is locked");
    if (transform.writable._locked)
      throw new TypeError(
        "WritableStream is locked");
    this.pipeTo(transform.writable, options)
      .catch(() => {});
    return transform.readable;
  }

  async *values(options) {
    const preventCancel =
      !!(options && options.preventCancel);
    const reader = this.getReader();
    let drained = false;
    try {
      while (true) {
        const { value, done } = await reader.read();
        if (done) { drained = true; return; }
        yield value;
      }
    } finally {
      if (!drained && !preventCancel) {
        try { await reader.cancel(); } catch {   }
      }
      reader.releaseLock();
    }
  }
}

ReadableStream.prototype[Symbol.asyncIterator] =
  ReadableStream.prototype.values;

ReadableStream.from = function(asyncIterable) {
  let iterator, nextMethod, isAsync;
  if (asyncIterable != null &&
      typeof asyncIterable[Symbol.asyncIterator]
        === 'function') {
    iterator =
      asyncIterable[Symbol.asyncIterator]();
    if (typeof iterator !== 'object' ||
        iterator === null)
      throw new TypeError(
        "@@asyncIterator must return an object");
    nextMethod = iterator.next;
    isAsync = true;
  } else if (asyncIterable != null &&
             typeof asyncIterable[Symbol.iterator]
               === 'function') {
    iterator = asyncIterable[Symbol.iterator]();
    if (typeof iterator !== 'object' ||
        iterator === null)
      throw new TypeError(
        "@@iterator must return an object");
    nextMethod = iterator.next;
    isAsync = false;
  } else {
    throw new TypeError(
      "ReadableStream.from() requires an iterable");
  }

  let cancelInProgress = false;
  return new ReadableStream({
    async pull(controller) {
      let resultP;
      try {
        resultP = nextMethod.call(iterator);
      } catch (e) {
        controller.error(e);
        throw e;
      }
      const result = isAsync
        ? await resultP : resultP;
      if (typeof result !== 'object' ||
          result === null) {
        controller.error(new TypeError(
          "iterator result must be an object"));
        throw new TypeError(
          "iterator result must be an object");
      }
      if (result.done) {
        controller.close();
        return;
      }
      const v = isAsync
        ? result.value : await result.value;
      controller.enqueue(v);
    },
    cancel(reason) {
      if (cancelInProgress)
        return Promise.resolve();
      cancelInProgress = true;
      if (iterator.return === undefined)
        return Promise.resolve();
      if (typeof iterator.return !== 'function')
        return Promise.reject(new TypeError(
          "iterator.return is not a function"));
      let result;
      try {
        result = iterator.return(reason);
      } catch (e) {
        return Promise.reject(e);
      }
      return Promise.resolve(result).then(r => {
        if (typeof r !== 'object' || r === null)
          throw new TypeError(
            "return() must return an object");
      });
    }
  }, { highWaterMark: 0 });
};

class CountQueuingStrategy {
  constructor({ highWaterMark }) {
    this.highWaterMark = highWaterMark;
  }
  size() { return 1; }
}

class ByteLengthQueuingStrategy {
  constructor({ highWaterMark }) {
    this.highWaterMark = highWaterMark;
  }
  size(chunk) { return chunk?.byteLength; }
}

globalThis.ReadableStream = ReadableStream;
globalThis.ReadableStreamDefaultReader =
  ReadableStreamDefaultReader;
globalThis.ReadableStreamDefaultController =
  ReadableStreamDefaultController;
globalThis.CountQueuingStrategy = CountQueuingStrategy;
globalThis.ByteLengthQueuingStrategy =
  ByteLengthQueuingStrategy;
for (const [cls, name] of [
  [ReadableStream, 'ReadableStream'],
  [ReadableStreamDefaultReader,
    'ReadableStreamDefaultReader'],
  [ReadableStreamDefaultController,
    'ReadableStreamDefaultController'],
  [CountQueuingStrategy, 'CountQueuingStrategy'],
  [ByteLengthQueuingStrategy,
    'ByteLengthQueuingStrategy'],
]) {
  Object.defineProperty(cls.prototype,
    Symbol.toStringTag,
    { value: name, configurable: true });
}
})();
