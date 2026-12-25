// Lines that end in "SHIELD" are new or changed by Reactive Technologies LLC,
// Copyright 2026. What is new in them is under the PolyForm Shield License 1.0.0
// only: see LICENSE at the top of the repository. The other lines stay under the
// licenses that NOTICE and THIRD-PARTY-NOTICES.txt name.

(function () {
  const kCreate = Symbol("cellobjects.Cache.create");
  const { __isResponse } = __cellobjects; // SHIELD

  const asKey = (request) => {
    const url = request instanceof Request ? request.url : String(request);
    let parsed = null;
    try {
      parsed = new URL(url);
    } catch {   }
    if (!parsed ||
      (parsed.protocol !== "http:" && parsed.protocol !== "https:")) {
      throw new TypeError(
        "Invalid URL. Cache API keys must be fully-qualified, valid URLs.");
    }
    return request instanceof Request ? request : new Request(url);
  };

  class Cache {
    constructor(token = undefined) {
      if (token !== kCreate) throw new TypeError("Illegal constructor");
    }

    get [Symbol.toStringTag]() { return "Cache"; }

    async put(request, response) {
      const key = asKey(request);
      if (!__isResponse(response)) { // SHIELD
        throw new TypeError(
          "Cache.put() requires a Response as its second argument.");
      }
      if (key.method !== "GET") {
        throw new TypeError("Cannot cache response to non-GET request.");
      }
      if (response.status === 206) {
        throw new TypeError(
          "Cannot cache response to a range request (206 Partial Content).");
      }
      const vary = response.headers.get("vary");
      if (vary !== null && vary.includes("*")) {
        throw new TypeError("Cannot cache response with 'Vary: *' header.");
      }
      if (response.bodyUsed) {
        throw new TypeError(
          "Cannot cache a response whose body is already used.");
      }
      if (response.body) await response.arrayBuffer();
    }

    async match(request, options = undefined) {
      const key = asKey(request);
      void key;
      void options;
      return undefined;
    }

    async delete(request, options = undefined) {
      asKey(request);
      void options;
      return false;
    }
  }

  class CacheStorage {
    constructor(token = undefined) {
      if (token !== kCreate) throw new TypeError("Illegal constructor");
    }

    get [Symbol.toStringTag]() { return "CacheStorage"; }

    async open(cacheName) {
      if (String(cacheName).length >= 1024) {
        throw new TypeError("Cache name is too long.");
      }
      return new Cache(kCreate);
    }
  }

  const storage = new CacheStorage(kCreate);
  Object.defineProperty(storage, "default", {
    value: new Cache(kCreate),
    enumerable: true,
  });

  globalThis.Cache = Cache;
  globalThis.CacheStorage = CacheStorage;
  globalThis.caches = storage;
})();
