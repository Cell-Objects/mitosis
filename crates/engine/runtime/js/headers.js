const _tokenRe = /^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$/;
let _nameCache = { __proto__: null };
let _nameCacheSize = 0;
const _nameCacheMax = 4096;
function _checkName(name) {
  name = String(name);
  let valid = _nameCache[name];
  if (valid === undefined) {
    valid = _tokenRe.test(name);
    if (_nameCacheSize > _nameCacheMax) {
      _nameCache = { __proto__: null };
      _nameCacheSize = 0;
    }
    _nameCacheSize++;
    _nameCache[name] = valid;
  }
  if (!valid)
    throw new TypeError(
      "Invalid header name: " + name);
  return name;
}
function _lower(name) {
  return name.toLowerCase();
}
function _checkValue(value) {
  value = String(value).replace(
    /^[\t\n\r ]+|[\t\n\r ]+$/g, '');
  for (let i = 0; i < value.length; i++) {
    const c = value.charCodeAt(i);
    if (c === 0 || c === 0x0A || c === 0x0D)
      throw new TypeError(
        "Invalid header value");
  }
  return value;
}

const _noClone = () => {};

function _newList() {
  return { list: [], lower: [], pairs: null };
}

function _pairs(state) {
  if (state.pairs !== null) return state.pairs;
  const pairs = [];
  const seen = { __proto__: null };
  for (let i = 0; i < state.list.length; i++) {
    const name = state.lower[i];
    const value = state.list[i][1];
    if (name === "set-cookie") {
      pairs.push([name, value]);
      continue;
    }
    const at = seen[name];
    if (at !== undefined) {
      pairs[at][1] += ", " + value;
    } else {
      seen[name] = pairs.length;
      pairs.push([name, value]);
    }
  }
  pairs.sort((a, b) =>
    a[0] < b[0] ? -1 : a[0] > b[0] ? 1 : 0);
  state.pairs = pairs;
  return pairs;
}

class Headers {
  #list = _newList();

  #checkMutable() {
    if (this._immutable)
      throw new TypeError("Can't modify immutable headers.");
  }

  #push(name, v) {
    const state = this.#list;
    const lower = _lower(name);
    for (let i = 0; i < state.lower.length; i++) {
      if (state.lower[i] === lower) {
        name = state.list[i][0];
        break;
      }
    }
    state.list.push([name, v]);
    state.lower.push(lower);
    state.pairs = null;
  }

  constructor(init) {
    this.__cellobjectsHost = _noClone;
    if (init === undefined) return;
    if (init === null || typeof init !== "object")
      throw new TypeError("Invalid Headers init");
    if (typeof init[Symbol.iterator] === "function") {
      for (const pair of init) {
        if (!pair || typeof pair !== "object"
            || pair.length !== 2)
          throw new TypeError(
            "Headers init entry must be a 2-tuple");
        this.append(pair[0], pair[1]);
      }
    } else {
      for (const k of Reflect.ownKeys(init)) {
        const desc = Reflect
          .getOwnPropertyDescriptor(init, k);
        if (!desc || !desc.enumerable) continue;
        if (typeof k === "symbol")
          throw new TypeError(
            "Headers init key must be a string");
        const ck = _checkName(k);
        const v = Reflect.get(init, k, init);
        const cv = _checkValue(v);
        this.#push(ck, cv);
      }
    }
  }

  append(name, value) {
    this.#checkMutable();
    const k = _checkName(name);
    const v = _checkValue(value);
    this.#push(k, v);
  }
  get(name) {
    const lower = _lower(_checkName(name));
    const state = this.#list;
    let value = null;
    for (let i = 0; i < state.lower.length; i++) {
      if (state.lower[i] !== lower) continue;
      value = value === null ? state.list[i][1]
        : value + ", " + state.list[i][1];
    }
    return value;
  }
  set(name, value) {
    this.#checkMutable();
    name = _checkName(name);
    const v = _checkValue(value);
    const lower = _lower(name);
    const state = this.#list;
    let writeIdx = 0;
    let added = false;
    for (let i = 0; i < state.lower.length; i++) {
      if (state.lower[i] === lower) {
        if (added) continue;
        const entry = state.list[i];
        entry[1] = v;
        state.list[writeIdx] = entry;
        added = true;
      } else {
        state.list[writeIdx] = state.list[i];
      }
      state.lower[writeIdx] = state.lower[i];
      writeIdx++;
    }
    if (!added) {
      state.list.push([name, v]);
      state.lower.push(lower);
    } else if (writeIdx !== state.list.length) {
      state.list.length = writeIdx;
      state.lower.length = writeIdx;
    }
    state.pairs = null;
  }
  has(name) {
    const lower = _lower(_checkName(name));
    return this.#list.lower.includes(lower);
  }
  delete(name) {
    this.#checkMutable();
    const lower = _lower(_checkName(name));
    const state = this.#list;
    let writeIdx = 0;
    for (let i = 0; i < state.lower.length; i++) {
      if (state.lower[i] === lower) continue;
      state.list[writeIdx] = state.list[i];
      state.lower[writeIdx] = state.lower[i];
      writeIdx++;
    }
    if (writeIdx === state.list.length) return;
    state.list.length = writeIdx;
    state.lower.length = writeIdx;
    state.pairs = null;
  }
  getSetCookie() {
    const state = this.#list;
    const out = [];
    for (let i = 0; i < state.lower.length; i++)
      if (state.lower[i] === "set-cookie")
        out.push(state.list[i][1]);
    return out;
  }
  get __cellobjectsHeaderList() {
    const list = this.#list.list;
    const out = new Array(list.length);
    for (let i = 0; i < list.length; i++)
      out[i] = [list[i][0], list[i][1]];
    return out;
  }
  entries() { return _makeHeadersIter(this.#list, 2); }
  keys() { return _makeHeadersIter(this.#list, 0); }
  values() { return _makeHeadersIter(this.#list, 1); }
  [Symbol.iterator]() { return this.entries(); }
  forEach(cb, thisArg) {
    if (typeof cb !== "function")
      throw new TypeError(
        "forEach callback must be a function");
    for (const [k, v] of this.entries())
      cb.call(thisArg, v, k, this);
  }
}

const _headersIterProto = Object.create(
  Object.getPrototypeOf(
    Object.getPrototypeOf([][Symbol.iterator]())));
Object.defineProperty(_headersIterProto, "next", {
  configurable: true, enumerable: true, writable: true,
  value: function next() {
    const pairs = _pairs(this._list);
    if (this._cnt >= pairs.length)
      return { value: undefined, done: true };
    const [k, v] = pairs[this._cnt++];
    const value = this._kind === 0 ? k
      : this._kind === 1 ? v : [k, v];
    return { value, done: false };
  },
});
Object.defineProperty(_headersIterProto,
  Symbol.iterator, { value() { return this; } });
function _makeHeadersIter(list, kind) {
  const it = Object.create(_headersIterProto);
  it._list = list; it._cnt = 0; it._kind = kind;
  return it;
}

globalThis.Headers = Headers;
