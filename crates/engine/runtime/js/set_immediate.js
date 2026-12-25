return (() => {
  const setImmediate = (callback, ...args) => {
    if (typeof callback !== "function") {
      const e = new TypeError(
        'The "callback" argument must be of type function');
      e.code = "ERR_INVALID_ARG_TYPE";
      throw e;
    }
    return setTimeout(() => callback(...args), 0);
  };
  return { setImmediate, clearImmediate: (handle) => clearTimeout(handle) };
})()
