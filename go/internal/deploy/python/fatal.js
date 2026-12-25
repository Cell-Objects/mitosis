export function fatalGate() {
  let error = null;
  const waiting = new Set();
  return {
    get error() {
      return error;
    },
    fail(reason) {
      if (error !== null) return;
      error = reason;
      for (const reject of waiting) reject(reason);
      waiting.clear();
    },
    guard(awaitable) {
      if (error !== null) return Promise.reject(error);
      return new Promise((resolve, reject) => {
        waiting.add(reject);
        Promise.resolve(awaitable)
          .then(resolve, reject)
          .finally(() => waiting.delete(reject));
      });
    },
  };
}
