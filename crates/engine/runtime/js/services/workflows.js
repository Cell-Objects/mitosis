// Lines that end in "SHIELD" are new or changed by Reactive Technologies LLC,
// Copyright 2026. What is new in them is under the PolyForm Shield License 1.0.0
// only: see LICENSE at the top of the repository. The other lines stay under the
// licenses that NOTICE and THIRD-PARTY-NOTICES.txt name.

function __workflowsService() { // SHIELD
  const __WF_VALUE_CAP = 1 << 20;
  const __WF_MAX_STEPS = 10000; // SHIELD
  const __WF_MAX_BYTES = 1e9; // SHIELD
  const __WF_MAX_EVENTS = 10000; // SHIELD
  const __WF_MAX_TYPES = 100; // SHIELD
  const __WF_NAME_RE = /^[a-zA-Z0-9_][a-zA-Z0-9-_]*$/;
  const __wfError = (message) => new Error("WORKFLOW_ERROR: " + message);
  const __wfNotFound = () => // SHIELD
    __wfError("(instance.not_found) instance does not exist"); // SHIELD
  const __wfNever = new Promise(() => {});
  const __wfTerminal = (status) =>
    status === "complete" || status === "errored" || status === "terminated";
  const __WF_RETRY_LIMIT_CAP = 10000;
  const __WF_STEP_NAME_LIMIT = 256;
  const __WF_MAX_WAIT_MS = 5 * 365 * 86400000; // SHIELD
  const __WF_MIN_EVENT_TIMEOUT_MS = 1000;
  const __WF_RETENTION_MAX_MS = 30 * 86400000;
  const __WF_RETENTION_MS = 7 * 86400000; // SHIELD
  const __WF_LOCATION_HINTS = new Set([
    "wnam", "enam", "sam", "weur", "eeur", "apac", "apac-ne", "apac-se",
    "oc", "afr", "me",
  ]);
  const __WF_STALL_GRACE_MS = 60000;
  const __WF_DELAY_FUNCTION_MS = 5000; // SHIELD
  const __WF_WAIT_UNTIL_MS = 30000; // SHIELD
  const __WF_RUNS_WITHOUT_A_STEP = 6; // SHIELD
  const __WF_TIME_WITHOUT_A_STEP_MS = 600000; // SHIELD
  const __WF_RUN_ENDED = "WORKFLOW_RUN_ENDED"; // SHIELD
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
          "limit of 5 years", // SHIELD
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
          "upstream limit of 5 years", // SHIELD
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
          "upstream allows 1 second to 5 years", // SHIELD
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
      return { successMs: __WF_RETENTION_MS, errorMs: __WF_RETENTION_MS }; // SHIELD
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
        ? __WF_RETENTION_MS // SHIELD
        : __wfRetentionDuration(
          retention.successRetention,
          `${what} successRetention`,
        ),
      errorMs: retention.errorRetention === undefined
        ? __WF_RETENTION_MS // SHIELD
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
    return bytes;
  };
  const __wfCheckValue = (value, what) =>
    __wfCheckEncodedValue(__wfEncodeValue(value, what), what);
  const __wfWords = (read, most) => { // SHIELD
    try { // SHIELD
      return String(read()).slice(0, most); // SHIELD
    } catch { // SHIELD
      return "(an error without words)"; // SHIELD
    } // SHIELD
  }; // SHIELD
  const __wfErrorRecord = (error) => ({
    name: __wfWords(() => error && error.name || "Error", 256), // SHIELD
    message: __wfWords(() => error && error.message || error, 16384), // SHIELD
  }); // SHIELD
  const __WF_ERRORS = new Map([ // SHIELD
    EvalError, RangeError, ReferenceError, SyntaxError, TypeError, URIError, // SHIELD
  ].map((kind) => [kind.name, kind])); // SHIELD
  const __wfReviveError = (record) => {
    const kind = __WF_ERRORS.get(record.name); // SHIELD
    if (kind !== undefined) return new kind(record.message); // SHIELD
    const error = new Error(record.message);
    error.name = record.name;
    return error;
  };
  const __wfLedgerPrefix = (generation) => `__wf.${generation}.`;
  const __wfEventPrefix = (generation, type) => // SHIELD
    __wfLedgerPrefix(generation) + `event.${type}.`; // SHIELD
  const __wfEventsKey = (generation) => __wfLedgerPrefix(generation) + "events"; // SHIELD
  const __wfRetentionMs = (meta, status) =>
    status === "errored" ? meta.retention.errorMs : meta.retention.successMs; // SHIELD
  const __wfFinishRetention = (meta, transaction) => {
    meta.endedMs = Date.now();
    meta.expiresMs = meta.endedMs + __wfRetentionMs(meta, meta.status);
    transaction.setAlarm(meta.expiresMs);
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

  const __wfTimeout = (promise, timeoutMs, run, name, attempt) => // SHIELD
    new Promise((resolve, reject) => {
      const ms = Math.min(timeoutMs, run.leftMs); // SHIELD
      const timer = setTimeout(
        () =>
          reject(new Error(
            ms === timeoutMs // SHIELD
              ? `step ${JSON.stringify(name)} timed out after ${ms} ms (attempt ${attempt})` // SHIELD
              : `step ${JSON.stringify(name)} was stopped after ${Math.round(ms / 1000)} s: ` + // SHIELD
                `a run has ${Math.round(run.wholeMs / 1000)} s on this node (CELLOBJECTS_ALARM_RUN_S)`, // SHIELD
          )),
        ms,
      );
      promise.then(
        (value) => { clearTimeout(timer); resolve(value); },
        (error) => { clearTimeout(timer); reject(error); },
      );
    });

  const __wfWithin = (ms, answer) => // SHIELD
    new Promise((resolve, reject) => {
      const timer = setTimeout(
        () => reject(new Error(`no answer within ${ms / 1000} seconds`)), // SHIELD
        ms, // SHIELD
      ); // SHIELD
      Promise.resolve(answer).then(resolve, reject).finally(() => clearTimeout(timer)); // SHIELD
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
          if (name !== "get") { // SHIELD
            driver.mayWrite(); // SHIELD
            if (__sql_database_size(driver.scope) > __WF_MAX_BYTES) { // SHIELD
              throw driver.over(`it has saved more than ${__WF_MAX_BYTES} bytes`); // SHIELD
            } // SHIELD
          } // SHIELD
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
    const frame = (kind, name, body) => { // SHIELD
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
      if (kind !== "sleep" && ++driver.steps > __WF_MAX_STEPS) { // SHIELD
        driver.over(`it has more than ${__WF_MAX_STEPS} steps`); // SHIELD
        return __wfNever; // SHIELD
      } // SHIELD
      const counted = `${kind}.${name}`; // SHIELD
      const count = (driver.counts.get(counted) ?? 0) + 1; // SHIELD
      driver.counts.set(counted, count); // SHIELD
      const ordinal = driver.ordinal = Math.max(driver.ordinal + 1, Date.now()); // SHIELD
      const key = driver.ledgerPrefix + `step.${kind}.${count}.${name}`; // SHIELD
      const look = async () => { // SHIELD
        const meta = await storage.get("__wf.meta");
        if (
          meta === undefined || meta.generation !== driver.generation ||
          __wfTerminal(meta.status) || meta.status === "paused" ||
          meta.status === "waitingForPause"
        ) {
          return { block: Infinity, kind: "pause", ordinal: (await storage.get(key))?.ordinal }; // SHIELD
        }
        return await body(key, count, ordinal);
      };
      return (async () => { // SHIELD
        for (;;) { // SHIELD
          driver.clearStall();
          driver.running += 1;
          let result;
          try {
            result = await look(); // SHIELD
          } finally { // SHIELD
            driver.running -= 1;
            driver.clearStall();
            driver.check();
          }
          if (result.block === undefined) return result.value; // SHIELD
          await new Promise((wake) => { // SHIELD
            driver.blocked.push({
              at: result.block,
              kind: result.kind, // SHIELD
              ordinal: result.ordinal ?? ordinal, // SHIELD
              wake, // SHIELD
            }); // SHIELD
          }); // SHIELD
        } // SHIELD
      })(); // SHIELD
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
      return frame("do", name, async (key, count, ordinal) => { // SHIELD
        const record = await storage.get(key); // SHIELD
        if (record !== undefined && record.status === "completed") {
          return { value: record.value };
        }
        if (record !== undefined && record.status === "failed") {
          throw __wfReviveError(record.error);
        }
        if (record !== undefined && record.nextAt > Date.now()) {
          return { block: record.nextAt, kind: "retry" };
        }
        const cut = record?.status === "running"; // SHIELD
        const attempt = cut ? record.attempt : (record?.attempt ?? 0) + 1; // SHIELD
        const cuts = (record?.cuts ?? 0) + (cut ? 1 : 0); // SHIELD
        const historyOrdinal = record?.ordinal ?? ordinal;
        const retries = { // SHIELD
          ...(config.retries ?? { limit: 5, delay: 10000 }), // SHIELD
          backoff: config.retries?.backoff ?? "exponential", // SHIELD
        };
        const timeout = config.timeout ?? "10 minutes";
        const timeoutMs = __wfDuration(
          timeout,
          `the timeout of step ${JSON.stringify(name)}`,
        );
        const contextRetries = typeof retries.delay === "function"
          ? { limit: retries.limit, backoff: retries.backoff } // SHIELD
          : retries;
        const context = {
          step: { name, count },
          attempt,
          config: { retries: contextRetries, timeout },
        };
        let begun;
        const ended = (outcome, at) => // SHIELD
          __wf_trace( // SHIELD
            driver.scope, // SHIELD
            cut ? "workflow.attempt.cut" : "workflow.attempt.end", // SHIELD
            { begun, step: name, count, attempt, outcome, at }, // SHIELD
          ); // SHIELD
        const failed = async (error) => { // SHIELD
          const permanent = error instanceof NonRetryableError ||
            (error !== null && typeof error === "object" &&
              (error.name === "NonRetryableError" || error.__wfPermanent === true)) ||
            attempt > retries.limit;
          if (permanent) {
            const record = __wfErrorRecord(error); // SHIELD
            await storage.put(key, {
              kind: "do",
              status: "failed",
              error: record, // SHIELD
              ordinal: historyOrdinal,
            });
            ended("failed"); // SHIELD
            const given = __wfReviveError(record); // SHIELD
            try { given.stack = error.stack ?? given.stack; } catch {} // SHIELD
            throw given; // SHIELD
          } // SHIELD
          const factor = retries.backoff === "exponential"
            ? 2 ** (attempt - 1)
            : retries.backoff === "linear"
            ? attempt
            : 1;
          const retry = async (delay, provisional = false) => { // SHIELD
            const base = __wfDuration(
              delay,
              `the retry delay of step ${JSON.stringify(name)}`,
            );
            const nextAt = Date.now() + (Math.min(base * factor, __WF_MAX_WAIT_MS) || 0); // SHIELD
            await storage.put(key, {
              kind: "do",
              status: "retrying",
              attempt,
              cuts,
              nextAt,
              ordinal: historyOrdinal,
            });
            if (!provisional) ended("retry", nextAt); // SHIELD
            return { block: nextAt, kind: "retry" };
          };
          if (typeof retries.delay !== "function") return await retry(retries.delay); // SHIELD
          await retry(10000, true); // SHIELD
          let delay; // SHIELD
          try { // SHIELD
            delay = await __wfWithin( // SHIELD
              __WF_DELAY_FUNCTION_MS, // SHIELD
              __wfEnterStep(name, () => retries.delay({ ctx: context, error })), // SHIELD
            ); // SHIELD
            __wfDuration(delay, "what it returned"); // SHIELD
          } catch (reason) { // SHIELD
            const failure = new Error( // SHIELD
              `The delay function for step ${JSON.stringify(name)} failed: ` + // SHIELD
                String(reason && reason.message || reason), // SHIELD
            );
            await storage.put(key, {
              kind: "do",
              status: "failed",
              error: __wfErrorRecord(failure), // SHIELD
              ordinal: historyOrdinal,
            });
            ended("failed"); // SHIELD
            throw failure;
          }
          return await retry(delay); // SHIELD
        }; // SHIELD
        if (cut) { // SHIELD
          const error = new Error("Attempt failed due to internal workflows error"); // SHIELD
          error.name = "WorkflowInternalError"; // SHIELD
          return await failed(error); // SHIELD
        } // SHIELD
        if (driver.finished) return { block: Infinity }; // SHIELD
        const run = __wf_run(driver.scope); // SHIELD
        const enough = driver.begun // SHIELD
          ? !run.leaving && run.leftMs >= Math.min(timeoutMs, run.stepMs * 0.9) // SHIELD
          : run.leftMs >= run.stepMs * 0.1; // SHIELD
        if (!enough) { // SHIELD
          if (!driver.handsOver) { // SHIELD
            driver.handsOver = true; // SHIELD
            __wf_trace(driver.scope, "workflow.run.hands_over", { // SHIELD
              step: name, // SHIELD
              count, // SHIELD
              left: run.leftMs, // SHIELD
              reason: driver.begun && run.leaving ? "new_version" : "time", // SHIELD
            }); // SHIELD
          } // SHIELD
          return { block: Infinity }; // SHIELD
        } // SHIELD
        if (cuts > 1) driver.alone ??= key; // SHIELD
        const crowded = driver.alone !== undefined && // SHIELD
          (driver.alone !== key || driver.live.size > 0); // SHIELD
        if (crowded || driver.live.has(key)) { // SHIELD
          return { block: Infinity, kind: "turn" }; // SHIELD
        } // SHIELD
        const first = !driver.begun; // SHIELD
        driver.begun = true; // SHIELD
        __invocation_begin(); // SHIELD
        let called; // SHIELD
        const over = () => { // SHIELD
          driver.live.delete(key); // SHIELD
          if (driver.alone === key) driver.alone = undefined; // SHIELD
          driver.wake((step) => step.kind === "turn"); // SHIELD
        }; // SHIELD
        try { // SHIELD
          storage.transactionSync(() => {
            storage.kv.put(key, {
              kind: "do",
              status: "running",
              attempt,
              cuts,
              ordinal: historyOrdinal,
            });
            if (first) {
              const meta = storage.kv.get("__wf.meta"); // SHIELD
              if (meta?.generation === driver.generation) { // SHIELD
                delete meta.withoutStep; // SHIELD
                storage.kv.put("__wf.meta", meta); // SHIELD
              } // SHIELD
            } // SHIELD
          }); // SHIELD
          begun = __wf_trace( // SHIELD
            driver.scope, // SHIELD
            "workflow.attempt.begin", // SHIELD
            { step: name, count, attempt }, // SHIELD
          ); // SHIELD
          called = __wfEnterStep(name, async () => callback(context)); // SHIELD
          driver.live.add(key); // SHIELD
          let value = await __wfTimeout(called, timeoutMs, run, name, attempt); // SHIELD
          if (value !== undefined) {
            value = __sc_decode( // SHIELD
              __wfCheckValue(value, `the return value of step ${JSON.stringify(name)}`), // SHIELD
            );
          }
          await storage.put(key, {
            kind: "do",
            status: "completed",
            value,
            ordinal: historyOrdinal,
          });
          ended("completed"); // SHIELD
          return { value };
        } catch (error) {
          if (driver.storageFailure !== undefined) throw error; // SHIELD
          __invocation_failed(); // SHIELD
          return await failed(error); // SHIELD
        } finally { // SHIELD
          called?.then(over, over); // SHIELD
        } // SHIELD
      }); // SHIELD
    }; // SHIELD
    const traceWait = (event, about) => // SHIELD
      __wf_trace(driver.scope, "workflow.wait." + event, about); // SHIELD
    const sleepUntilDeadline = (name, key, count, ordinal, deadline) => (async () => { // SHIELD
      const record = await storage.get(key); // SHIELD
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
              "above the upstream limit of 5 years", // SHIELD
          );
        }
        await storage.put(key, {
          kind: "sleep",
          status: "sleeping",
          deadline: at,
          ordinal: historyOrdinal,
        });
        traceWait("begin", { kind: "sleep", step: name, count, at }); // SHIELD
      }
      if (at <= Date.now()) {
        await storage.put(key, {
          kind: "sleep",
          status: "completed",
          ordinal: historyOrdinal,
        });
        traceWait("end", { kind: "sleep", step: name, count, outcome: "over" }); // SHIELD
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
        return frame("sleep", name, (key, count, ordinal) => // SHIELD
          sleepUntilDeadline(
            name,
            key,
            count,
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
        return frame("sleep", name, (key, count, ordinal) => // SHIELD
          sleepUntilDeadline(name, key, count, ordinal, () => { // SHIELD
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
        return frame("event", name, async (key, count, ordinal) => { // SHIELD
          let record = await storage.get(key); // SHIELD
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
            traceWait("begin", { kind: "event", step: name, count, at: record.deadline }); // SHIELD
          }
          const consumed = storage.transactionSync(() => {
            const current = storage.kv.get(key); // SHIELD
            if (current !== undefined && current.status === "completed") {
              return { value: current.value };
            }
            if (current !== undefined && current.status === "failed") {
              throw __wfReviveError(current.error);
            }
            for (const [eventKey, event] of storage.kv.list({
              prefix: __wfEventPrefix(driver.generation, current.type), // SHIELD
              limit: 1, // SHIELD
            })) { // SHIELD
              if (event.timestampMs > current.deadline) continue; // SHIELD
              const value = {
                payload: event.payload,
                timestamp: new Date(event.timestampMs),
                type: event.type,
              };
              storage.kv.delete(eventKey);
              const eventsKey = __wfEventsKey(driver.generation); // SHIELD
              const events = storage.kv.get(eventsKey); // SHIELD
              storage.kv.put(eventsKey, { ...events, waiting: events.waiting - 1 }); // SHIELD
              storage.kv.put(key, {
                kind: "event",
                status: "completed",
                value,
                ordinal: current.ordinal,
              });
              return { value };
            }
          });
          if (consumed !== undefined) { // SHIELD
            traceWait("end", { kind: "event", step: name, count, outcome: "came" }); // SHIELD
            return consumed; // SHIELD
          } // SHIELD
          if (record.deadline > Date.now()) { // SHIELD
            return { block: record.deadline, kind: "event", ordinal: record.ordinal }; // SHIELD
          } // SHIELD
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
          traceWait("end", { kind: "event", step: name, count, outcome: "timed_out" }); // SHIELD
          throw error; // SHIELD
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
    _endRun() {
      if (this._running) this._state.abort(new Error(__WF_RUN_ENDED)); // SHIELD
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
            `(instance.already_exists) instance ${JSON.stringify(instanceId)} already ` + // SHIELD
              `exists with status ${JSON.stringify(meta.status)}`, // SHIELD
          );
        }
        const generation = crypto.randomUUID();
        transaction.kv.put("__wf.meta", {
          workflowName,
          instanceId,
          retention,
          ...(locationHint === undefined ? {} : { locationHint }),
          generation,
          createdMs: Date.now(),
          status: "queued",
        });
        if (params !== undefined) transaction.kv.put("__wf.params", params); // SHIELD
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
      if (meta === undefined) throw __wfNotFound(); // SHIELD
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
      if (!deleted) throw __wfNotFound(); // SHIELD
      this._endRun(); // SHIELD
    }
    async __wfPause() {
      const storage = this._state.storage;
      transactionSync(storage, (transaction) => {
        const meta = transaction.kv.get("__wf.meta");
        if (meta === undefined) throw __wfNotFound(); // SHIELD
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
        if (meta === undefined) throw __wfNotFound(); // SHIELD
        if (meta.status === "waitingForPause") {
          meta.status = "running";
          transaction.kv.put("__wf.meta", meta);
          transaction.setAlarm(Date.now());
          return;
        }
        if (meta.status !== "paused") return; // SHIELD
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
        delete meta.withoutStep; // SHIELD
        meta.status = "queued";
        transaction.kv.put("__wf.meta", meta);
        transaction.setAlarm(Date.now());
      });
      this._eventCame?.(); // SHIELD
    }
    async __wfRestart(options) {
      const checked = __wfRestartOptions(options);
      const storage = this._state.storage;
      transactionSync(storage, (transaction) => {
        const meta = transaction.kv.get("__wf.meta");
        if (meta === undefined) throw __wfNotFound(); // SHIELD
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
            const [, kind, name] = /^step\.(\w+)\.\d+\.(.*)$/s.exec(key.slice(oldPrefix.length)); // SHIELD
            if (kind !== expectedKind || name !== checked.from.name) continue; // SHIELD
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
            const runs = record.kind === "do" && record.status === "running"; // SHIELD
            if (Number.isInteger(record.ordinal) && record.ordinal < targetOrdinal && !runs) { // SHIELD
              transaction.kv.put(newPrefix + key.slice(oldPrefix.length), record);
            }
          }
        }
        for (const [key] of transaction.kv.list({ prefix: oldPrefix })) {
          transaction.kv.delete(key);
        }
        meta.generation = generation;
        meta.status = "queued";
        delete meta.withoutStep; // SHIELD
        delete meta.pausedMs;
        delete meta.output;
        delete meta.error;
        transaction.kv.put("__wf.meta", meta);
        transaction.setAlarm(Date.now());
      });
      this._endRun(); // SHIELD
    }
    async __wfTerminate() {
      const storage = this._state.storage;
      transactionSync(storage, (transaction) => {
        const meta = transaction.kv.get("__wf.meta");
        if (meta === undefined) throw __wfNotFound(); // SHIELD
        if (__wfTerminal(meta.status)) {
          throw __wfError(
            `cannot terminate an instance with status ${JSON.stringify(meta.status)}`,
          );
        }
        meta.status = "terminated";
        __wfFinishRetention(meta, transaction);
        transaction.kv.put("__wf.meta", meta);
      });
      this._endRun(); // SHIELD
    }
    async __wfSendEvent(options) {
      const storage = this._state.storage;
      const { type, payload } = __wfEventOptions(options);
      transactionSync(storage, (transaction) => {
        const meta = transaction.kv.get("__wf.meta");
        if (meta === undefined) throw __wfNotFound(); // SHIELD
        if (__wfTerminal(meta.status)) {
          throw __wfError(
            `cannot send an event to an instance with status ${JSON.stringify(meta.status)}`,
          );
        }
        const eventsKey = __wfEventsKey(meta.generation); // SHIELD
        const { next, waiting } = transaction.kv.get(eventsKey) ?? { next: 0, waiting: 0 }; // SHIELD
        const prefix = __wfEventPrefix(meta.generation, type); // SHIELD
        if (waiting >= __WF_MAX_EVENTS || // SHIELD
            __sql_database_size(__storageScope(storage)) > __WF_MAX_BYTES / 2 && // SHIELD
              (waiting >= __WF_MAX_TYPES || [...transaction.kv.list({ prefix, limit: 1 })].length > 0)) { // SHIELD
          throw __wfError(
            "the instance takes no more events before its steps have taken some: " + // SHIELD
              `${waiting} wait (at most ${__WF_MAX_EVENTS}; when the instance has saved ` + // SHIELD
              `more than ${__WF_MAX_BYTES / 2} bytes, one of a type and ${__WF_MAX_TYPES} together)`, // SHIELD
          ); // SHIELD
        } // SHIELD
        transaction.kv.put(eventsKey, { next: next + 1, waiting: waiting + 1 }); // SHIELD
        transaction.kv.put( // SHIELD
          prefix + String(next).padStart(9, "0"), // SHIELD
          { type, payload, timestampMs: Date.now() }, // SHIELD
        );
        if (meta.status !== "paused" && meta.status !== "waitingForPause") {
          transaction.setAlarm(Date.now());
        }
      });
      this._eventCame?.(); // SHIELD
    }
    async alarm() {
      const storage = this._state.storage;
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
      this._running = true; // SHIELD
      const scope = __storageScope(storage); // SHIELD
      const begun = __wf_trace(scope, "workflow.run.begin", { // SHIELD
        workflow: meta.workflowName, // SHIELD
        instance: meta.instanceId, // SHIELD
      }); // SHIELD
      let outcome = "failed"; // SHIELD
      try { // SHIELD
        try { // SHIELD
          await this._drive(meta); // SHIELD
          outcome = this._status; // SHIELD
        } finally { // SHIELD
          __wf_trace(scope, "workflow.run.end", { begun, outcome }); // SHIELD
        } // SHIELD
        await this._workLeft(); // SHIELD
      } catch (error) {
        this._forgetRun(meta); // SHIELD
        throw error; // SHIELD
      } finally { // SHIELD
        this._running = false; // SHIELD
      } // SHIELD
    } // SHIELD
    async _workLeft() { // SHIELD
      const until = Date.now() + // SHIELD
        Math.min(__WF_WAIT_UNTIL_MS, __wf_run(__storageScope(this._state.storage)).leftMs); // SHIELD
      for (;;) { // SHIELD
        const work = __wait_until_take(); // SHIELD
        if (work.length === 0) return; // SHIELD
        try { // SHIELD
          await __wfWithin(until - Date.now(), Promise.allSettled(work)); // SHIELD
        } catch { // SHIELD
          return; // SHIELD
        } // SHIELD
      } // SHIELD
    } // SHIELD
    _forgetRun(meta) { // SHIELD
      try { // SHIELD
        transactionSync(this._state.storage, (transaction) => {
          const current = transaction.kv.get("__wf.meta");
          if (current?.generation !== meta.generation || // SHIELD
              current.withoutStep === undefined) return; // SHIELD
          if (meta.withoutStep === undefined) delete current.withoutStep; // SHIELD
          else current.withoutStep = meta.withoutStep; // SHIELD
          transaction.kv.put("__wf.meta", current);
        });
      } catch {}
    }
    async _drive(meta) {
      const storage = this._state.storage;
      const settle = (mutate) => transactionSync(storage, (transaction) => {
        const current = transaction.kv.get("__wf.meta");
        this._status = current?.status ?? "deleted"; // SHIELD
        if (current === undefined || __wfTerminal(current.status) ||
            current.generation !== meta.generation) return false;
        mutate(current, transaction);
        transaction.kv.put("__wf.meta", current);
        this._status = current.status; // SHIELD
        return true; // SHIELD
      }); // SHIELD
      const fail = (error) => { // SHIELD
        const failed = settle((current, transaction) => { // SHIELD
          current.status = "errored";
          current.error = error; // SHIELD
          __wfFinishRetention(current, transaction);
        });
        if (!failed) return; // SHIELD
        try { // SHIELD
          console.error(
            `Workflow ${meta.workflowName}, instance ${meta.instanceId}, failed: ` + // SHIELD
              `${error.name}: ${error.message}`.slice(0, 500), // SHIELD
          ); // SHIELD
        } catch {} // SHIELD
      }; // SHIELD
      const className = __cell.workflows[meta.workflowName];
      const cls = className === undefined ? undefined : __cf.exports[className];
      if (typeof cls !== "function" ||
          typeof (cls.prototype && cls.prototype.run) !== "function") {
        fail({
          name: "Error",
          message: className === undefined
            ? `workflow ${JSON.stringify(meta.workflowName)} is not declared ` +
              "in this deployment's `workflows`"
            : `workflow class ${JSON.stringify(className)} is not a module ` +
              "export with a run() method; export it and extend " +
              "WorkflowEntrypoint",
        });
        return;
      }
      const driver = {
        storage: undefined,
        scope: __storageScope(storage), // SHIELD
        begun: false, // SHIELD
        alone: undefined, // SHIELD
        live: new Set(), // SHIELD
        handsOver: false, // SHIELD
        storageFailure: undefined,
        generation: meta.generation,
        ledgerPrefix: __wfLedgerPrefix(meta.generation),
        counts: new Map(),
        steps: 0,
        ordinal: 0,
        running: 0,
        blocked: [],
        finished: false,
        checkQueued: false,
        eventCame: false, // SHIELD
        wakeTimer: undefined, // SHIELD
        stallTimer: undefined,
        clearStall() {
          if (this.stallTimer !== undefined) {
            clearTimeout(this.stallTimer);
            this.stallTimer = undefined;
          }
        },
      };
      driver.storage = __wfTrackStorageFailures(storage, driver);
      driver.mayWrite = () => { // SHIELD
        if (driver.storageFailure !== undefined) throw driver.storageFailure; // SHIELD
      }; // SHIELD
      const outcome = new Promise((resolve) => {
        driver.finish = (result) => {
          if (driver.finished) return;
          driver.finished = true;
          driver.clearStall();
          clearTimeout(driver.wakeTimer); // SHIELD
          resolve(result);
        };
      });
      driver.over = (why) => { // SHIELD
        const error = __wfError(`the instance has reached a limit: ${why}`); // SHIELD
        driver.finish({ kind: "error", error }); // SHIELD
        return error;
      };
      driver.wake = (these) => { // SHIELD
        const woken = driver.blocked.filter(these); // SHIELD
        driver.blocked = driver.blocked.filter((step) => !woken.includes(step)); // SHIELD
        woken.sort((a, b) => a.ordinal - b.ordinal).forEach((step) => step.wake()); // SHIELD
      }; // SHIELD
      driver.wakeDue = () => { // SHIELD
        const { eventCame } = driver; // SHIELD
        driver.eventCame = false; // SHIELD
        driver.wake((step) => // SHIELD
          step.at <= Date.now() || eventCame && ["event", "pause"].includes(step.kind)); // SHIELD
        clearTimeout(driver.wakeTimer); // SHIELD
        const next = Math.min(...driver.blocked.map((step) => step.at)); // SHIELD
        if (next === Infinity) return; // SHIELD
        driver.wakeTimer = setTimeout( // SHIELD
          driver.check, Math.min(next - Date.now(), 2 ** 31 - 1)); // SHIELD
      }; // SHIELD
      const listen = () => { // SHIELD
        new Promise((resolve) => { this._eventCame = resolve; }).then(() => { // SHIELD
          listen(); // SHIELD
          driver.eventCame = true; // SHIELD
          driver.check();
        });
      };
      listen();
      driver.check = () => {
        if (driver.checkQueued || driver.finished) return;
        driver.checkQueued = true;
        setTimeout(() => {
          driver.checkQueued = false;
          if (driver.finished) return;
          if (driver.running !== 0) return driver.wakeDue(); // SHIELD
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
      const { runs: cutRuns, sinceMs } = meta.withoutStep ?? // SHIELD
        { runs: 0, sinceMs: Date.now() }; // SHIELD
      const goesOn = cutRuns < __WF_RUNS_WITHOUT_A_STEP || // SHIELD
        Date.now() - sinceMs < __WF_TIME_WITHOUT_A_STEP_MS; // SHIELD
      if (!goesOn) { // SHIELD
        fail(__wfErrorRecord(__wfError( // SHIELD
          `run() was interrupted ${cutRuns} times before it reached a step; ` + // SHIELD
            "put long work into step.do", // SHIELD
        ))); // SHIELD
        return; // SHIELD
      } // SHIELD
      if ( // SHIELD
        !settle((current) => { // SHIELD
          current.withoutStep = { runs: cutRuns + 1, sinceMs }; // SHIELD
          current.status = "running";
        })
      ) {
        return;
      }
      const params = await storage.get("__wf.params"); // SHIELD
      const step = __wfMakeStep(driver);
      const event = {
        payload: params ?? {}, // SHIELD
        timestamp: new Date(meta.createdMs),
        instanceId: meta.instanceId,
        workflowName: meta.workflowName,
      };
      const ctx = {
        waitUntil: __registerWaitUntil,
        passThroughOnException() {},
        props: {},
        get exports() { return __ctxExports(); },
      };
      (async () => new cls(ctx, __cell.env).run(event, step))().then(
        (value) => driver.finish({ kind: "complete", value }),
        (error) => driver.finish({ kind: "error", error }),
      );
      let result = await outcome;
      driver.mayWrite(); // SHIELD
      const currentMeta = await storage.get("__wf.meta");
      if (
        currentMeta !== undefined &&
        currentMeta.generation === meta.generation &&
        currentMeta.status === "waitingForPause"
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
        const atOnce = driver.blocked.some((entry) => entry.at === Infinity); // SHIELD
        let at = atOnce ? Date.now() : Math.min(...driver.blocked.map((entry) => entry.at)); // SHIELD
        const nudge = await storage.getAlarm();
        if (nudge !== null) at = Math.min(at, nudge);
        settle((current, transaction) => {
          current.status = atOnce ? "running" : "waiting"; // SHIELD
          if (!atOnce || driver.begun) delete current.withoutStep; // SHIELD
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
      fail(__wfErrorRecord(result.error)); // SHIELD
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

  const __wfEnding = (call) => // SHIELD
    call.catch((error) => { // SHIELD
      if (!String(error && error.message || error).includes(__WF_RUN_ENDED)) throw error; // SHIELD
    }); // SHIELD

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
      await __wfEnding(this._stub.__wfTerminate()); // SHIELD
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
      await __wfEnding(this._stub.__wfRestart(__wfRestartOptions(options))); // SHIELD
    } // SHIELD
    async delete() {
      await __wfEnding(this._stub.__wfDelete()); // SHIELD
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
    async create(options) { // SHIELD
      return await this._create(__wfCreateOptions(options ?? {}, "create()"), false); // SHIELD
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
          .includes("(instance.not_found)"); // SHIELD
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
}
