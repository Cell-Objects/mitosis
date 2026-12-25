function kvService(host) {
  const __cellSweepBatch = (storage, select, reclaim, limit) => {
    let processed = 0;
    storage.transactionSync(() => {
      const rows = select(limit);
      if (rows.length > limit) throw new Error("a cell sweep exceeded its row bound");
      for (const row of rows) {
        reclaim(row);
        processed += 1;
      }
    });
    return processed;
  };

  const __KV_TABLE = "__kv";
  const __KV_META_TABLE = "__kv_meta";

  const __kvError = (message) => new Error("KV_ERROR: " + String(message));

  const __kvOperatorValue = (value) => {
    const bytes = value instanceof Uint8Array ? value : new Uint8Array(value);
    return bytes.byteLength > __kvLimits().maxInlineValueBytes
      ? { value: host.btoa(bytes), valueEncoding: "base64" }
      : { value: [...bytes] };
  };

  const __kvDigest = async (bytes) => {
    const hash = new Uint8Array(await crypto.subtle.digest("SHA-256", bytes));
    let out = "";
    for (const byte of hash) out += byte.toString(16).padStart(2, "0");
    return out;
  };

  const __kvPrefixUpperBound = (prefix) => {
    if (/[\uD800-\uDBFF](?![\uDC00-\uDFFF])|(?<![\uD800-\uDBFF])[\uDC00-\uDFFF]/.test(prefix)) {
      return null;
    }
    const points = Array.from(prefix);
    while (points.length > 0) {
      const code = points.pop().codePointAt(0);
      if (code >= 0x10FFFF) continue;
      const next = code + 1 === 0xD800 ? 0xE000 : code + 1;
      return points.join("") + String.fromCodePoint(next);
    }
    return null;
  };

  const __kvReportListPlan = (sql, query, params) => {
    if (typeof __test_kv_list_plan !== "function") return;
    const plan = sql.exec(`EXPLAIN QUERY PLAN ${query}`, ...params)
      .toArray()
      .map((row) => row.detail)
      .join("; ");
    __test_kv_list_plan(plan);
  };

  class __KvNamespaceCell extends host.DurableObject {
    constructor(ctx, env) {
      super(ctx, env);
      this._ready = false;
      this._pending = new Set();
      this._blobProtocolTail = Promise.resolve();
    }

    async _withBlobProtocol(operation) {
      const previous = this._blobProtocolTail;
      let release;
      this._blobProtocolTail = new Promise((resolve) => {
        release = resolve;
      });
      await previous;
      try {
        return await operation();
      } finally {
        release();
      }
    }

    async _armBlobSweep() {
      this._open().exec(
        `INSERT INTO ${__KV_META_TABLE} (name, value) VALUES ('blob-sweep-due', 1)
         ON CONFLICT(name) DO UPDATE SET value = excluded.value`,
      );
      const now = Date.now();
      const deadline = now + __kvLimits().blobSweepMs;
      const armed = await this.ctx.storage.getAlarm();
      if (armed === null || armed <= now || armed > deadline) {
        await this.ctx.storage.setAlarm(deadline);
      }
    }

    _blobSweepDue() {
      return this._open().exec(
        `SELECT 1 AS due FROM ${__KV_META_TABLE}
          WHERE name = 'blob-sweep-due' AND value = 1`,
      ).toArray().length > 0;
    }

    _clearBlobSweepDue() {
      this._open().exec(
        `DELETE FROM ${__KV_META_TABLE} WHERE name = 'blob-sweep-due'`,
      );
    }

    _open() {
      if (this._ready) return this.ctx.storage.sql;
      const sql = this.ctx.storage.sql;
      if (__kvLimits().legacySchema) {
        sql.exec(
          `CREATE TABLE IF NOT EXISTS ${__KV_TABLE} (
             name TEXT PRIMARY KEY,
             value BLOB,
             tag TEXT NOT NULL,
             metadata TEXT,
             expires_at INTEGER
           ) WITHOUT ROWID`,
        );
        sql.exec(
          `INSERT OR IGNORE INTO ${__KV_TABLE}
             (name, value, tag, metadata, expires_at)
           VALUES ('before-upgrade', CAST('legacy' AS BLOB), 'text', NULL, NULL)`,
        );
      }
      sql.exec(
        `CREATE TABLE IF NOT EXISTS ${__KV_TABLE} (
           name TEXT PRIMARY KEY,
           value BLOB,
           blob_id TEXT,
           size INTEGER NOT NULL,
           tag TEXT NOT NULL,
           metadata TEXT,
           expires_at INTEGER
         ) WITHOUT ROWID`,
      );
      const columns = new Set(
        sql.exec(`PRAGMA table_info(${__KV_TABLE})`).toArray().map((row) => row.name),
      );
      if (!columns.has("blob_id")) {
        sql.exec(`ALTER TABLE ${__KV_TABLE} ADD COLUMN blob_id TEXT`);
      }
      if (!columns.has("size")) {
        sql.exec(
          `ALTER TABLE ${__KV_TABLE}
             ADD COLUMN size INTEGER NOT NULL DEFAULT 0`,
        );
        sql.exec(`UPDATE ${__KV_TABLE} SET size = LENGTH(value)`);
      }
      sql.exec(
        `CREATE INDEX IF NOT EXISTS ${__KV_TABLE}_expires
           ON ${__KV_TABLE} (expires_at) WHERE expires_at IS NOT NULL`,
      );
      sql.exec(
        `CREATE TABLE IF NOT EXISTS ${__KV_META_TABLE} (
           name TEXT PRIMARY KEY,
           value INTEGER NOT NULL
         ) WITHOUT ROWID`,
      );
      this._ready = true;
      return sql;
    }

    async __kvGet({ keys, withMetadata, withExpiration = false, now }) {
      const sql = this._open();
      const out = [];
      for (const key of keys) {
        const row = sql.exec(
          `SELECT value, blob_id, tag, metadata, expires_at FROM ${__KV_TABLE}
            WHERE name = ? AND (expires_at IS NULL OR expires_at > ?)`,
          key,
          now,
        ).toArray()[0];
        if (row === undefined) {
          out.push({ key, found: false });
          continue;
        }
        let value = row.value;
        if (row.blob_id !== null && row.blob_id !== undefined) {
          const blob = await host.blob(this, { mode: "get", reference: row.blob_id });
          if (!blob.found) {
            throw __kvError(
              `the value for ${JSON.stringify(key)} is missing from the fleet ` +
                `bucket (blob ${row.blob_id})`,
            );
          }
          value = new Uint8Array(blob.value);
        }
        const entry = { key, found: true, value, tag: row.tag };
        if (withMetadata) entry.metadata = row.metadata ?? null;
        if (withExpiration) entry.expiration = row.expires_at ?? null;
        out.push(entry);
      }
      return out;
    }

    async _store(value) {
      if (value.byteLength <= __kvLimits().maxInlineValueBytes) {
        return { value, blobId: null };
      }
      const digest = await __kvDigest(value);
      await this._armBlobSweep();
      const { reference } = await host.blob(this, { mode: "prepare", digest });
      this._pending.add(reference);
      try {
        await host.blob(this, { mode: "put", reference }, value);
        if (
          __kvLimits().raceSweepPut && this._testSweepMarked &&
          !this._testSweepFinished
        ) {
          await new Promise((resolve) => {
            this._testResumePut = resolve;
          });
        }
        if (__kvLimits().failAfterBlobWrite) {
          throw __kvError("CELLOBJECTS_TEST_KV_FAIL_AFTER_BLOB_WRITE");
        }
        return { value: null, blobId: reference };
      } catch (error) {
        this._pending.delete(reference);
        throw error;
      }
    }

    async __kvPut({ entries }) {
      if (
        __kvLimits().raceSweepPut &&
        entries.some((entry) =>
          entry.value.byteLength > __kvLimits().maxInlineValueBytes
        )
      ) {
        if (!this._testSweepMarked || this._testPutAttempted === undefined) {
          throw __kvError("the test blob sweep did not reach its mark snapshot");
        }
        this._testPutAttempted();
        this._testPutAttempted = undefined;
      }
      return this._withBlobProtocol(() => this._putLocked(entries));
    }

    async _putLocked(entries) {
      const sql = this._open();
      const replacesBlob = entries.some((entry) =>
        sql.exec(
          `SELECT 1 AS found FROM ${__KV_TABLE}
            WHERE name = ? AND blob_id IS NOT NULL`,
          entry.key,
        ).toArray().length > 0
      );
      if (replacesBlob) await this._armBlobSweep();
      const stored = [];
      try {
        for (const entry of entries) {
          stored.push({ entry, ...(await this._store(entry.value)) });
        }
        this.ctx.storage.transactionSync(() => {
          for (const { entry, value, blobId } of stored) {
            sql.exec(
              `INSERT INTO ${__KV_TABLE}
                 (name, value, blob_id, size, tag, metadata, expires_at)
                 VALUES (?, ?, ?, ?, ?, ?, ?)
               ON CONFLICT(name) DO UPDATE SET
                 value = excluded.value,
                 blob_id = excluded.blob_id,
                 size = excluded.size,
                 tag = excluded.tag,
                 metadata = excluded.metadata,
                 expires_at = excluded.expires_at`,
              entry.key,
              value,
              blobId,
              entry.value.byteLength,
              entry.tag,
              entry.metadata ?? null,
              entry.expiresAt ?? null,
            );
          }
        });
      } finally {
        for (const { blobId } of stored) {
          if (blobId !== null) this._pending.delete(blobId);
        }
      }
      if (entries.some((entry) => entry.expiresAt !== null && entry.expiresAt !== undefined)) {
        await this._rearm();
      }
    }

    async __kvDelete({ keys }) {
      return this._withBlobProtocol(() => this._deleteLocked(keys));
    }

    async _deleteLocked(keys) {
      const sql = this._open();
      const removesBlob = keys.some((key) =>
        sql.exec(
          `SELECT 1 AS found FROM ${__KV_TABLE}
            WHERE name = ? AND blob_id IS NOT NULL`,
          key,
        ).toArray().length > 0
      );
      if (removesBlob) await this._armBlobSweep();
      this.ctx.storage.transactionSync(() => {
        for (const key of keys) {
          sql.exec(`DELETE FROM ${__KV_TABLE} WHERE name = ?`, key);
        }
      });
    }

    async _rearm() {
      if (__kvLimits().sweepDisabled) return;
      const sql = this._open();
      const row = sql.exec(
        `SELECT MIN(expires_at) AS next FROM ${__KV_TABLE} WHERE expires_at IS NOT NULL`,
      ).toArray()[0];
      const next = row === undefined ? null : row.next;
      const blobDue = this._blobSweepDue();
      if ((next === null || next === undefined) && !blobDue) {
        await this.ctx.storage.deleteAlarm();
        return;
      }
      const now = Date.now();
      const deadlines = [];
      if (next !== null && next !== undefined) {
        deadlines.push(Math.max(next, now + 1));
      }
      if (blobDue) deadlines.push(now + __kvLimits().blobSweepMs);
      const deadline = Math.min(...deadlines);
      const armed = await this.ctx.storage.getAlarm();
      if (armed === null || armed <= now || armed > deadline) {
        await this.ctx.storage.setAlarm(deadline);
      }
    }

    _liveBlobs() {
      const rows = this._open().exec(
        `SELECT blob_id FROM ${__KV_TABLE} WHERE blob_id IS NOT NULL`,
      ).toArray();
      return [...new Set([...rows.map((row) => row.blob_id), ...this._pending])];
    }

    async alarm() {
      const removed = await this._withBlobProtocol(async () => {
        const now = Date.now();
        const expiresBlob = this._open().exec(
          `SELECT 1 AS found FROM ${__KV_TABLE}
            WHERE expires_at IS NOT NULL AND expires_at <= ?
              AND blob_id IS NOT NULL
            LIMIT ?`,
          now,
          __kvLimits().sweepBatchRows,
        ).toArray().length > 0;
        if (expiresBlob) await this._armBlobSweep();

        const { removed } = this.__kvSweep({
          now,
          limit: __kvLimits().sweepBatchRows,
        });
        if (this._blobSweepDue() || __kvLimits().raceSweepPut) {
          const live = this._liveBlobs();
          if (__kvLimits().raceSweepPut && !this._testSweepFinished) {
            const putAttempted = new Promise((resolve) => {
              this._testPutAttempted = resolve;
            });
            this._testSweepMarked = true;
            await putAttempted;
            await new Promise((resolve) => setTimeout(resolve, 100));
          }
          let swept = false;
          try {
            await host.blob(this, { mode: "sweep", live });
            swept = true;
          } catch (error) {
            console.error("kv blob sweep failed:", error);
          } finally {
            if (__kvLimits().raceSweepPut) {
              this._testSweepFinished = true;
              this._testResumePut?.();
              this._testResumePut = undefined;
            }
          }
          if (swept) this._clearBlobSweepDue();
        }
        return removed;
      });
      if (removed >= __kvLimits().sweepBatchRows) {
        await this.ctx.storage.setAlarm(Date.now() + 1);
        return;
      }
      await this._rearm();
    }

    __kvList({ prefix, limit, after, now }) {
      const sql = this._open();
      const upper = __kvPrefixUpperBound(prefix);
      const start = after ? "name > ?" : "name >= ?";
      const params = [after ? after : prefix];
      if (upper !== null) params.push(upper);
      if (prefix !== "") params.push(Array.from(prefix).length, prefix);
      const query = `SELECT name, metadata, expires_at FROM ${__KV_TABLE}
          WHERE ${start}
            ${upper === null ? "" : "AND name < ?"}
            ${prefix === "" ? "" : "AND substr(name, 1, ?) = ?"}
            AND (expires_at IS NULL OR expires_at > ?)
          ORDER BY name
          LIMIT ?`;
      params.push(now, limit + 1);
      __kvReportListPlan(sql, query, params);
      const rows = sql.exec(query, ...params).toArray();
      const complete = rows.length <= limit;
      const page = complete ? rows : rows.slice(0, limit);
      return {
        keys: page.map((row) => ({
          name: row.name,
          metadata: row.metadata ?? null,
          expiration: row.expires_at ?? null,
        })),
        complete,
      };
    }

    __kvMetrics({ now }) {
      const sql = this._open();
      const row = sql.exec(
        `SELECT COUNT(*) AS count,
                COALESCE(SUM(size), 0) AS bytes
           FROM ${__KV_TABLE}
          WHERE expires_at IS NULL OR expires_at > ?`,
        now,
      ).toArray()[0];
      return { count: row.count, bytes: row.bytes };
    }

    __kvSweep({ now, limit }) {
      const sql = this._open();
      const removed = __cellSweepBatch(
        this.ctx.storage,
        (bound) => sql.exec(
          `SELECT name FROM ${__KV_TABLE}
            WHERE expires_at IS NOT NULL AND expires_at <= ?
            ORDER BY expires_at
            LIMIT ?`,
          now,
          bound,
        ).toArray(),
        (row) => {
          sql.exec(`DELETE FROM ${__KV_TABLE} WHERE name = ?`, row.name);
        },
        limit,
      );
      return { removed };
    }

    async fetch(request) {
      let body;
      try {
        body = await request.json();
      } catch {
        return Response.json({ error: "KV_ERROR: invalid request body" }, { status: 400 });
      }
      const now = Date.now();
      try {
        let result;
        switch (body.op) {
          case "get": {
            const [row] = await this.__kvGet({
              keys: [String(body.key)],
              withMetadata: true,
              withExpiration: true,
              now,
            });
            result = row.found
              ? {
                found: true,
                ...__kvOperatorValue(row.value),
                tag: row.tag,
                metadata: row.metadata ?? null,
                expiration: row.expiration,
              }
              : { found: false };
            break;
          }
          case "put":
          case "put-base64": {
            const key = String(body.key);
            __kvCheckKey(key);
            const value = body.op === "put-base64"
              ? host.atob(String(body.value))
              : new Uint8Array(body.value);
            __kvCheckValue(value.byteLength);
            const metadata = body.metadata === undefined ? null : body.metadata;
            if (metadata !== null) __kvCheckMetadata(metadata);
            const expiresAt = __kvExpiryAt(now, body.expiration, body.expirationTtl);
            await this.__kvPut({
              entries: [{
                key,
                value,
                tag: String(body.tag ?? __KV_TAG_BYTES),
                metadata,
                expiresAt,
              }],
            });
            result = { ok: true };
            break;
          }
          case "delete":
            for (const key of body.keys) __kvCheckKey(String(key));
            await this.__kvDelete({ keys: body.keys.map(String) });
            result = { ok: true };
            break;
          case "list":
            result = this.__kvList({
              prefix: String(body.prefix ?? ""),
              limit: Number(body.limit),
              after: String(body.after ?? ""),
              now,
            });
            break;
          case "info": {
            const live = this.__kvMetrics({ now });
            const total = this._open().exec(
              `SELECT COUNT(*) AS count FROM ${__KV_TABLE}`,
            ).toArray()[0];
            result = { live: live.count, bytes: live.bytes, stored: total.count };
            break;
          }
          default:
            return Response.json(
              { error: `KV_ERROR: unknown operation ${JSON.stringify(body.op)}` },
              { status: 400 },
            );
        }
        return Response.json({ result });
      } catch (error) {
        return Response.json(
          { error: String(error && error.message || error) },
          { status: 400 },
        );
      }
    }
  }

  const __kvLimits = host.limits;

  const __kvCheckKey = (key) => {
    if (key.length === 0) throw __kvError("a key must not be empty");
    const bytes = __kvEncoder.encode(key).byteLength;
    if (bytes > __kvLimits().maxKeyBytes) {
      throw __kvError(
        `a key is at most ${__kvLimits().maxKeyBytes} bytes, got ${bytes}`,
      );
    }
  };

  const __kvCheckValue = (size) => {
    if (size > __kvLimits().maxValueBytes) {
      throw __kvError(`a value is at most ${__kvLimits().maxValueBytes} bytes, got ${size}`);
    }
  };

  const __kvCheckMetadata = (metadata) => {
    const bytes = __kvEncoder.encode(metadata).byteLength;
    if (bytes > __kvLimits().maxMetadataBytes) {
      throw __kvError(
        `metadata is at most ${__kvLimits().maxMetadataBytes} bytes, got ${bytes}`,
      );
    }
  };

  const __kvExpiryAt = (now, expiration, expirationTtl) => {
    if (expirationTtl !== undefined && expirationTtl !== null) {
      const ms = Math.floor(Number(expirationTtl) * 1000);
      if (!Number.isFinite(ms) || ms < __kvLimits().minExpirationTtlMs) {
        throw __kvError(
          `expirationTtl is at least ${__kvLimits().minExpirationTtlMs / 1000} seconds`,
        );
      }
      return now + ms;
    }
    if (expiration !== undefined && expiration !== null) {
      const at = Math.floor(Number(expiration) * 1000);
      if (!Number.isFinite(at) || at <= now) {
        throw __kvError(`expiration ${expiration} is in the past`);
      }
      return at;
    }
    return null;
  };

  const __kvCursor = {
    encode(key) {
      let out = "";
      for (const byte of __kvEncoder.encode(key)) {
        out += byte.toString(16).padStart(2, "0");
      }
      return out;
    },
    decode(cursor) {
      if (cursor.length % 2 !== 0 || /[^0-9a-f]/.test(cursor)) {
        throw __kvError("the list cursor is malformed");
      }
      const bytes = new Uint8Array(cursor.length / 2);
      for (let at = 0; at < bytes.length; at += 1) {
        bytes[at] = Number.parseInt(cursor.slice(at * 2, at * 2 + 2), 16);
      }
      return __kvDecoder.decode(bytes);
    },
  };

  const __kvListLimit = (requested) => {
    const max = __kvLimits().maxListLimit;
    if (requested === undefined || requested === null) return max;
    const limit = Math.floor(Number(requested));
    if (!Number.isFinite(limit) || limit <= 0) return max;
    return Math.min(limit, max);
  };

  const __KV_TAG_TEXT = "text";
  const __KV_TAG_BYTES = "bytes";

  const __kvEncoder = new TextEncoder();
  const __kvDecoder = new TextDecoder();

  const __kvEncodeValue = (value) => {
    if (typeof value === "string") {
      return { value: __kvEncoder.encode(value), tag: __KV_TAG_TEXT };
    }
    if (value instanceof ArrayBuffer) {
      return { value: new Uint8Array(value.slice(0)), tag: __KV_TAG_BYTES };
    }
    if (ArrayBuffer.isView(value)) {
      return {
        value: new Uint8Array(
          value.buffer.slice(value.byteOffset, value.byteOffset + value.byteLength),
        ),
        tag: __KV_TAG_BYTES,
      };
    }
    throw __kvError(
      "a KV value must be a string, an ArrayBuffer, a typed array, or a ReadableStream",
    );
  };

  const __kvDrainStream = async (stream) => {
    const limit = __kvLimits().maxValueBytes;
    const reader = stream.getReader();
    const chunks = [];
    let size = 0;
    try {
      for (;;) {
        const { done, value } = await reader.read();
        if (done) break;
        const chunk = ArrayBuffer.isView(value)
          ? new Uint8Array(value.buffer, value.byteOffset, value.byteLength)
          : new Uint8Array(value);
        size += chunk.byteLength;
        if (size > limit) {
          throw __kvError(`a value is at most ${limit} bytes, and the stream is larger`);
        }
        chunks.push(chunk);
      }
    } catch (error) {
      await reader.cancel(error).catch(() => {});
      throw error;
    } finally {
      reader.releaseLock();
    }
    const value = new Uint8Array(size);
    let offset = 0;
    for (const chunk of chunks) {
      value.set(chunk, offset);
      offset += chunk.byteLength;
    }
    return value;
  };

  const __kvDecodeValue = (bytes, tag, type) => {
    const view = bytes instanceof Uint8Array ? bytes : new Uint8Array(bytes);
    switch (type) {
      case "arrayBuffer":
        return view.buffer.slice(view.byteOffset, view.byteOffset + view.byteLength);
      case "json":
        return JSON.parse(__kvDecoder.decode(view));
      case "stream":
        return new Response(view).body;
      case "text":
      default:
        return __kvDecoder.decode(view);
    }
  };

  const __kvReadOptions = (options) => {
    if (typeof options === "string") return { type: options };
    if (options === null || options === undefined) return { type: "text" };
    return { type: options.type ?? "text", cacheTtl: options.cacheTtl };
  };

  class KvNamespace {
    constructor(namespace, cellName) {
      Object.defineProperty(this, "_namespace", { value: namespace });
      Object.defineProperty(this, "_cellName", { value: cellName });
    }

    get _stub() {
      return this._namespace().getByName(this._cellName);
    }

    async _read(keys, options, withMetadata) {
      const { type } = __kvReadOptions(options);
      for (const key of keys) __kvCheckKey(key);
      const rows = await this._stub.__kvGet({
        keys,
        withMetadata,
        now: Date.now(),
      });
      return rows.map((row) => {
        if (!row.found) return { key: row.key, value: null, metadata: null };
        return {
          key: row.key,
          value: __kvDecodeValue(row.value, row.tag, type),
          metadata: row.metadata === null || row.metadata === undefined
            ? null
            : JSON.parse(row.metadata),
        };
      });
    }

    async get(key, options) {
      if (Array.isArray(key)) {
        const rows = await this._read(__kvBulkKeys(key), options, false);
        return new Map(rows.map((row) => [row.key, row.value]));
      }
      const [row] = await this._read([String(key)], options, false);
      return row.value;
    }

    async getWithMetadata(key, options) {
      if (Array.isArray(key)) {
        const rows = await this._read(__kvBulkKeys(key), options, true);
        return new Map(
          rows.map((row) => [row.key, { value: row.value, metadata: row.metadata }]),
        );
      }
      const [row] = await this._read([String(key)], options, true);
      return {
        value: row.value,
        metadata: row.metadata,
        cacheStatus: null,
      };
    }

    async put(key, value, options) {
      const name = String(key);
      __kvCheckKey(name);
      let encoded;
      if (typeof ReadableStream !== "undefined" && value instanceof ReadableStream) {
        encoded = { value: await __kvDrainStream(value), tag: __KV_TAG_BYTES };
      } else {
        encoded = __kvEncodeValue(value);
        __kvCheckValue(encoded.value.byteLength);
      }
      const metadata = options && options.metadata !== undefined
        ? JSON.stringify(options.metadata)
        : null;
      if (metadata !== null) __kvCheckMetadata(metadata);
      const expiresAt = __kvExpiryAt(
        Date.now(),
        options && options.expiration,
        options && options.expirationTtl,
      );
      await this._stub.__kvPut({
        entries: [{ key: name, value: encoded.value, tag: encoded.tag, metadata, expiresAt }],
      });
    }

    async delete(key) {
      const name = String(key);
      __kvCheckKey(name);
      await this._stub.__kvDelete({ keys: [name] });
    }

    async deleteBulk(keys) {
      const names = Array.isArray(keys) ? __kvBulkKeys(keys) : [String(keys)];
      for (const name of names) __kvCheckKey(name);
      await this._stub.__kvDelete({ keys: names });
    }

    async list(options) {
      const prefix = options && options.prefix ? String(options.prefix) : "";
      const limit = __kvListLimit(options && options.limit);
      const after = options && options.cursor ? __kvCursor.decode(String(options.cursor)) : "";
      const page = await this._stub.__kvList({ prefix, limit, after, now: Date.now() });
      const keys = page.keys.map((entry) => {
        const key = { name: entry.name };
        if (entry.metadata !== null) key.metadata = JSON.parse(entry.metadata);
        if (entry.expiration !== null) key.expiration = Math.floor(entry.expiration / 1000);
        return key;
      });
      if (page.complete) return { keys, list_complete: true, cacheStatus: null };
      return {
        keys,
        list_complete: false,
        cursor: __kvCursor.encode(keys[keys.length - 1].name),
        cacheStatus: null,
      };
    }
  }

  const __kvBulkKeys = (keys) => {
    if (keys.length === 0) throw __kvError("a bulk get needs at least one key");
    if (keys.length > __kvLimits().maxBulkKeys) {
      throw __kvError(
        `a bulk get takes at most ${__kvLimits().maxBulkKeys} keys, got ${keys.length}`,
      );
    }
    return keys.map(String);
  };

  return {
    KvNamespaceCell: __KvNamespaceCell,
    KvNamespace,
    cellSweepBatch: __cellSweepBatch,
  };
}
