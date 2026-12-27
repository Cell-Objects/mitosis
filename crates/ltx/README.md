# cellobjects-ltx

`cellobjects-ltx` is the cell engine's side of cellobjects's SQLite
replication. It captures committed WAL data as L0 LTX segments and reports the
captured position, and it opens a database by paging: a fault-in SQLite VFS
reads each page on first use from the frames the engine is handed.

Uploading segments, compacting levels, restoring and snapshotting are the Go
node's (`go/internal/replica`).

cellobjects uses this library inside a larger durability protocol. The output gate,
epoch fencing, replicated node log, and takeover recovery enforce the write
acknowledgement contract.

## Provenance and attribution

What Litestream has fixed since, and which of it is here, is in `UPSTREAM.md`.

Seeded on 2026-08-03 from a read-only snapshot of rustyriver
(https://github.com/mikenomitch/rustyriver), a from-scratch Rust
reimplementation of Litestream v0.5 and the LTX file format. cellobjects owns and
evolves this snapshot as first-class cellobjects source; it does not track an
upstream branch.

Attribution for the vendored and ported work:

- **rustyriver** — Copyright 2026 The rustyriver authors, licensed under the
  Apache License, Version 2.0.
- **Litestream** (https://github.com/benbjohnson/litestream) — Copyright (c)
  Ben Johnson and the Litestream authors, licensed under the Apache License,
  Version 2.0. The original replication behavior comes from tag v0.5.11. The
  current block format follows tag v0.5.16 because it includes LTX v0.5.2.
- **LTX file format and reference implementation**
  (https://github.com/superfly/ltx), tag v0.5.2 — Copyright (c) Superfly, Inc.,
  licensed under the Apache License, Version 2.0.

The port is not complete, deliberately. `leaser.rs` — Litestream's
object-storage lease (`leaser.go`, `heartbeat.go`, `s3/leaser.go`) — was
ported and then removed on 2026-08-06, unused. cellobjects fences cell ownership
with a conditional-write record carrying an epoch, and fences the data path by
stamping that epoch into the LTX prefix; a lease file under the replica prefix
would be a second, competing layer. Upstream's own leaser is unwired for the
same reason. Recover it from git if a future design needs it.

The full Apache License, Version 2.0 text is in [LICENSE-APACHE](LICENSE-APACHE).
[LICENSE.pierrec-lz4](LICENSE.pierrec-lz4) belongs to a port of pierrec/lz4's block
compressor that was here until December 2026 and is still in the git history.

## File compatibility

LTX v0.5.2 changed how a page is stored: one LZ4 block after a size, where
v0.5.1 had one LZ4 frame. The file version is 3 for both. Litestream v0.5.16
reads both, v0.5.11 only the older one.

This library reads both and writes the older one, in its L0 files. The block
files, in the higher levels, are written by the Go node
(`go/internal/replica/ltxfmt`), with Go's own LZ4 library.
