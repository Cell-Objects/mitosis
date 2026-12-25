# cellobjects-ltx

`cellobjects-ltx` is the cell engine's side of cellobjects's SQLite
replication. It captures committed WAL data as L0 LTX segments and reports the
captured position, and it opens a database by paging: a fault-in SQLite VFS
reads each page on first use from the frames the engine is handed.

Uploading segments, compacting levels, restoring and snapshotting are the Go
node's (`go/internal/replica`). The Rust replica, compactor, object-store and
file clients and bundle reader that did them for the old Rust node were
deleted in Phase 5 (`docs/phase5-cleanup.md`); they are at the git ref
`rust-node-final`.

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
- **pierrec/lz4 block compressor**
  (https://github.com/pierrec/lz4), tag v4.1.23 — Copyright (c) 2015 Pierre
  Curto, licensed under the BSD 3-Clause License. The Rust port preserves the
  exact compressed bytes that the LTX v0.5.2 writer produces.

The port is not complete, deliberately. `leaser.rs` — Litestream's
object-storage lease (`leaser.go`, `heartbeat.go`, `s3/leaser.go`) — was
ported and then removed on 2026-08-06, unused. cellobjects fences cell ownership
with a conditional-write record carrying an epoch, and fences the data path by
stamping that epoch into the LTX prefix; a lease file under the replica prefix
would be a second, competing layer. Upstream's own leaser is unwired for the
same reason. Recover it from git if a future design needs it.

The full Apache License, Version 2.0 text is in [LICENSE-APACHE](LICENSE-APACHE). The full
BSD 3-Clause License text is in
[LICENSE.pierrec-lz4](LICENSE.pierrec-lz4).

## File compatibility

CellObjects and Litestream v0.5.16 can read the new block files and the older frame
files. Litestream v0.5.11 can read only the older frame files. This is a reader
compatibility boundary because LTX keeps file version 3 for both layouts.

The ordinary cellobjects L0 writer still emits the older frame representation. The
v0.5.2 encoder and compactor emit exact block files. CellObjects contains a
node-wide scheduler that publishes additive L1 files, and the scheduler is on
by default. Every takeover target must have the dual decoder before the first
L1 publication, so a mixed fleet must set `CELLOBJECTS_LTX_COMPACTION=0` until all
nodes can read block files. The same reader-first requirement applies to a
later L0 writer switch.
