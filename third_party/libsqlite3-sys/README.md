# SQLite 3.55.0 under the bindings of `libsqlite3-sys` 0.28.0

This is the crate `libsqlite3-sys` 0.28.0 from crates.io (MIT, the rusqlite developers) with one change: the three files of
SQLite itself are newer. `Cargo.toml` at the top uses it through `[patch.crates-io]`, so `rusqlite` stays 0.31 and no line of
ours changes (the owner, 2026-12-19, D109).

| | From |
|---|---|
| `sqlite3/sqlite3.c`, `sqlite3.h`, `sqlite3ext.h` | `https://sqlite.org/2026/sqlite-amalgamation-3550000.zip`, SHA3-256 `d1ae05ff834bde94ce8d795034d3727ea12fae09711b96703539ba580b824214`; public domain |
| everything else | the crate as it is published, without `sqlcipher/`, `bindgen-bindings/` and its README, which we do not use |

Change nothing in here by hand. The bindings (`bindgen_bundled_version.rs`) are those of 3.45.0: SQLite only ever adds to its
interface, so they fit, but they lack what is newer, and their constant `SQLITE_VERSION` is the old one. Ask
`rusqlite::version()` for the real one.

**A newer SQLite:** take the amalgamation from sqlite.org, compare its SHA3-256 with the one on the download page, replace the
three files and this table, and run the tests of `crates/ltx`, the engine and `cellobjects`, then `tools/stories.sh`.

**Once `rusqlite` itself is updated** (0.39 or later brings 3.51.3 or newer), this folder and its patch can go. Tried on
2026-12-19 with 0.44: about 18 places of ours change, most of them in `crates/cellobjects/storage.rs`.
