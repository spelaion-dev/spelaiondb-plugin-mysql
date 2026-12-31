# SpelaionDB's MySQL and MariaDB plugin — rules for agents

MySQL and MariaDB for [SpelaionDB](https://github.com/spelaion-dev/spelaiondb): the engines'
driver, and a small program that serves it to SpelaionDB over its plugin protocol. One program
serves both engines. Apache-2.0.

**The rules of SpelaionDB's repository apply here** (its `AGENTS.md`: all the code is written
by an agent, the compiler, the tests and CI are the only reviewer; everything in English;
sign-off; one task, one short branch; commit subjects that read well in a changelog). This file
says only what is different in this repository.

## What this is
- `src/`: the driver. It implements `Driver` and `Connection` of `spelaion-driver-api`
  (SpelaionDB's ADR-005) for MySQL and for MariaDB (`MysqlDriver::mysql()`,
  `MysqlDriver::mariadb()`). `mysql_async`, text protocol, one actor per connection. `DATE`,
  `DATETIME` and `TIMESTAMP` columns are text with their native type (legacy zero dates;
  ADR-005 and ADR-006 there). Bound values are bound to user variables with a prepared `SET`,
  then read with the text protocol; GreptimeDB has none, so there the read itself is prepared,
  with a `?` where the dialect's scanner finds each placeholder (`positional`, never a text
  search; SpelaionDB's ADR-091), and its columns must all be text. Cancel is `KILL QUERY` from a second connection,
  remembered for what was sent before it (`cancel.rs`, SpelaionDB's SDB-222): a queued
  statement never starts, a running one is killed again until it ends, and the actor starts
  nothing while a `KILL` is on its way, for 5 seconds at most. A `KILL` that lands later stops
  nothing on MySQL and MariaDB: it carries the time until which it is good. **What stays**
  (SpelaionDB's SDB-874): TiDB, GreptimeDB, StarRocks and a proxy with its own connection numbers
  get a plain `KILL`, and one that lands after those 5 seconds could cut the next statement. And
  behind a balancer, two servers that say the same of themselves (a copy with the same
  `server_uuid`, name and port), or one that does not answer that question on connecting, are not
  told apart: the `KILL` could stop another query of the same number there. `tests/cancel.rs`
  cancels before, at and during a statement's start on both servers, each bounded to 10 s.
  `describe_tables` (SpelaionDB's SDB-220) is every table of a schema in the catalog queries of
  one: both go through `introspect::describe`, with or without the table's name, so the two
  cannot differ (`tests/mysql.rs` compares them, and so does SpelaionDB's conformance set).
  `details.rs` reads a relation's properties, partitions and dependencies (SpelaionDB's
  SDB-393). What a server's catalog does not record (MariaDB, TiDB, GreptimeDB and StarRocks
  lack some of its tables) is said "not told" or named as untracked, never an empty list.
- `src/bin/spelaiondb-plugin-mysql.rs`: the program. It hands the two drivers to
  `spelaion_plugin_sdk::run` and nothing else.
- `tests/mysql.rs`: the type zoo, which compares every type with the server's text, on both
  servers (`tests/snapshots`). A new type is added there first. `tests/conformance.rs`:
  SpelaionDB's conformance set against this program for each engine, and `plugin.toml`
  checked against what the program says of itself. `tests/lost.rs`: a connection lost while a
  statement runs, against a server of a few packets written there, so it runs without one.
- `vendor/mysql_async`: mysql_async patched so `verify-ca` skips the name check. **Read its
  `PATCHED.md` before upgrading.** It is under `.github/CODEOWNERS`.
- `testing/compose.yaml`, `testing/gen-keys.sh` and `ci/services.sh`: the test servers
  (MySQL 8.4 and MariaDB 11.4, with TLS and a client certificate), the same ones SpelaionDB's
  repository uses.
- `plugin.toml`: the protocol version, the engines and the lowest SpelaionDB of this plugin.

## A plugin is the wire, not the rules
SpelaionDB's core splits, classifies and guards statements, keeps secrets, opens tunnels and
writes the audit (ADR-041 there). How the session's `sql_mode` reads quotes, and what an
executable comment hides, are read there, in its `spelaion-dialect`: this plugin only runs the
statements it is sent. It connects, runs what it is sent, cancels, introspects and loads rows. So, and these are not negotiable
(`docs/plugin-protocol.md` in SpelaionDB's repository, "What a plugin must never do"):

- **Standard output is the protocol and nothing else.** Never `println!`. What must be said
  goes to standard error, a line at a time.
- **The password arrives in `connect` and is written nowhere**: not to a log, an error, a
  file or the environment.
- **It runs what it is sent.** It never decides whether a statement is a read, and never
  changes one (a bound read's placeholders on GreptimeDB, above, are the one exception).
- **Nothing is run again** after a connection is lost.
- **It ends when its standard input closes** (the SDK does this).
- It reads no configuration file, keychain or store of SpelaionDB's, and opens no tunnel: it
  connects to `connect_addr` when it is given one and verifies TLS against `host`.

## The contract comes from SpelaionDB, by tag
`spelaion-driver-api`, `spelaion-dialect`, `spelaion-plugin-sdk` and, for the tests,
`spelaion-plugin-host` are git dependencies on a tag of SpelaionDB's repository
(`plugin-sdk-vX.Y.Z`), all four on the same tag. They are not on crates.io.

- **A protocol change is made there first** (the new version, with its tests), then here: move
  the tag, adapt, release. SpelaionDB then moves its pin.
- Arrow must stay the version SpelaionDB uses: batches cross between the two unchanged.
- `plugin.toml`'s `protocol` is what the SDK of that tag speaks; `tests/conformance.rs` fails
  if they differ.

## Releases
Pushing a tag `vX.Y.Z` (the version in `Cargo.toml`) runs the release every plugin shares
(the template's repository, called by commit): the four platforms, each archive with its
SHA-256, and notes that carry the pin in the form SpelaionDB's `plugins.toml` wants. **Nothing
is signed and no secret lives here**: a release reaches users only when SpelaionDB's
repository pins its hashes in a pull request of its own, whose CI runs SpelaionDB's tests
through that exact build (ADR-042 there).

## Branches
`main` is protected: it changes only through pull requests whose CI is green, and cannot be
force-pushed or deleted. A pull request that touches a file in `.github/CODEOWNERS` waits for
an owner. The work is tracked in SpelaionDB's tracker (Plane, project `SDB`): write the item's
identifier in the pull request's description, never in a commit subject.

## Before calling something done
- `cargo fmt --all`, `cargo clippy --all-targets -- -D warnings`.
- The tests against a real server (without the variable they are skipped, and that does
  **not** count as tested): `ci/services.sh` and
  `SPELAION_TEST_MYSQL=127.0.0.1:13306 SPELAION_TEST_MARIADB=127.0.0.1:13307
  SPELAION_TEST_TIDB=127.0.0.1:14000 SPELAION_TEST_GREPTIME=127.0.0.1:14002 cargo test`.
  StarRocks is not in `ci/services.sh` (its image is about 8 GB): a change to how the driver
  reads a server, a table's keys or what it prepares also runs `tests/starrocks.rs` with
  `SPELAION_TEST_STARROCKS` (SpelaionDB's `testing/docker/mysql-family`).
- `cargo deny check` if dependencies change.
- A change to how values are written is checked against SpelaionDB too: build this program and
  run SpelaionDB's tests through it (`SPELAION_DEV_PLUGIN_MYSQL` and `SPELAION_DEV_PLUGIN_MARIADB`, both `<this program>`, with a
  development build there).
- If something could not be tested, say so.
