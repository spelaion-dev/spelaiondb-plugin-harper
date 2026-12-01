# SpelaionDB's Harper plugin — rules for agents

Harper for [SpelaionDB](https://github.com/spelaion-dev/spelaiondb): the engine's driver, and a
small program that serves it to SpelaionDB over its plugin protocol. Apache-2.0.

**All the code is written by an agent and nobody reviews it line by line**: the compiler, the
tests and CI are the only reviewer. Write accordingly. SpelaionDB's own `AGENTS.md` and its
ADRs rule here too (above all ADR-041, ADR-042, ADR-056 and ADR-096, and
`docs/plugin-protocol.md`); this file says only what is different in this repository.

## Map
- `src/lib.rs`: the driver. It implements `Driver` and `Connection` of `spelaion-driver-api`
  (SpelaionDB's ADR-005). Each session is an actor (a tokio task) its requests go through, one
  at a time. The explorer: Harper's databases are the schemas (every one the user may see, or
  only the connection's `database`), their tables the objects, from `describe_all` /
  `describe_database`; a table's attributes, its primary key first, are its columns, from
  `describe_table`.
- `src/http.rs`: the HTTP/1.1 connection to the operations API, opened by the plugin itself to
  `connect_addr` when it is given (the local end of SpelaionDB's tunnel or proxy), never through
  a system proxy. HTTP Basic on every request.
- `src/tls.rs`: libpq's TLS modes over rustls (ring). No client certificate.
- `src/result.rs`: Harper's JSON records as Arrow columns. **Nothing is rounded**: numbers keep
  the server's text (`serde_json`'s `arbitrary_precision`), and a column whose values mix types
  is JSON, never a column that changes type.
- `src/bin/spelaiondb-plugin-harper.rs`: the program.
- `tests/harper.rs`: the type zoo, statements as written, two statements in one request,
  errors, change counts, batches, the explorer, logins and roles, cancelling refused, `prefer`
  and TLS against a real server. **A new type is added there first.** The tests make their
  databases and tables through the operations API (`op`), which SQL cannot. `tests/conformance.rs`:
  SpelaionDB's conformance set (its cancel check skipped), and `plugin.toml` checked against the
  program.
- `testing/compose.yaml` and `ci/services.sh`: Harper 5.4.3 (by digest) in 768 MB, its super
  user from the environment, and an HTTPS proxy in front of it (`testing/gen-keys.sh` makes its
  test keys).

## What Harper does, and what this plugin does about it
Each was found against the server (5.4.3); `tests/harper.rs` checks the ones a change could
break, and SpelaionDB's ADR-096 records them.
- **The plugin sends four operations and nothing else**: `sql`, `describe_all` /
  `describe_database` / `describe_table`, `user_info` (the login check when connecting) and
  `registration_info` (the version). **Never add an administrative operation**: users, roles,
  configuration, components, replication, restart or dropping anything are not this plugin's.
- **One statement per request, and the rest are dropped without a word**
  (`harper_runs_only_the_first_of_two_statements`). The plugin never splits: SpelaionDB's core
  does, and sends one at a time.
- **Harper names a statement by the text before its first space**: a statement that starts
  with a comment, or whose first word is followed by a line break, fails with `unsupported SQL
  type`. SpelaionDB's core refuses those before sending them; the plugin never rewrites one.
- **The SQL is AlaSQL 4.22's**: `"…"` is a string, names are in backticks or brackets, comments
  are stripped before parsing. SpelaionDB's `harper` dialect owns those rules.
- **A refused login is 401** (`Login failed`), a statement the user's role may not run is 403,
  a missing table 404, an unreadable statement 400, one that failed 500: only 401 is a
  connection error.
- **A change answers with the keys it changed** (`inserted_hashes`, `update_hashes`,
  `deleted_hashes`): their count is the rows affected.
- **No cancel**: Harper goes on with a request whose client has gone, and no operation stops
  one; `Capabilities::cancel` is false. A heavy query can exhaust Node's heap and stop the
  server: keep the tests' queries small.
- **Harper 5's catalog says `primary_key`** (4's said `hash_attribute`, still read); a table
  without a schema takes any attribute, so its columns are the attributes seen, typed `any`.
- **A whole result comes in one answer** (bounded by `MAX_BODY`), with no cursor.

## A plugin is the wire, not the rules
SpelaionDB's core splits, classifies and guards statements, keeps secrets, opens tunnels and
writes the audit (ADR-041 there). This plugin connects, runs what it is sent and introspects.
So, and these are not negotiable (`docs/plugin-protocol.md` in SpelaionDB's repository, "What a
plugin must never do"):

- **Standard output is the protocol and nothing else.** Never `println!`. What must be said
  goes to standard error, a line at a time.
- **The password arrives in `connect` and is written nowhere**: not to a log, an error, a
  file or the environment. Every error has it, and the header it travels in, taken out.
- **It runs what it is sent.** It never decides whether a statement is a read, and never changes
  one, not even its encoding.
- **Nothing is run again** after a connection is lost: a request lost on the way is an error.
- **It ends when its standard input closes** (the SDK does this).
- It reads no configuration file, keychain or store of SpelaionDB's, and opens no tunnel: it
  connects to `connect_addr` when it is given one.
- **What it runs on its own reads the catalog only**: no record is read to describe a table.

## The contract comes from SpelaionDB, by tag
`spelaion-driver-api`, `spelaion-plugin-sdk` and, for the tests, `spelaion-plugin-host` are git
dependencies on a tag of SpelaionDB's repository (`plugin-sdk-vX.Y.Z`), all on the same tag.

- **A protocol change is made there first** (the new version, with its tests), then here: move
  the tag, adapt, release. SpelaionDB then moves its pin.
- Arrow must stay the version SpelaionDB uses: batches cross between the two unchanged.
- `plugin.toml`'s `protocol` is what the SDK of that tag speaks; `tests/conformance.rs` fails
  if they differ.

## Releases
Pushing a tag `vX.Y.Z` (the version in `Cargo.toml`) runs the release every plugin shares (the
template's repository, called by commit): the four platforms, each archive with its SHA-256,
and notes that carry the pin in the form SpelaionDB's `plugins.toml` wants. **Nothing is signed
and no secret lives here**: a release reaches users only when SpelaionDB's repository pins its
hashes in a pull request of its own, whose CI runs SpelaionDB's tests through that exact build
(ADR-042 there).

## Branches
`main` is protected: it changes only through pull requests whose CI is green, and cannot be
force-pushed or deleted. A pull request that touches a file in `.github/CODEOWNERS` waits for an
owner. The work is tracked in SpelaionDB's tracker (Plane, project `SDB`): write the item's
identifier in the pull request's description, never in a commit subject.

## Before calling something done
- `cargo fmt --all`, `cargo clippy --all-targets -- -D warnings`.
- The tests against a real server (without the variables they are skipped, and that does
  **not** count as tested): `ci/services.sh`, then
  `SPELAION_TEST_HARPER=127.0.0.1:19925 SPELAION_TEST_HARPER_TLS=127.0.0.1:19443 cargo test`.
- `cargo deny check` if dependencies change.
- A change to how values are laid out is checked against SpelaionDB too: build this program
  and run SpelaionDB's tests through it (`SPELAION_DEV_PLUGIN_HARPER=<this program>` with a
  development build there).
