# spelaiondb-plugin-harper

Harper for [SpelaionDB](https://github.com/spelaion-dev/spelaiondb), the desktop database
client: the engine's driver, served to SpelaionDB as a plugin.

SpelaionDB's engines are programs it starts and talks to over their standard input and output
(its ADR-041). This is the one for Harper (formerly HarperDB). It is built here, in its own
repository, and SpelaionDB pins by hash the exact release it was tested with (its ADR-042): you
do not install this by hand, it comes with SpelaionDB.

- **Protocol:** [SpelaionDB's plugin protocol](https://github.com/spelaion-dev/spelaiondb/blob/dev/docs/plugin-protocol.md),
  version 1.5. Experimental until SpelaionDB 1.0.
- **Engine:** `harper`, Harper 5 (tested on 5.4.3), through its operations API (port 9925).
  Harper's SQL is read, split and guarded by SpelaionDB's core (its ADR-096); this plugin runs
  each statement as it is given, one per request, in the `sql` operation. The explorer lists
  Harper's databases and their tables, with each table's attributes.
- **Not here:** the operations API as a language (administrative operations are never sent),
  cancelling a running statement (Harper goes on with a request whose client has gone), client
  certificates.
- **License:** Apache-2.0.

## Working on it

```bash
ci/services.sh
```

starts the test servers (Harper 5.4.3 in Docker, and the same behind a TLS proxy), and

```bash
SPELAION_TEST_HARPER=127.0.0.1:19925 SPELAION_TEST_HARPER_TLS=127.0.0.1:19443 cargo test
```

runs the type zoo, the explorer, logins and roles, TLS and the protocol's conformance set
against this plugin's own program. Without the variables the tests that need the server are
skipped, which does not count as tested.

To try a build with SpelaionDB, point a development build of it at the program
(`SPELAION_DEV_PLUGIN_HARPER=/path/to/target/debug/spelaiondb-plugin-harper`, in SpelaionDB's
repository; a release build ignores that variable).

`AGENTS.md` has the rules. Reports and questions go to
[SpelaionDB's issues](https://github.com/spelaion-dev/spelaiondb/issues).
