# Scout - TODO

## Before Working

### Crucial rules

- Strict lib/adapter split.
  - `lib/` emits typed records/events and never formats or prints.
  - Adapters (CLI only for now) handle input, output, and exit codes.
- A verb reads records or hashes from stdin when given no other source.
- A verb that cannot be a stage in a scout-to-scout pipeline is not done.
  - **EXCEPT** ones with clear use in other `coreutil`-like tools *(grep or jq)*
- Every operation follows coreutils conventions:
  - stdin/stdout, one record per line, meaningful exit codes.
  - Operations must compose with each other in pipelines.
- Rich is imported only inside the Rich renderer.
  - Porcelain and JSON output must never contain terminal decoration.
- In output, a path naming a directory ends in `/`;
  - stored paths never carry it: `dir.path` and every `PPP` stay bare;
  - the renderer adds it from the record's kind.
- The manifest schema is versioned via `meta.schema_version`.
  - Schema changes bump the version; unversioned or mismatched manifests are refused.
- One branch per PR.
  - `just check` passes before a PR is opened.
- Stored paths are `PurePosixPath`,
  - imported everywhere as `from pathlib import PurePosixPath as PPP`,
  - relative to `root`.
- `Path` exists only at the I/O boundary
  - *(scanner, `DBConnector`, CLI)*
  - and is converted on entry with:
    - `PPP(path.relative_to(root).as_posix())`.
- Errors, repos, transactions, and timestamps:
  - follow the code conventions in `doc/CONTRIBUTE.md`;
    - new failure modes,
      - get a new `error` subclass in the PR that introduces them.
- Row ids are local to one manifest.
  - They never appear in output or in cross-manifest comparison;
    - those speak in paths and hashes only.
- Verbs emit typed events; renderers turn them into output.
  - One frozen `CliEvent` dataclass per fact, fields lib types,
    never pre-formatted strings.
  - A renderer is one callable: event in, `Output` line tuples out.
  - Click callbacks are thin wiring over `run_<verb>` handlers
    taking an `emit` callable; tests collect events, not text.
  - Error placement follows CONTRIBUTE's error rules.
- Before building a new operation, read `src/scout/lib/scan/` for parts
  it would share.
  - Scan's likely cross-cutting parts live in its package provisionally.
  - A shared part moves out of scan's package;
    it is never imported across operations or copied.
  - Record the move against ROADMAP `### verb-architecture`.

### Restructure conventions

Staging: each restructure PR's doc commit moves its lines from here
into `doc/architecture.md`; this block empties as the sequence lands.

- Naming:
  - producer-prefixed product types (`WalkedDir`);
  - past tense for completed observations and happenings
    (`WalkedDir`, `FileScanned`, `AccessLost`);
  - `error.*` names conditions (`Unreadable`), its own family style;
  - event grammars per layer: cli `<Verb><Fact>` (`ScanFile`),
    lib subject + past participle (`FileScanned`);
  - event bases: the lib's is unprefixed `Event`, adapters prefix
    theirs (`CliEvent`).
- The manifest is given by `-r`/`--repo`, default `"."`,
  a manifest file or the directory holding `.scout.db`;
  `Manifest.open` owns interpretation.
  - Positionals are paths under the root,
    so `scan` stays free to take subtree operands later.
  - Provisional: dogfooding judges it against a manifest positional;
    verbs whose subject is manifests (`comm`, `diff`) may keep them.
- Error placement and the repo / query / service taxonomy:
  moved to `doc/CONTRIBUTE.md` (2026-09-22), no longer staged here.
- Promotion on second independent consumer, for types and functions;
  - one taken exception: `RecordChange` moved to models with `check`
    merely named, to avoid verb-imports-verb.
- History stays `gone` and `hashed`; unreadable subtrees leave no db
  trace: report loudly (`AccessLost`), record nothing.

### Required reading

- [`doc/CONTRIBUTE.md`](CONTRIBUTE.md) *(mandatory)*
- [`doc/QA.md`](QA.md) *(mandatory)*
- [`README.md`](../README.md) *(optional)*
- [`doc/architecture.md`](architecture.md) *(optional)*

## Sequenced PRs to MVP

MVP means dogfood-ready: `init`, `scan`, and raw `sqlite3` queries,
where scan survives terabyte-scale runs and the code can be
introspected when dogfooding surfaces problems.
The sections below land in order, each its own PR.

### migrate

- Branch `ft/migrate`; the schema stays at version 1.
- `Manifest.connect` resolves the path and builds the manifest;
  - `Manifest.open` is `connect` plus the version check.
- `error.BadSchemaVersion` is renamed `error.SchemaTooNew`:
  - a newer manifest: the message says to update Scout;
  - a version below 1 raises `error.NotAManifest`.
- `migrate(manifest, steps, current)` in `src/scout/lib/manifest/migrate.py`:
  - yields `event.SchemaStepped(before, after)` per step;
  - the target is `len(steps) + 1`;
  - each step runs in its own `with manifest:`,
    which also bumps `schema_version`;
  - refuses a newer version and a version below 1.
- `STEPS` maps each from-version to its step; empty in this PR.
  - A step takes `manifest.db` and holds its own SQL as literals.
  - A step is a deterministic function of the manifest's contents:
    - no clock, no randomness, no host state.
- `scout migrate [-r REPO]` emits `MigrateDone(repo, before, after)`:
  - `migrated <repo> from schema 1 to 2`;
  - `<repo> already at schema 1`.
- `script/schema-snapshot REF VERSION` writes `test/fixture/schema/vN.sql`:
  - `Manifest.init` with `detail={}` at REF, dumped by `sqlite3 .dump`;
  - `v1.sql` is taken from `main` in this PR;
  - `factory.mk_manifest_at(version, root)` builds a manifest from it.
- Unit tests:
  - `migrate` with fake steps: order, one bump per step,
    the refusals, an early stop leaving a valid version;
  - `STEPS` has exactly the keys `1 .. SCHEMA_VERSION - 1`,
    and `len(STEPS) + 1 == Manifest.SCHEMA_VERSION`;
  - the chain from `v1.sql` matches `init`'s schema and keeps every row.
- e2e in `test/e2e/test_migrate.py`:
  - a current manifest is left alone;
  - a newer manifest is refused by `migrate` and by `scan`.
- Commits, in order:
  - `Ref:` split `connect` out of `open`;
  - `Ref:` rename `BadSchemaVersion` to `SchemaTooNew`;
  - `Ft:` refuse newer and unwritten schema versions;
  - `Tst:` the snapshot script, `v1.sql` and `mk_manifest_at`;
  - `Ft:` the `migrate` operation;
  - `Ft:` the `scout migrate` subcommand;
  - `Doc:` CONTRIBUTE gains:
    - steps hold their own SQL and take only the `DBConnector`;
    - steps are deterministic functions of the manifest's contents;
    - a PR bumping `SCHEMA_VERSION` adds the snapshot of the version
      it leaves;
  - `Pln:` closes this section.

### manifest-id

- Branch `fix/manifest-id`, cut from `main` after `### migrate` merges.
- First commit, `Tst:`: `test/lib/test_models.py` stops using `hash_b32`;
  - `CODE` comes from `code_from_chunks`;
  - nothing in `src/` or `test/` uses `hash_b32` afterward.
- `util.manifest_id(root, created, fs_uuid, nonce=b"")`:
  - hashes with `code_from_chunks` at `DEFAULT_BITS`;
  - the frozen layout `scout-id/1`, in this order:
    - `b"scout-id/1\0"`;
    - `root` as UTF-8, then `\0`;
    - `created` as 8 bytes, big-endian, signed;
    - `fs_uuid` as UTF-8, empty when NULL, then `\0`;
    - `nonce`.
  - Its test patches `code_from_chunks` with a recorder:
    - the joined bytes equal a literal, with and without a nonce;
    - `bits` is `DEFAULT_BITS`.
- `MetaRepo` gains read-only `created` and `id`, and `mint_id()`:
  - reads `time.time_ns()` and `secrets.token_bytes(16)`;
  - reads its own `root` and `fs_uuid`, writes `created` and `id`;
  - the only writer of either key outside migration steps;
  - its tests patch `time.time_ns` and `secrets.token_bytes`.
- `init` calls `mint_id()` after `root` and the fs detail are written.
- The stored `meta.id` is authoritative and never recomputed.
- `SCHEMA_VERSION` becomes 2; `STEPS = {1: _v1_to_v2}`:
  - `created` is `min(started)` over `scan`, or 0 with no scan rows;
  - `id` from `root`, `created` and `fs_uuid`, with no nonce,
    so copies migrated apart get the same `id`;
  - a plain `INSERT` for both keys, refusing keys already present.
- `error.SchemaTooOld`: an older manifest;
  - the message names `scout migrate -r <path>`.
- `InitDone` and `MigrateDone` gain `id: str`;
  - their lines end in `, id <ID>`.
- `scout meta [-r REPO] [KEY]`, read-only:
  - bare lists every key and value, tab-separated;
  - `KEY` prints the value alone; an unknown key is an error;
  - `scout meta id -n/--new` sets `created` to now and mints a new `id`;
  - events `MetaShown(repo, items)`, `MetaValue(repo, key, value)`,
    `IdReplaced(repo, old, new)`.
- e2e:
  - `test/e2e/test_migrate.py`: a v1 manifest is refused by `scan`,
    migrates, then scans;
  - `test/e2e/test_meta.py`: the id reads and renews;
  - `test/e2e/test_init.py` asserts schema version 2.
- Acceptance run before the PR text, on copies in a 0700 dir on Odin:
  - a small and a large real manifest;
  - before migrating, record with `sqlite3`:
    - row counts per table;
    - a digest of path, hash, size and mtime per file;
    - `min(started)`;
  - `scan` refuses a v1 copy, its `md5sum` unchanged;
  - after `migrate`:
    - counts and digest unchanged;
    - version 2, `created` equal to `min(started)`;
    - `id` equal to the printed one;
  - a copy of the same manifest from another host gets the same `id`;
  - a rescan changes nothing; a second `migrate` reports it current;
  - a fresh `init` prints an `id` that `scout meta id` returns;
  - `scout meta id --new` changes only `created` and `id`.
- Commits, in order:
  - `Tst:` drop `hash_b32`;
  - `Ft:` the ID layout;
  - `Ft:` `mint_id` in `MetaRepo`;
  - `Ft:` the ID at `init` and the 1 to 2 step;
  - `Ft:` report the ID from `init` and `migrate`;
  - `Ft:` the `scout meta` subcommand;
  - `Doc:` skipped deliberately; `doc/usage.md` arrives with the stamp;
  - `Pln:` closes this section.
- After the merge, the next ops session starts with it:
  - `scout migrate` on each manifest copy, verified against its old copy;
  - ops computes no IDs by hand; scout-eda's ID step becomes `migrate`;
  - the host pins move past c44ac85;
  - the fresh `@workspace` scans follow.

### Stamp v0.1.0

MVP means `init`, `scan`, and raw `sqlite3` queries against the manifest.
The items below are in commit order; the tag comes after the merge.

- Before any commit: install Python 3.13 on Odin through uv.
- `Chr:` move the toolchain to Python 3.13:
  - `requires-python = ">=3.13"` in `[project]`;
  - `pythonVersion = "3.13"` in `[tool.pyright]`;
  - a tracked `.python-version` from `uv python pin 3.13`;
  - `uv lock`; ruff follows `requires-python` on its own;
  - the minimum tracks Debian stable; `just check` passes on 3.13.
- `Chr:` remove the unused dependencies, then `uv lock`:
  - `attrs` from `dependencies`;
  - `pyfakefs` and `pytest-mock` from the dev group;
  - nothing in `src/` or `test/` uses them.
- `Chr:` remove the stray empty `__init__.py` at the repository root.
- `Ref:` drop the unbuilt `VERIFIED` claims:
  - the `VERIFIED` line in `RecordChange`'s docstring;
  - the `VERIFIED` bullet in `doc/architecture.md`;
  - ROADMAP's `verify` entry says when it comes back.
- `Tst:` pin the `scout.lib` names the adapters import,
  in `test/lib/test_import.py`;
  - a declared public interface is post-MVP, in ROADMAP.
- Version `0.1.0`, with `pyproject.toml` the only source:
  - `cli.VERSION` is `importlib.metadata.version("scout")`.
- Documentation pass, the stamp's `Doc:` commit:
  - `doc/usage.md`, one section per subcommand:
    - linked from `doc/README.md`;
    - covering `init`, `scan`, `migrate` and `meta`;
    - exit codes, including that a scan meeting errors still exits 0;
    - `scan`'s summary line:
      - the change counts partition the files stat'ed;
      - the gone counts stand apart from that partition;
      - `errors` counts failures at any path, stat'ed files included;
    - a scan whose summary has `errors` above zero
      is not a complete inventory:
      - its error lines are resolved (permissions fixed, rescanned)
        before its manifest can clear a delete gate;
      - unreadable files are visible as rows with a NULL hash;
      - unlistable dirs and unstatable entries have no row at all;
    - the manifest's tables and columns:
      - a NULL `hash` means the contents were not read;
        - `SELECT * FROM file WHERE hash IS NULL AND gone IS NULL;`
      - a stored hash records the contents at `hashed`;
        - no subcommand re-checks it yet;
      - `meta.id` identifies copies of one manifest.
  - "Subcommand" replaces "verb" for CLI commands in the docs.
  - CONTRIBUTE gains the operand rule:
    - a subcommand working in one manifest's tree takes it by `-r`;
      - its positionals name its subject:
        paths under the root, or keys for `meta`;
    - a subcommand relating manifests takes them positional;
    - options name paths inside one of several manifests.
  - CONTRIBUTE gains the directory slash rule from `### Crucial rules`;
    - its line there is deleted in the same change.
  - Review `### Crucial rules` against CONTRIBUTE and architecture:
    - delete the duplicates: stored paths and `PPP`, `Path` at the
      I/O boundary, one branch per PR, the CONTRIBUTE pointer;
    - move "a new failure mode gets a new `error` subclass" into
      CONTRIBUTE's error rules;
    - check the typed-events rule line by line against `## Output`;
    - narrow the stdin rule to subcommands that consume records;
    - decide whether `scan` exits non-zero when it meets errors.
  - What `### Restructure conventions` states that no doc states yet:
    - the naming rules and the manifest operand convention;
    - moved to `doc/architecture.md` or the crucial rules.
- `CHANGELOG.md` created with the `v0.1.0` entry;
  - it names the schema version each release writes;
  - CONTRIBUTE's "no CHANGELOG until MVP tags exist" line updated.
- `Pln:` commit: empty `### Restructure conventions` in `doc/TODO.md`;
  - delete the lines another doc now states
    (error placement, promotion, history and `AccessLost`).
- Acceptance run on a real disk, before the PR text:
  - `init`, `scan`, and the checks from `doc/QA.md`;
  - observations stated in the PR.
- Install run: `uv tool install` from the GitHub repo on a clean machine;
  - `scout --version` and `scout init` on a scratch directory.
- After the merge: tag the `Mrg:` commit on `main`;
  - `git tag -a v0.1.0 <merge sha>`, then `git push origin v0.1.0`.

## Post-MVP Sequenced

Once this starts clearing up, this becomes the main task/PR sequencer.
Once we're out on MVP we're entering a more opportunistic cadence of development.
Trying workflows at first with raw SQL and basic commands.
Goal is to guage important workflows and find the best UX for this app.
Eventually we'll be doing two things:

- Using `PyO3` with rust modules that replace python ones
  - Eventually reaching a full rust port.
- Outlining a stable plan for `v1.0.0`.

Once we're along on the above two;
a cut in the plan should be made and freeze a path to `v1`.
But once we're in the post MVP cadence turn this into the main task list.
And before the `v1` plan emerges naturally.

### ls-files

- `scout ls-files [-r MANIFEST] [PATH...]`.
  - Paths are root-relative pathspecs, literal for now;
    - one that matches nothing is an error.
  - Default record, tab-separated, no header:
    - `hash`, `size`, `mtime`, `rel_path`;
    - hash first, path last;
    - an empty field for a NULL hash;
    - raw bytes and int64 ns.
- Shared with `ls`:
  - `Claimed.files(path) -> Iterator[ClaimedFile]`:
    - in `src/scout/lib/manifest/query.py`;
    - the join tail is a constant inside `Claimed`.
  - `claimed_files(manifest, under)`:
    - in new `src/scout/lib/claims.py`;
    - yields `event.RecordClaimed(path, record)`.

### absent

- `scout absent MANIFEST...`:
  - reads default records on stdin;
  - takes the hash from column 1.
- Prints the records whose hash is in none of the manifests;
  - a NULL hash counts as absent.
- Exit 0 only when every input record is present;
  - zero input records fail;
  - gate docs say to use `set -o pipefail`.
- Intake pipeline:
  - `ls-files -r drive.db | absent nas.db | cut -f4-`;
  - into `rsync --files-from=-`.

### present

- The same operation as `absent`, printing the present records instead;
  - the same exit meaning: 0 only when every input record is present.
- Its own small PR.

### cli-output

- CLI-wide output PR: for every subcommand,
  - field selection;
  - NUL-terminated records.
- Decided here:
  - the option names;
  - the default field list and order;
    - revisiting the `ls-files` default.
- Carried from the old `### Renderer` section:
  - one place that chooses a renderer, `select_renderer`;
  - a shared format option for every subcommand.
- Also: `-v` is `--version` on the group and `--verbose` on `scan`;
  - resolve the clash here.
- Apply the directory slash rule to every line still naming a dir bare:
  - `excluded`, the `access lost` line, an unlistable dir's error line;
  - `RecordExcluded` and `ReadFailed` gain the kind, as `RecordGone` did.

### ls

- The explorer: the entries directly under a path;
  - `-R` to recurse;
  - later, a `du -d` style view.
- Reuses `### ls-files`' query, event and line.
- Pathspec completion from the manifest:
  - through Click's `shell_complete`.

### grow

- `scout grow SRC DEST [--at Q]`.
  - Q is derived from the two `meta.root` values;
    - `--at` overrides it.
  - Refused unless the source root is under the destination root.
  - `DEST` must exist.
- Lib: `copy_records(src, dest, from_, at)`;
  - paths go through `rebase(path, src, dst) -> PPP | None`;
    - in `src/scout/lib/util.py`.
- Copies the dir and file records under the subtree, gone ones included;
  - and only the scan rows they reference, with `files_seen` NULL.
- Refused if the destination has file rows in Q or dir rows under Q;
  - the dir row at Q is the attachment point.
- Scan rows:
  - one whose `started` exists already is reused;
  - a set `finished` wins over NULL;
  - two different set values are refused.
- `meta` stays the destination's.
  - `hash_algo` must match.
  - A wider source hash is trimmed; a narrower one is refused.
- Shrink, split and merge get their own subcommands later.

### hash-seeding

- After `### grow`, reusing its reader of another manifest.
