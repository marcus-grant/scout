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

### manifest-id

- `meta.created` (int64 ns) and `meta.id`, written at `init`, never changed.
  - `id` is b3c32 `hash_b32(b"scout-id\0" + root + b"\0" + created, 120)`,
    with `root` as stored in UTF-8
    and `created` as 8 bytes, big-endian, signed.
- Migration infrastructure, with this as its first step:
  - `schema_version` goes from 1 to 2;
  - steps are keyed by the version they upgrade from,
    each in one transaction that also bumps the version;
  - `scout migrate -r MANIFEST` runs them;
    `Manifest.open` still refuses an older version,
    and `error.BadSchemaVersion` names the command;
  - the 1 to 2 step sets `created` to `MIN(started)` over `scan`,
    then `id` as above;
    a manifest with no scan rows gets 15 random bytes, Crockford32-encoded.
- Copies of one manifest get the same `id` wherever they are migrated.

### Stamp v0.1.0

MVP means `init`, `scan`, and raw `sqlite3` queries against the manifest.
The items below are in commit order; the tag comes after the merge.

- Chore: `requires-python` becomes `>=3.13`;
  - the minimum tracks Debian stable;
  - `just check` must pass on 3.13.
- Chore: remove the unused dependencies, then `uv lock`:
  - `attrs` from `dependencies`;
  - `pyfakefs` and `pytest-mock` from the dev group;
  - nothing in `src/` or `test/` uses them.
- Pin `lib`'s public interface in `test/lib/test_import.py`;
  - the exported names, not just that modules import.
- Documentation pass, the stamp's `Doc:` commit:
  - `doc/usage.md`, one section per subcommand:
    - linked from `doc/README.md`;
    - covering `init`, `scan` and `migrate`;
    - exit codes, including that a scan meeting errors still exits 0;
    - `scan`'s summary line:
      - the change counts partition the files stat'ed;
      - the gone counts stand apart from that partition;
      - `errors` counts failures at any path, stat'ed files included;
    - the manifest's tables and columns:
      - a NULL `hash` means the contents were not read;
        - `SELECT * FROM file WHERE hash IS NULL AND gone IS NULL;`
  - `VERIFIED`, named in `doc/architecture.md` and `RecordChange`'s docstring:
    - the enum on `main` does not have it.
  - "Subcommand" replaces "verb" for CLI commands in the docs.
  - CONTRIBUTE gains the operand rule:
    - a subcommand working in one manifest's tree takes it by `-r`;
      - its paths are positional;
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
- Version: `0.1.0`, with `pyproject.toml` the canonical source:
  - `cli.VERSION` must agree with it;
  - at minimum a test reads both and fails on a mismatch;
  - or `cli.VERSION` reads it through `importlib.metadata`.
- `CHANGELOG.md` created with the `v0.1.0` entry;
  - CONTRIBUTE's "no CHANGELOG until MVP tags exist" line updated.
- `Pln:` commit: empty `### Restructure conventions` in `doc/TODO.md`;
  - delete the lines another doc now states
    (error placement, promotion, history and `AccessLost`).
- Acceptance run on a real disk, before the PR text:
  - `init`, `scan`, and the checks from `doc/QA.md`;
  - observations stated in the PR.
- Install run: `uv tool install` from the GitHub repo on a clean machine;
  - `scout --version` and `scout init` on a scratch directory.
- After the merge: tag the `Merge:` commit on `main`;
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
