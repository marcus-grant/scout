# Scout - Roadmap

Post-MVP work not yet scheduled.
Pick a section, move it into `doc/TODO.md`, and detail it there before
starting.
`doc/TODO.md` is the tracker; this file only holds what is not yet
planned.

## Versioning until v1.0.0

- MVP is `v0.1.0`: `init`, `scan`, and raw `sqlite3` queries against
  the manifest.
- Minor bumps for schema or other breaking changes; patch for the rest.
- `v1.0.0` is the stable API for wide release.

## Unscheduled

### meta

- `scout meta [-r REPO] [KEY]` lands read-only in `### manifest-id`,
  with `scout meta id -n/--new`.
- Setting values: `scout meta KEY VALUE`, under a per-key policy:
  flags marking which keys may be set, and how.
  - `comment`: a plain value;
    - dropped from `scan`, where one-per-manifest state has no business.
  - `root`: re-targets the manifest, with serious consequences:
    - covers out-of-tree manifests and removable drives;
    - also drives that remount at a new path:
      plain `mv` moves the file, `scout meta root` re-targets it;
    - distinguish "manifest moved, same tree"
      from "root re-targeted at a different tree";
      the second invalidates stored relative paths.
  - `id` and `created`: minted only, through `--new`, never set.
  - Read-only: `schema_version`, `hash_algo`, and the fs detail keys.
- Lineage across transformations is out of scope for the CLI:
  - it belongs with the server project, which sees many manifests;
  - the CLI keeps three facts true for it:
    - IDs are unique and stored, never recomputed;
    - a verb producing a new manifest mints a new ID,
      one changing a manifest in place keeps its ID;
    - `grow` copies scan rows with their original `started`.

### ignore

- Ignore patterns for scan:
  - likely one `ignore` table with its repo;
    - patterns applied by the scanner at walk time.
- Glob excludes are required here, beside the literal paths that exist:
  - `ScanOptions.exclude` and `scan --exclude PATH` take literal
    root-relative paths, no patterns;
  - a pattern changes only `util.is_excluded`; the walk already reports
    what it skipped, so reconciliation and `RecordExcluded` need nothing.
- Optional litter defaults are wanted with it:
  in field use, `._*` AppleDouble files and `.DS_Store`
  on Mac-touched drives count as content missing from the NAS.
- Needs a pattern language decision;
  - *(gitignore syntax or globs)* and management verbs;
    - interaction with `gone` when patterns change;
    - the syntax is where root-relative versus `pwd`-relative paths
      get revisited (git's `:/` is the precedent).
- A scan row should record what it excluded;
  - today the manifest cannot tell an excluded subtree from a current one;
  - that is a schema change.
- Scan already skips its own repo file without this;
  - that is hard-coded, not a repo-persisted pattern.

### comm

- `scout comm <a> <b>`: join two manifests on `hash`, report three
  buckets: only in a, only in b, in both (with both paths).
- Stage role: a source, and a shortcut for `ls a | has b` when both sides
  are manifests. Content-level comparison; not `diff`, which is reserved
  for path-exact tree comparison.

### test-db-reads

- Hoist:
  - `_committed(manifest, query)`
  - `_ticked(manifest, act, query)`
  - From `test/lib/scan/test_scan.py` to `test/factory.py`.
  - Give `_committed` a `params` argument.
- Replace every direct `sql.connect(manifest.db.path)` read in `test/`
  with them: `test/lib/manifest/test_manifest.py`,
  `test/lib/manifest/test_service.py`,
  the four repo modules under `test/lib/manifest/repo/`,
  `test/cli/subcmd/test_run_scan.py`, `test/test_factory.py`,
  and the two e2e modules.
- Pure test cleanup; no source change. After v0.1.0.

### status

- `scout status [target]`: `scan` without writing. Walk the disk, compare
  stats to the manifest, report new, missing, changed. No hashing.
- Stage role: a source of records for files that differ from the
  manifest, so `scout status | scout has nas.db` answers "of what changed
  here, what does the NAS already have".

### dupes

- `scout dupes [manifest]`: group live rows by `hash`, print groups with
  more than one member. One SQL statement plus the renderer; trivial
  enough to add early.
- Stage role: a source. Its output is a list of candidates for deletion
  that `has` can check against another manifest before anything is
  removed.

### missing-dirs-per-dir

- Today missing dirs are found after the walk: every live dir is
  loaded via `dirs.descendants(PPP("."))` and checked in Python against
  the walked and unreadable paths.
  - Roughly 1.5 KB per dir at peak; a home dir of 188,800 dirs
    estimates near 280 MB. Acceptable for MVP, not measured.
- Preferred fix: compare each `WalkedDir`'s `subdirs` against the live
  dirs recorded directly under it, as missing files are found today.
  - One query per walked dir, cheap next to hashing.
  - Every missing dir found is topmost, since its parent was walked;
    an unlistable dir has no `subdirs`, so nothing under it is missed.
  - Removes the walked set, the unreadable set and the full dir list.
  - Needs one new `DirRepo` method: live dirs directly under a path.
- Trigger: measure peak memory (`/usr/bin/time -v`) in the NAS
  acceptance run.
  - Around 300 MiB is acceptable but unwanted; 1 GiB is not acceptable
    even for MVP.
  - When to adopt weighs the measured burden against the change's
    complexity and other priorities.

### rel-path

- Stored paths are `PurePosixPath` by convention only;
  a type of its own would carry what the convention leaves to callers:
  - validation, root-relative with no `..`, as `DirRepo._check` does now;
  - resolution against a root to a `Path` for fs actions;
  - the path functions in `util` move onto `Rel`:
    - `to_rel`, `is_excluded`, and `rebase` from `### grow`.
- Candidate names: `Rel`, `RelPath`, `RelativePath`; undecided.
- Sub-class `PurePosixPath` is clean only on Python 3.12 and later,
  through `with_segments`; before that, derived paths lose the subclass.
- `PPP` is in every repo, event and test, so this is its own PR.
- A `rel_path` view in the schema is wanted with it:
  every path query in field use rebuilds `dir.path || '/' || file.name`;
  a file at the root has `dir.path` of `.`, so the view must special-case
  it or root files read `./name`.
- A `(path, RecordKind)` pair, as `GoneSubtree.mark` returns, reads as
  a reference to one row;
  - a type of its own if such references multiply, after `Rel`;
  - the kind stays out of `Rel`: a path can name a file, later a dir.

### rehash-budget

- `rehash_after` in `meta`: a file whose `hashed` is older than it is
  rehashed even when its stat matches.
- Pair it with a per-run budget (a count or a fraction of files) and an
  order (oldest `hashed` first) so a giant NAS collection is rehashed
  incrementally rather than in one burden.
- Enters the decision as one keyword parameter and one comparison.
- Resume is this same policy, not transaction recovery: order by
  oldest `hashed` first and skip files hashed within a recency window
  given on the CLI, so an interrupted run picks up where the budget
  left off.

### scan-steps

- A second simplifying pass over `src/scout/lib/scan/`, mid-dogfooding:
  - handlers for each step of `_scan_dir`, from what dogfooding shows
    is hard to follow or to change;
  - the unlistable branch is the first candidate, since it shares
    no state with the listed path.

### scan-subtree

- `scout scan -r MANIFEST [PATH ...]` limits a scan to subtrees under
  the root, for parts that change more often than the rest.
  - It is why `scan` takes the manifest by `-r`,
    keeping its positionals free for paths under the root.
- Traps to design for:
  - the gone pass is bounded to the given subtrees;
    rows outside them are unseen, not gone,
    the honesty rule of `--exclude` and `AccessLost` turned inside out;
  - a `scan` row then claims less than the whole root,
    so it records its scope, or history reads a partial scan as complete;
  - several, overlapping and excluded operands need defined behavior.

### observation-log

- A possible table: one row per file per scan with its outcome, and
  `UNREADABLE` as a state, which the file table cannot hold.
- Weighed & declined 2026-09-22:
  - history stays `gone` and `hashed` (scan-FK timestamps);
    - unreachability is reported in the event stream (`AccessLost`),
    - never recorded. Revisit only if dogfooding demands it.
- A copy-operation log was weighed and declined 2026-12-02:
  - Scout gives identity (`meta.id`) and events as hooks;
  - provenance belongs to a separate tool.
- Unreadable files, decided 2026-12-04:
  - A file that can be stat'ed keeps a row with its current stat.
  - A failed read on a new or changed file leaves `hash` and `hashed` NULL;
    - a row whose stat still matches keeps its hash.
  - NULL hash is the broad signal, shared with `--no-hash` rows.
  - A clearer signal, if dogfooding needs one, is a schema change:
    - a column holding the `scan.started` of the last failed read,
      - as `hashed` and `gone` hold a `scan.started`;
    - post-MVP, no earlier than after `grow` lands.

### verb-architecture

- Scan is all-encompassing and needed early, so parts later operations
  are likely to share are built inside `src/scout/lib/scan/` first.
  - The reconciliations live in `reconcile.py`, a stage per module;
    - each writes nothing;
      - writes stay repo calls in scan's steps, no apply function; provisional.
  - Walk coverage, `WalkedPathSets`, lives in `reconcile.py` with them,
    since it reads no disk and only reconciliation asks it.
  - Lib events are lib-wide from the start, in `src/scout/lib/event.py`,
    with each verb's union named beside them (`ScanEvent`).
- Grouping by subject is expected to get in the way once `ls`, `has`,
  `diff`, `comm` or `status` arrive.
  - Each of those starts by deciding what moves out of scan's package
    into cross-cutting structures, from what it actually reuses.
- Open until then:
  - what the lib's operation layer is called; "verb" is the CLI's word,
    "operation" is a working name, "use case" the textbook one;
  - "verb" is used for the lib layer across the docs and code, so the
    rename is decided once, for all of them;
  - where shared reconciliations, applies and events finally live.

### nested-manifests

- Needed early after MVP; behavior undecided between:
  - excluding a nested manifest's whole subtree by default;
  - or using every nested manifest along with the parent,
    each operating only within its own subtree.
- Either starts from the walk noticing a nested root;
  - the walk-reported exclusion from `ref/scan-interface` is that seam.
- Today only the scanning manifest's own `.scout.db` is excluded;
  - a nested `.scout.db` is scanned as an ordinary file,
    rehashed whenever it changes.

### progress

- Built in `ft/scan-cli`: the sinks in `src/scout/cli/progress.py`
  (`doc/architecture.md`, Output); Rich later arrives as another
  `OutputSink` behind the same `write` and `status` seams.
- Still here: b3c32's defined error contract for path and stream
  failures, or confirmation that `OSError` pass-through is the
  contract.
- Pre-scan tally / `expected` totals for X-of-N progress and an ETA:
  db estimate (`~N`, free) or exact pre-walk behind a flag.
  - Field use asked for an ETA; low priority, effort over payoff for now.
- Concurrent hashing of small files, when it comes, keeps events, emit
  and sink calls on one thread; `StatusLine`'s slow-file display then
  needs an aggregated in-flight byte count instead of one file's.

### resume

- `--resume`, if ever wanted: derivable entirely from existing schema —
  records whose `hashed` FKs to the newest unfinished scan row are
  provably done; build an exclude set, optionally widened by scan age.
  No new columns. Only if the `MATCHED`-skip rerun proves too slow on
  stat-heavy trees.

### commit-trigger

- `commit_every` counts rows written; on slow media one large file is
  one count, so a crash can lose an hour inside a single batch.
- A time or byte trigger beside the count, same `wrote()` seam, when
  dogfooding on the NAS shows the loss.

### commit-failure

- Fix PR: a failed COMMIT is masked by
  `cannot rollback - no transaction is active`.
  - Seen: the manifest was moved during a hash scan;
    the batch commit in `Manifest.wrote` raised
    `OperationalError: disk I/O error`,
    then the rollback in `commit_every`'s exit raised the masking error,
    which is what reached the user.
  - Expected: on a failed commit, roll back defensively
    and re-raise the original error.
    - Shape: wrap the rollback in `try`/`except OperationalError`
      and return `False`, so the original propagates;
      optionally hint that the manifest moved or its disk is gone,
      and that a rerun resumes.
  - Repro: scan across several batches, `mv` the `.scout.db`
    and its journal mid-run, and wait for the next commit.
  - Recovery that worked: rerun against the new path;
    the hot journal rolls back on open and committed rows are kept.

### sql-layer

- Post-MVP: thin the repos by moving SQL composition out of them.
  - Repos supply what is inherent to their table:
    - predicates as `SqlWhere` from `where_<relation>` methods,
    - statement heads with one `{}` hole, someday a column tuple.
  - `clause.py` grows `Statement(sql, params)` and...
    - `compose(head, where, *leading)`;
      - queries and services assemble, never write fragments.
  - The `FROM file JOIN dir ... gone IS NULL` tail in `Claimed` is
    the first shared source;
    - it moves to a `query/` package module on its first consumer outside `Claimed`;
      - not to `clause.py`, which stays table-agnostic.
- Held to today: every fragment leaving a repo is a `SqlWhere`; own
  params precede the predicate's; `clause.py` stays table-agnostic.

### fs-detail

- The `detail=` seam on `run_init` and `Manifest.init` keeps tests
  isolated from the host's filesystem readers; any rework keeps it.
  - `run_scan` has no seam since `ref/scan-interface`;
    its tests patch `fs_meta.read_all`.
- Its name is poor: the values identify the filesystem and host the
  root lives on (`fs_type`, `fs_uuid`, `fs_label`, `fs_model`,
  `hostname`).
- Open: whether refreshing them is a scan policy, a `ScanOptions`
  field, or a CLI-wide option shared by most operations;
  - decided together with the rename, across `run_scan`, `run_init`,
    `Manifest.init` and `MetaRepo.write_fs_detail`.
- Fix PR: `fs_model` cannot be read on device-mapper stacks.
  - Seen: `scout init` on btrfs over `/dev/mapper/<name>` (LUKS2)
    prints `could not read fs_model`; a dm node has no `device/` in
    sysfs, the model lives on the underlying disk,
    and LVM and md stacks fail the same way.
  - Measured 2026-12-10: 0 of the 18 manifests on Odin hold `fs_model`;
    - `fs_type`, `fs_uuid` and `hostname` are in all 18,
      `fs_label` in 12.
  - Fix: follow `/sys/block/<name>/slaves/` until a node has none,
    strip the partition suffix (`sda1` to `sda`, `nvme0n1p1` to
    `nvme0n1`, `mmcblk0p1` to `mmcblk0`), then read `device/model`;
    a stack ending in several disks (md RAID, multi-device btrfs)
    records all their models, or the first with a note.
  - Also record that the mount is LUKS-backed;
    in `fs_model` or its own `meta` entry is undecided.
  - Check `fs_label` the same way: the filesystem's own label,
    not the LUKS container's, which can differ.
  - Repro: any btrfs or ext4 on a cryptsetup-opened LUKS2 device.
  - The partition-suffix step also covers plain partitions,
    whose model likewise lives on the parent disk.
- The `could not read` line repeats on every init of layered storage
  and keeps prompting questions; field use suggests printing it once,
  or only under `-v`.

### error-members

- `doc/CONTRIBUTE.md` rules that a domain declares a member
  only when every child inherently has it,
  and types it optional only when its value can be unknown.
- `error.FsDomain` follows it: `path` required, `errno` optional.
- `error.ManifestDomain` and `error.PathDomain` still carry an optional
  `path`; check per child whether the path is inherent:
  - `ManifestDomain`: likely the manifest each error concerns,
    unless a raise site such as `NestedTransaction`'s cannot know it;
  - `PathDomain`: every child concerns a path the user passed in.

### manifest-name

- One name for the manifest file, chosen before `v1.0.0`;
  - used everywhere: option, default filename, docs, error names;
  - candidates so far: "manifest", "repo", a scout-themed word.
- The option's short and long forms follow the name:
  - `-r`/`--repo` or `-m`/`--manifest`;
  - `-r` clashes with the recursion convention
    (`cp`, `rsync`, `grep`), and with `ls -R` beside it.

### rehash-algo

- Changing a manifest's hash algorithm is a rehash, its own subcommand.
- Distinct from the extra hash columns bullet in `### Undecided`.

### field-frictions

From draining loose drives into the two NAS with scout-eda (2026-10);
each is untriaged until a plan picks it up.

- The scan summary counts swept dirs in `gone`:
  - rescans reported 72157 and 78234 gone where only 30128 and 35804 were files;
    - the summary should split files from dirs.
- Hash seeding:
  - moving to a wider-rooted manifest rehashed trees already hashed in other manifests;
    - seeding hashes from another manifest by path,
    - size and mtime would turn that into a stat walk.
  - It overlaps the reroot copy primitive;
    - decide which owns it.
- Lookups by hash (`has`, gate queries) want an index on `file.hash`,
  - if the schema has none.

### lib-interface

- `test/lib/test_import.py` pins the `scout.lib` names the adapters
  import, from the stamp on.
- That list becomes a declared interface in `src/scout/lib/__init__.py`:
  - changed deliberately as verbs land;
  - frozen at the `v1.0.0` cut.

### repo-imports

- `Manifest` imports each repo class by name from its own module.
- `scout.lib.manifest.repo` could be imported as one package instead,
  - used as `repo.MetaRepo`, the package choosing what it exposes;
  - CONTRIBUTE's import rule covers only catalogue modules,
    - so it would gain a line for packages like this one.

### bump-helper

- A schema bump and a release stamp are multi-step procedures,
  - kept by hand until each has run once:
    - a schema bump per CONTRIBUTE's Schema changes;
    - a release per the steps the v0.1.0 stamp follows.
- A `script/` helper could run the mechanical steps,
  - and refuse when one is missing,
    - such as a bump without the snapshot of the version it leaves.

### Undecided

Needs more thought before any of these become tasks.

- `verify`:
  - rehash rows whose stats match and report hash mismatches (bit rot).
  - `md5sum -c` precedent; exit non-zero on any mismatch.
  - Compare before writing: today `--rehash` overwrites the old hash,
    erasing the evidence.
    - equal: a `VERIFIED` change, only `hashed` moves forward;
    - different: a mismatch event and count, the old hash kept,
      since other manifests may hold a good copy under it.
  - Slice the reread over runs, oldest `hashed` first (`### rehash-budget`).
  - `VERIFIED` was removed before MVP, since nothing could claim it:
    - from `RecordChange`'s docstring and `doc/architecture.md`;
    - `verify` reinstates it, as the enum member and both descriptions,
      once a rehash compares before writing.
- `diff`:
  - path-exact tree comparison between two manifests
  - coreutils meaning.
  - Low priority.
- `prune [--older-than]`:
  - delete gone rows past a cutoff.
  - The only thing that removes gone rows.
- JSON and Rich renderers behind the existing interface.
- Named filters (`--new`, `--missing`, `--changed`) once `status` exists.
- Datasette adapter:
  - metadata and canned queries over one or more attached manifests.
- Configuration stack:
  - args, env, config file, `meta` table
    - in precedence order
  - feeding `select_renderer` and policy values like `rehash_after`;
  - and the progress intervals, whose code defaults are
    `LOG_INTERVAL_NS` and `STATUS_INTERVAL_NS` in `cli/progress.py`.
- Symlink ladder:
  - model as records;
    - resolve targets within the same manifest
    - full handling.
- `ctime` and `inode` columns for a stronger skip heuristic.
  - Meaningful on ext4/btrfs/xfs,
    - unreliable or absent on:
      - `exfat`, `fat`, `ntfs`, `apfs`.
- `note` column on `file` for human annotation of gone rows.
- `parent_id` on `dir` if a direct-children query needs it.
- DB abstraction one step past row mappers.
  - Not an ORM.
  - Two candidates:
    - derive `SCHEMA`, `to_row`, `from_row`,
    - and select/insert column lists from dataclass fields;
      - so DDL and mappers cannot drift;
    - and small filter builder turning `get(**filters)` `kwargs` into
      - `WHERE` clause
    - and parameters once for all repos.
  - No sessions, identity maps, or lazy loading.
  - Decide after the repos have settled.
- Prefix matching across hash widths,
  - *(BLAKE3 XOF property)*,
  - so wider digests still match 120-bit manifests.
- Extra hash columns:
  - *(crc32, sha256)*,
  - unindexed,
  - for external cross-referencing.
- `dir.path` versus derived-from-hierarchy as source of truth.
  - Currently path is the only truth after `dir_ancestor` is dropped;
    - revisit if a hierarchy table returns.
- Explore hand-rolled abstractions past the above as per interest:
  - lazy loading and caching first. Roadmap material.
- `report` subcommand:
  - takes the log file,
  - prunes oldest first to a count,
  - opens the browser on a prepopulated issue URL
- Test suite cleanup:
  - shared arranges as fixtures,
  - `test_dir_repo.py` the worst case
- Threaded reads:
  - `DBConnector.reader()` returning a fresh read-only connection per thread;
    - WAL mode at `init`
- A cwd-relative pathspec form, git's `:/` precedent:
  - only if tab completion of root-relative paths bites in use.
