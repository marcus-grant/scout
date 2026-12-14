# Contributing to Scout

This document is the canonical statement of how work is done in this
repository: how changes are planned, tested, committed, and documented.
Other documents point here rather than restating these rules.

How a change is verified before it is submitted lives in `doc/QA.md`.
This document does not restate it.

Scout produces `.scout.db` files: SQLite manifests of a file tree.
It consumes nothing from other projects at runtime except the `b3c32`
package, which provides the hash every manifest is keyed on.
`depo` and `normpic` use the same hash, and Datasette can open a
manifest directly.
The manifest schema will be documented as a contract once live manifests
exist; until MVP it is a moving target and lives only in code and
`doc/TODO.md`.

## Security

Scout reads file metadata and hashes file contents.
It never prints, logs, or stores file contents.
Only the hasher reads them and only emits hashes.
A path found in a manifest is never opened outside `scan` and `verify`.

Do not read or enumerate shell environment variables.
When a configuration stack exists, it reads environment variables only
through one declared white list of `SCOUT_` prefixed environment var names.

## Ways of working

Every change moves through the same path: plan, review, implement,
verify, submit.
Three roles participate:

- Author: writes the plan, implements it, and reports a short summary
  after each commit.
- Reviewer: signs off the plan before any code is written, and runs
  quality assurance before the change is submitted.
- Maintainer: sets direction, approves, and merges.

Plan-first is the rule.
No implementation begins before the plan is signed off.
The plan is the baseline that review grades against.

The collaborator never has repository access.
All shell output moves by clipboard relay in either workflow below.

In the review workflow, an author and a reviewer are separate parties.

In the stub workflow, the maintainer holds author and maintainer, and
the collaborator holds reviewer.
The collaborator supplies stubs, edit guidance, and diagnosis; the
maintainer writes every test body and implementation.
A stub is a signature and a docstring, nothing else.
One atomic step per exchange, confirmed before the next begins.
This is the default workflow for this repository.

## Planning

`doc/TODO.md` is the tracker.
A change begins as a written plan there: a branch-named section with an
ordered task list precise enough that following it top to bottom
produces the change.

A well-formed plan:

- Opens with the branch task: `git checkout -b <prefix>/<slug>`.
- Runs as spec-then-test-then-implement cycles grouped by behavior.
  Each cycle names the test that pins it.
- Names the test that closes every known boundary or trap.
- States scope concretely: which files change and roughly how much.
- Closes with a `Doc:` commit for any documentation the work changed or
  invalidated, then a `Pln:` commit deleting the completed tasks from
  `doc/TODO.md`.
  Either is skipped only deliberately.

A plan whose cycles all land in one function has the wrong units;
decompose first.
A parameter that exists only to branch behavior is a missing type.

## Test-driven development

Test-driven development is the default for any change that alters
behavior.

The rhythm for a PR states its acceptance first:

1. Plan the e2e claim the PR's feature adds, as a new test or as an
   extension to an existing one, by name.
   An e2e test touches only the CLI (`CliRunner`, in-process) and the
   DB file (`sqlite3`), never `scout.lib` internals.
2. Green the unit tests it depends on, red-green-refactor,
   one behavior at a time.
3. Write the e2e claim in the commit that makes it pass.
   A PR that only restructures adds none;
   the existing e2e tests guard it unchanged.

e2e tests confirm a whole flow; they are never a behavior's only coverage.

Red-green-refactor is a working rhythm, not a commit boundary.
Every commit leaves the suite green.
e2e tests carry `@pytest.mark.e2e`; `just test -m "not e2e"` is the
fast loop.

Before writing tests,
read the `conftest.py` files covering the area, the neighboring test modules,
and the shared assertion helpers in `test/assertion.py`.
Fixtures are the zero-arg calls of factories with override kwargs;
a test that rebuilds a factory's work inline is a duplicate.
A test module is named for the source module it pins;
a package's `__init__.py` is pinned in `test_<package>.py`.
A blank line separates Arrange from Act when Arrange is more than a few lines;
a one-line Act whose Assert reads straight off it
may share a block with that Assert.

A test that is hard to arrange means the code is drawn wrong;
redraw it before writing the test and plan the change before proceeding.
I/O stays at the outer edge;
deciding functions take plain values, never the `Manifest` or the disk.
Seam parameter with real default is only for input that can't be passed as data.
Monkeypatch only a system Scout does not control (OS, web endpoint),
reached through an entry point that takes no arguments,
like the CLI in an e2e test.

A unit's tests pin its own duties; a caller's tests pin only wiring.
When a unit's duties are split out to a new unit,
the old unit's tests are audited in the same change:
they keep its remaining duty and a wiring case for what moved.
A test that asserts a callee's duty through its caller is misplaced,
and an arrangement that reaches through a layer to force one is a smell.
A smell raised in review is a question about the design,
answered by rereading the test and the code together,
never by defending the test as written.

### Renderers

Porcelain output is pinned by string comparison against fixed records.
Subcommand tests use a collecting fake renderer and assert on records,
not text.
Rich output, when it exists, is pinned structurally, never visually.

## Commits and branches

### The pre-commit gate

`just check` runs, in this order, and all must pass:

1. `uv run ruff check`
2. `uv run pyright`
3. `uv run pytest` (the full suite)

The justfile follows this list; a change here changes the recipe.
Use `uv run`, never a bare interpreter.
`ruff check` enforces import sorting (I001), not line length;
`just lint --fix` sorts imports in place.

### Commit sizing

A commit is a self-contained unit of related work that leaves the tree
green.
Around 300 lines is a soft ceiling; two to eight commits per change is
typical.
A coherent, slightly larger commit beats fragmenting one behavior.

### Commit message format

The `commit-msg` hook in `script/hook/` enforces:

- Title at most 50 characters, `<Prefix>: <Title>`, capital after the
  prefix.
- Body lines at most 72 characters, `-` bullets with nested detail,
  even indentation, no wrapped continuation lines.
- No signature block: no emoji, links, or co-authored-by lines.

Prefixes: `Pln:` planning, `Ft:` feature, `Fix:` bug fix, `Ref:` pure
refactor, `Doc:` documentation, `Chr:` chore, `Tst:` test-only.

### Branch names

Lowercase prefix, slash, kebab-case slug: `ft/scanner`,
`ref/drop-dir-ancestor`.
Refer to other work by branch name, never by position.

## Coordinating work across roles

- Shell output moves by clipboard relay; requests are targeted greps
  and line ranges, not whole files.
- One command per exchange.
  Multi-command blocks are brace-grouped before the pipe.
  Never `cd`; never inline comments in shell commands; never heredocs.
- A commit is delivered as the `git add` command and the commit message
  in separate fences.
  The coordinator writes commit messages.
- Every proposed change is a fenced block with its destination stated
  next to it: the file path and enough context to place it.
- A fence containing a fence uses four or five outer backticks.
- Terse and direct; one topic at a time; questions front-loaded, never
  batched; one concrete recommendation, not a menu.
- State a correction once and move on.
- Escalate scope changes; never fold them in silently.
- Read the code before making a claim about it.

### Relay hygiene

Shell output reaches the collaborator through `cc`, a local clipboard
utility that copies stdin to the system clipboard.
*(`OSC 52`, falling back to `wl-copy` under Wayland)*.
Every command the collaborator provides ends in `| cc`, with stderr
merged (`2>&1 | cc`) when failure output matters.

- Bound all output before it runs: pipe through `head`, `tail`,
  `wc -l`, or a count.
  One unbounded command can flood the channel.
- When the answer is "did this differ", relay the count, not the
  difference.
- Never `cd`; run everything from the repository root.
- Brace-group multiple commands before the pipe so an intermediate
  failure halts loudly.

## Style and formatting

Applies to all text: code, comments, docstrings, commit messages, PR
descriptions.

- ASCII only.
  No em dashes, arrows, emoji, or decorative Unicode.
- Line length: commit body 72, prose 80, Python 88.
  - 88 is the target for code; ruff does not enforce it (E501 is off).
  - A docstring or string that cannot wrap may run over,
    - only where a wrap would hurt readability.
- In prose, sentence-ending punctuation is followed by a newline.
- Singular directory names: `doc/`, `test/`, `script/`.
- Nested bullet lists for related detail.

Code conventions:

- Functions carry a docstring.
  Code is type annotated; dataclasses for basic data structures.
- Stored paths are `PurePosixPath`,
  - imported as `from pathlib import PurePosixPath as PPP`.
  - `Path` exists only at the I/O boundary (scanner, `DBConnector`, CLI).
- Imports:
  - Catalogue modules are imported as modules and...
    - used qualified (`error.Unreadable`, `event.InitDone`).
  - A catalogue module is broadly a list of:
    - many peer types told apart mainly by type;
      - `error`, `scout.lib.event`, `scout.cli.event`.
  - Every other module, `models` included, is name-imported,
    - to avoid stutter and long qualified access.
  - A local that collides with a catalogue name is renamed (`evt`).
  - Two catalogues of one name in a module take `as` aliases:
    - (`cli_event`, `lib_event`).
  - Ruff's isort decides import order and merging.
- Errors: `from scout.lib import error`, used as `error.<Name>`.
  - One hierarchy rooted at `error.ScoutDomain`;
    - every class is constructible from its message and...
    - the members its condition cannot exist without.
  - Names ending in `Domain` group errors and...
    - declare a member only when every child inherently has it;
    - type it optional only when its value can be unknown (`errno`);
    - older domains with optional members listed in ROADMAP `### error-members`;
    - concrete errors carry no `Error` suffix.
  - `error.ScoutUnknown.wrap` rewraps what Scout did not predict.
  - Raised closest to where the concern lies;
    - excepted at the highest boundary best placed to resolve them.
    - Usually that is an adapter boundary (the CLI, a plugin), but not always.
    - Sometimes it is in the lib,
      - which resolves to values in an operation's event stream (`ReadFailed`).
    - `scout_command` catches at the subcommand & maps to message and exit code.
- Tables:
  - a `Repo`:
    - owns one table,
    - reads and writes,
    - and holds its `SCHEMA` and every statement as class constants;
    - `WHERE` fragments are literals in the class and values are always bound.
  - A query reads across tables, never writes, and is named for what it returns.
    - *(`Claimed`, as `manifest.claimed`)*
  - A service updates across repos: one concern's writes that no
    single repo can own without branching its responsibilities;
    - the term is Fowler's Service Layer in the strict sense only.
    - Named by its concern alone (`GoneSubtree`, as `manifest.gone_subtree`).
    - `Manifest` composes services and never implements one.
    - A service may read along the way, but a read-only concern is a query,
      - and one table's logic stays in that table's repo.
    - The lib root modules contain:
      - neither repo, query, nor services
      - `util` is another useful place for pure functions with no clear home.
    - What fits neither repo, query, nor service lives in a lib.
    - Eventually a better grouping that collects some of these emerges.
- Transactions:
  - committing is `Manifest`'s act alone;
    - repos, services, and verbs never commit.
  - `DBConnector` holds one auto-commit connection;
  - `with manifest:` and `with manifest.commit_every(n):`
    - are the only transaction boundaries.
- Timestamps in manifests are int64 nanoseconds since the epoch, UTC.
  - One conversion on the way in;
    - every comparison is an integer compare.
  - `file.hashed` and every `gone` hold a `scan.started`.
- Match neighboring files.
  - Verify a library is available before using it.
- PEP 8 and ruff defaults.
- Every module opens with its repo-relative path as comment,
  - then a docstring:
    - one-sentence purpose,
    - `Author:`, `Created:` (ISO date),
    - `Revised: [...]`, a list of ISO dates,
      when the module has been majorly revised or moved;
    - `License: AGPL-3.0-or-later` last,
      the one license for the whole repo.

## Schema changes

`Manifest.SCHEMA_VERSION` is the version `init` writes.
`scout migrate` brings an older manifest current,
one step per version, through `STEPS` in `scout.lib.manifest.migrate`.

- A step:
  - takes only the `DBConnector` and holds its own SQL as literals;
  - is a deterministic function of the manifest's contents;
    - no clock, no randomness, no host state;
  - runs in one transaction with its `schema_version` bump.
- A PR bumping `SCHEMA_VERSION`:
  - adds the snapshot of the version it leaves,
    - by `script/schema-snapshot REF VERSION`,
    - with REF the last commit writing that version;
    - the dump is reviewed in the diff;
  - adds its step to `STEPS`.
- Each step is tested on its own:
  - arranged by `factory.mk_manifest_at` at the version it leaves;
  - its schema afterward equals the next version's snapshot,
    - or `init`'s schema while that version is current;
  - and its data rules are pinned beside it.

## Documentation discipline

A fact lives in exactly one place.
Facts Scout owns live in one document each under `doc/`, and other
documents link there.

Every document is reachable from the root README through a chain of
links.
`README.md` links only to `doc/README.md`.
Each directory's README indexes its peers and links one level down to
subdirectory READMEs, never deeper.

Documentation is written for a developer reading it cold.
Never reference assistant sessions or conversation structure.

`doc/TODO.md` is append-and-prune.
Find a section with `grep -n`, view a few lines, edit surgically.
The final commit of a change deletes its completed task lines.
There is no CHANGELOG until MVP tags exist.
