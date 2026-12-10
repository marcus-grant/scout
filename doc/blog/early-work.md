# Early work, through a working scan

- Covers:
  - a first attempt, 2024-02-01 to 2024-06-07,
    `Init repo w/ github.python.gitignore` (604141f)
    to `Merge PR #28 from marcus-grant/24` (071b5df);
  - a gap of over two years with no commits;
  - the restart, 2026-09-03 to 2026-09-22,
    `Doc: Add TODO with MVP plan and optional work` (9f1576e)
    to `Merge: PR#35 ft/scan` (e40f26d);
  - the restructure after it, to `Mrg: PR #44 ref/scan-interface`
    (c44ac85, 2026-10-22), the build later pinned on the homelab hosts.
- Check: `git log` over those ranges; `doc/TODO.md` and `doc/ROADMAP.md`
  as of 9f1576e and as of c44ac85.

## Writing prompts

- The first attempt: what it built, and why it stalled.
- Restarting plan-first: an MVP defined as `init`, `scan`
  and raw `sqlite3` queries.
- Salvage: `Chr: Salvage pre-MVP test suite` (32e0cf1),
  then deleting it once ported (b2cbd14).
- The schema PR (`Merge: PR#33 ft/schema`, 88180e9):
  - typed errors, repos per table, one connection,
    `with manifest:` transactions;
  - nanosecond integer timestamps throughout.
- `scout init` (`Merge: PR#34 ft/init-port`, 85abab1).
- The first working `scan`:
  `Ft: Add the scout scan verb, e2e green` (34b997d).
- Splitting the scan into small modules, PR#37 to PR#44:
  - models, walk, manifest package and services,
    scan session, scan interface;
  - lib emits typed events, the CLI renders them.
- Working rules that took shape: plan-first, TDD,
  `doc/CONTRIBUTE.md` and `doc/QA.md`, the acceptance run.