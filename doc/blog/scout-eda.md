# scout-eda: dogfooding through SQL over manifests

- Covers: 2026-10-22 to 2026-12-10,
  from `Mrg: PR #44 ref/scan-interface` (c44ac85),
  the build pinned on the homelab hosts,
  to `Mrg: PR#48 fix/gone-split` (e934f40).
- Check:
  - `doc/ROADMAP.md`, `### field-frictions`,
    recorded in `Pln: Close scan-cli and record its findings` (2196548);
  - `doc/TODO.md`, `### ls-files`, `### absent`, `### grow`
    and `### hash-seeding`;
  - `Merge: PR#45 ft/scan-cli` (10303ab),
    `Merge: PR#47 fix/unreadable-rows` (ab07c2d),
    `Mrg: PR#48 fix/gone-split` (e934f40);
  - the scout-eda workspace is its own repository, not this one.

## Writing prompts

- The job: draining many drives into two mirrored NAS,
  proving every file landed on both before a drive is retired.
- The method: one manifest per drive and per NAS,
  `ATTACH` several in `sqlite3`, the delete gate as a SQL query.
- The approach comes from Simon Willison's Datasette
  and data journalism more broadly:
  - publish the data as plain SQLite, then ask it questions in SQL;
  - exploratory analysis first, tools built once the questions settle;
  - `README.md`'s `## Credit` names Datasette;
    data journalism as an influence is not yet stated in the repo.
- Raw SQL as the trial ground for future subcommands:
  - the gate query became the plan for `ls-files`, `absent` and `present`.
- What the field showed, and what changed before MVP:
  - gone counts mixing files and dirs, split by PR#48;
  - unreadable files recorded inconsistently, given rows by PR#47;
  - progress with no rate or time, reworked in PR#45;
  - `fs_model` unreadable on layered storage, still open in ROADMAP.
- Subtrees:
  - reference manifests rooted at intake directories, with excludes;
  - moving to whole-NAS references meant rehashing trees
    other manifests had already hashed;
  - that need became `### grow` and `### hash-seeding`.
- Manifest copies on several hosts, the host's copy usually newest:
  nothing told two copies of one manifest apart from two manifests.
