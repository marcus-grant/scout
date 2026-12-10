# Inspiration and usage needs

- Covers: the reasons behind Scout, from before the first commit,
  `Init repo w/ github.python.gitignore` (604141f, 2024-02-01).
- Check:
  - `README.md`, its opening and its `## Credit` section;
  - `doc/CONTRIBUTE.md`, its opening paragraphs on `.scout.db` and b3c32;
  - git-annex is not yet named anywhere in the repo; confirm from memory.

## Writing prompts

- The usage needs:
  - inventory of homelab disks, including drives offline most of the time;
  - finding duplicates by content, not by name;
  - asking which files on an old disk already made it to the NAS.
- The manifest is the product:
  - one SQLite file per store, read-only against the store itself;
  - for offline media, the last scan is the record until the next check.
- Simon Willison's Datasette and data journalism:
  - the idea of publishing data as plain SQLite and asking it questions;
  - turned on your own file trees, the data set you wrestle with most;
  - a manifest opens in Datasette directly, its schema meant to be legible;
  - `README.md`'s `## Credit` names Datasette;
    data journalism as an influence is not yet stated in the repo.
- git-annex: location tracking and copy counts,
  taken without its git-based storage.
- One hash across projects: b3c32, shared with `depo` and `normpic`.
- No `apply` verb: moving, copying and deleting stay manual,
  guided by what Scout records.
