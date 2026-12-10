# From dogfooding to manifest identity and migrations

- Covers: 2026-12-04 to 2026-12-10,
  from `Pln: Sequence the pre-MVP fixes and manifest ID` (eaa2956)
  to `Pln: Plan migrate, manifest-id and the stamp` (539f8f6).
- Check:
  - `doc/TODO.md`, `### migrate`, `### manifest-id`, `### Stamp v0.1.0`;
  - `doc/ROADMAP.md`, `### meta`, `### fs-detail`, `### lib-interface`,
    and the `verify` bullet under `### Undecided`;
  - the code that lands with `### migrate` and `### manifest-id`,
    once merged.

## Writing prompts

- What dogfooding showed about identity:
  - manifest copies spread across hosts, the host's copy usually newest;
  - nothing told two copies of one manifest apart from two manifests.
- What a manifest ID needs, and what it does not:
  - unique without coordination, stable across copies;
  - no time order, no secrecy, no information carried in it.
- UUID families compared: name-based (v3, v5) against time and random
  (v1, v4, v7), and where Scout's ID sits.
- Minting from `root`, `created`, `fs_uuid` and a nonce:
  - why `fs_uuid`: both NAS mount at the same path;
  - why the stored ID is authoritative and never recomputed.
- A frozen, versioned byte layout, `scout-id/1`,
  pinned by the exact bytes entering the hasher.
- Migrations:
  - forward-only steps keyed by the version they upgrade from;
  - steps hold their own SQL, since the current repos keep changing;
  - steps are deterministic, so copies migrated apart agree;
  - frozen schema snapshots per version;
  - building the infrastructure in its own PR,
    before the first schema change.
- `scout meta`: one subcommand instead of one per key,
  with which keys may be set left open.
- Scope lines drawn:
  - lineage across `grow` and split left to the server project;
  - `VERIFIED` removed until a rehash compares before writing.