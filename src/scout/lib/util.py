# src/scout/lib/util.py
"""Pure helpers shared across scout.lib; no I/O, no state.
Author: Marcus
Created: 2026-09-15
License: AGPL-3.0-or-later
"""

from collections.abc import Set as AbstractSet
from pathlib import Path
from pathlib import PurePosixPath as PPP

from scout.lib import error


def _make_rel_err(path: Path, root: Path) -> error.NotUnderRoot:
    """Make the error.NotUnderRoot error given the path and root used."""
    msg = f"path not under root {root.as_posix()}: {path.as_posix()}"
    return error.NotUnderRoot(msg, PPP(path.as_posix()))


def to_rel(path: Path | str, root: Path) -> PPP:
    """Map path to a root-relative PPP; raise error.NotUnderRoot on escape."""
    _path = Path(path) if isinstance(path, str) else path
    try:
        rel_str = _path.relative_to(root).as_posix()
    except ValueError as val_err:
        raise _make_rel_err(_path, root) from val_err
    if ".." in _path.parts:
        raise _make_rel_err(_path, root)
    return PPP(rel_str)


def is_excluded(rel: PPP, exclude: AbstractSet[PPP]) -> bool:
    """True when rel, or a directory above it, is in exclude."""
    return rel in exclude or any(p in exclude for p in rel.parents)


def check_schema_version(version: int, current: int, path: PPP) -> None:
    """Refuse a schema_version below 1 or above current."""
    if version < 1:
        msg = f"schema_version {version} at {path}: not a scout manifest"
        raise error.NotAManifest(msg, path=path)
    if version > current:
        msg = f"schema_version {version} at {path} is above {current}: update Scout"
        raise error.SchemaTooNew(msg, path=path)
