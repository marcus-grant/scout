# src/scout/cli/event.py
"""Verb events: one frozen dataclass per fact a verb can emit.
Author: Marcus
Created: 2026-09-15
License: AGPL-3.0-or-later
"""

from dataclasses import dataclass
from pathlib import Path
from pathlib import PurePosixPath as PPP

from scout.lib import error
from scout.lib.models import FileRecord, RecordChange, RecordKind


@dataclass(frozen=True)
class CliEvent:
    """Root of every verb event; renderers dispatch on concrete types."""


@dataclass(frozen=True)
class InitDone(CliEvent):
    """Init succeeded: where the manifest is, what it roots, what was unread."""

    repo: Path
    root: Path
    missing: tuple[str, ...]


@dataclass(frozen=True)
class MigrateDone(CliEvent):
    """Migrate finished: the manifest and its schema before and after."""

    repo: Path
    before: int
    after: int


@dataclass(frozen=True)
class ScanFile(CliEvent):
    """One file processed: its root-relative path, its row, its outcome."""

    path: PPP
    file: FileRecord
    change: RecordChange


@dataclass(frozen=True)
class ScanGone(CliEvent):
    """One row marked gone this scan: its root-relative path and its kind."""

    path: PPP
    kind: RecordKind


@dataclass(frozen=True)
class ScanError(CliEvent):
    """A file or directory the scan could not read."""

    path: PPP
    error: error.FsDomain


@dataclass(frozen=True)
class ScanAccessLost(CliEvent):
    """An unlistable dir with records claimed under it: its root-relative path."""

    path: PPP


@dataclass(frozen=True)
class ScanExcluded(CliEvent):
    """One recorded path the scan left untouched because it was excluded."""

    path: PPP


@dataclass(frozen=True)
class ScanFinished(CliEvent):
    """A scan ended: its window, the count per outcome, gone by kind, errors."""

    started: int
    finished: int
    added: int
    updated: int
    matched: int
    gone_files: int
    gone_dirs: int
    errors: int
