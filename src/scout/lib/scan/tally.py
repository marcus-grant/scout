# src/scout/lib/scan/tally.py
"""Count what a scan reports, and freeze the counts into its Summary.
Author: Marcus
Created: 2026-10-15
License: AGPL-3.0-or-later
"""

from dataclasses import dataclass

from scout.lib import event
from scout.lib.models import RecordChange


@dataclass(frozen=True)
class Summary:
    """A scan's window, its stat'ed files split by change (added, updated, matched),
    rows marked gone, and errors: failures at any path, stat'ed files included."""

    started: int
    finished: int
    added: int
    updated: int
    matched: int
    errors: int
    gone: int


class ScanTally:
    """Live counts of one scan's events; one instance per run."""

    def __init__(self) -> None:
        """Start every count at zero."""
        self._counts = {enum_member: 0 for enum_member in RecordChange}
        self._errors = 0
        self._gone = 0
        self._bytes_hashed = 0

    def see(self, evt: event.Event) -> None:
        """Count one event: FileScanned by its change, and its size in hashed
        bytes when it was hashed and not matched; RecordGone; ReadFailed."""
        if isinstance(evt, event.FileScanned):
            self._counts[evt.change] += 1
            if evt.change is not RecordChange.MATCHED and evt.record.hash is not None:
                self._bytes_hashed += evt.record.stat.size
        elif isinstance(evt, event.RecordGone):
            self._gone += 1
        elif isinstance(evt, event.ReadFailed):
            self._errors += 1

    def summary(self, started: int, finished: int) -> Summary:
        """Freeze the counts into a Summary for the given window."""
        return Summary(
            started,
            finished,
            self._counts[RecordChange.ADDED],
            self._counts[RecordChange.UPDATED],
            self._counts[RecordChange.MATCHED],
            self._errors,
            self._gone,
        )

    def files_seen(self) -> int:
        """How many files the scan saw: every FileScanned, whatever its change."""
        return sum(self._counts.values())

    def bytes_hashed(self) -> int:
        """How many bytes the scan hashed: the size of every file it hashed."""
        return self._bytes_hashed
