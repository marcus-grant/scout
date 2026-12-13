# test/lib/manifest/test_migrate.py
"""Pin migrate and STEPS in scout.lib.manifest.migrate.
Author: Marcus
Created: 2026-12-13
License: AGPL-3.0-or-later
"""

import pytest

from scout.lib import error, event
from scout.lib.manifest import Manifest
from scout.lib.manifest.migrate import STEPS, Step, migrate


def _recording(calls: list, count: int) -> dict[int, Step]:
    """Return steps 1..count that each record (version, db) into calls."""

    def make(version: int) -> Step:
        return lambda db: calls.append((version, db))

    return {v: make(v) for v in range(1, count + 1)}


class TestMigrate:
    """migrate runs each step from the stored version to the target."""

    def test_steps_from_stored_version_to_target(self, manifest: Manifest) -> None:
        """From stored 2 with three steps, steps 2 and 3 run, each bumping
        the version, and the manifest ends at 4."""
        manifest.meta.schema_version = 2
        calls: list = []
        steps = _recording(calls, 3)

        events = list(migrate(manifest, steps))

        assert events == [event.SchemaStepped(2, 3), event.SchemaStepped(3, 4)]
        assert calls == [(2, manifest.db), (3, manifest.db)]
        assert manifest.meta.schema_version == 4

    def test_current_manifest_runs_nothing(self, manifest: Manifest) -> None:
        """A manifest already at the target yields no event and runs no step."""
        manifest.meta.schema_version = 3
        calls: list = []

        assert list(migrate(manifest, _recording(calls, 2))) == []
        assert calls == []

    def test_failed_step_keeps_last_completed_version(self, manifest: Manifest) -> None:
        """A step that raises leaves the version of the last completed step."""
        manifest.meta.schema_version = 1
        steps = _recording([], 2)

        def boom(db) -> None:
            raise RuntimeError("boom")

        steps[2] = boom

        with pytest.raises(RuntimeError):
            list(migrate(manifest, steps))
        assert manifest.meta.schema_version == 2

    def test_refuses_a_newer_manifest(self, manifest: Manifest) -> None:
        """A version above the target raises error.SchemaTooNew, running no step."""
        manifest.meta.schema_version = 4
        calls: list = []

        with pytest.raises(error.SchemaTooNew):
            list(migrate(manifest, _recording(calls, 2)))
        assert calls == []


class TestSteps:
    """STEPS chains every past schema version to Manifest.SCHEMA_VERSION."""

    def test_covers_every_version_below_current(self) -> None:
        """STEPS has exactly the keys 1 .. SCHEMA_VERSION - 1."""
        assert set(STEPS) == set(range(1, Manifest.SCHEMA_VERSION))
