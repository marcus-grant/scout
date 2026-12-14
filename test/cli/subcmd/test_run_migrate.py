# test/cli/subcmd/test_run_migrate.py
"""Pin run_migrate: a manifest in, one MigrateDone out, through a collecting emit.
Author: Marcus
Created: 2026-12-13
License: AGPL-3.0-or-later
"""

from scout.cli import event
from scout.cli.subcmd.migrate import run_migrate
from scout.lib.manifest import Manifest


class TestRunMigrate:
    """run_migrate connects, migrates, and emits one MigrateDone."""

    def test_current_manifest_emits_done(self, manifest: Manifest) -> None:
        """A manifest already at the latest schema emits MigrateDone(repo, 1, 1)."""
        collected: list[event.CliEvent] = []
        run_migrate(manifest.db.path, collected.append)
        assert collected == [event.MigrateDone(manifest.db.path, 1, 1)]
