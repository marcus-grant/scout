# test/e2e/test_migrate.py
"""Pin scout migrate end to end: CLI in, meta rows out, through sqlite3 only.
Author: Marcus
Created: 2026-12-13
License: AGPL-3.0-or-later
"""

import sqlite3 as sql
from pathlib import Path

import factory
import pytest
from click.testing import CliRunner

from scout.cli import main

_VERSION_Q = "SELECT value FROM meta WHERE property = 'schema_version'"


@pytest.mark.e2e
class TestMigrate:
    """scout migrate leaves a current manifest alone and refuses a newer one."""

    def test_current_manifest_left_alone(self, tmp_path: Path) -> None:
        """A manifest at the latest schema reports it and keeps schema_version 1."""
        factory.mk_manifest(tmp_path)

        result = CliRunner().invoke(main, ["migrate", "-r", str(tmp_path)])

        assert result.exit_code == 0
        assert "already at schema 1" in result.output
        with sql.connect(tmp_path / ".scout.db") as conn:
            assert conn.execute(_VERSION_Q).fetchone()[0] == "1"

    @pytest.mark.parametrize("subcommand", ("migrate", "scan"))
    def test_newer_manifest_refused(self, tmp_path: Path, subcommand: str) -> None:
        """A manifest at schema 9999 is refused, telling the user to update Scout."""
        factory.mk_manifest(tmp_path)
        with sql.connect(tmp_path / ".scout.db") as conn:
            q = "UPDATE meta SET value = ? WHERE property = 'schema_version'"
            conn.execute(q, ("9999",))

        result = CliRunner().invoke(main, [subcommand, "-r", str(tmp_path)])

        assert result.exit_code != 0
        assert "update scout" in result.output.lower()
