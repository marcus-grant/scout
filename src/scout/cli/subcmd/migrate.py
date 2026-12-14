# src/scout/cli/subcmd/migrate.py
"""The scout migrate subcommand: step a manifest's schema to the latest.
Author: Marcus
Created: 2026-12-13
License: AGPL-3.0-or-later
"""

import sys
from collections.abc import Callable
from pathlib import Path

import click

from scout.cli import event
from scout.cli.command import scout_command
from scout.cli.progress import OutputSink
from scout.cli.render import porcelain
from scout.lib.manifest import Manifest
from scout.lib.manifest.migrate import STEPS
from scout.lib.manifest.migrate import migrate as lib_migrate


def run_migrate(path: Path, emit: Callable[[event.CliEvent], None]) -> None:
    """Connect to the manifest at path, migrate it, emit one MigrateDone."""
    manifest = Manifest.connect(path)
    before = manifest.meta.schema_version
    for _ in lib_migrate(manifest, STEPS):
        pass
    emit(event.MigrateDone(manifest.db.path, before, manifest.meta.schema_version))


@scout_command("migrate")
@click.option(
    "-r",
    "--repo",
    type=click.Path(path_type=Path),
    default=".",
    help="Manifest file, or the directory holding .scout.db.",
)
def migrate(repo: Path) -> None:
    """Step the manifest at REPO to the latest schema; REPO may be its directory."""
    sink = OutputSink(sys.stdout, sys.stderr)
    run_migrate(repo, lambda e: sink.write(porcelain.render(e)))
