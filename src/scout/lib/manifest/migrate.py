# src/scout/lib/manifest/migrate.py
"""Migrate: step a manifest's schema up to the latest version.
Author: Marcus
Created: 2026-12-13
License: AGPL-3.0-or-later
"""

from collections.abc import Callable, Generator, Mapping
from pathlib import PurePosixPath as PPP

from scout.lib import event
from scout.lib.manifest import Manifest
from scout.lib.manifest.repo.db_connector import DBConnector
from scout.lib.util import check_schema_version

type Step = Callable[[DBConnector], None]

# From-version to the step that leaves it.
STEPS: dict[int, Step] = {}


def migrate(
    manifest: Manifest, steps: Mapping[int, Step]
) -> Generator[event.SchemaStepped, None, None]:
    """Run each step from the stored version up to len(steps) + 1."""
    current = len(steps) + 1
    path = PPP(manifest.db.path.as_posix())
    check_schema_version(manifest.meta.schema_version, current, path)
    for version in range(manifest.meta.schema_version, current):
        with manifest:
            steps[version](manifest.db)
            manifest.meta.schema_version = version + 1
        yield event.SchemaStepped(version, version + 1)
