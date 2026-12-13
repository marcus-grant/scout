# test/lib/test_util.py
"""Pin the pure helpers in scout.lib.util.
Author: Marcus
Created: 2026-09-15
License: AGPL-3.0-or-later
"""

from collections.abc import Callable
from pathlib import Path
from pathlib import PurePosixPath as PPP

import pytest
from assertion import assert_err_fields

from scout.lib import error
from scout.lib.util import check_schema_version, is_excluded, to_rel


class TestToRel:
    """to_rel maps a path to root-relative PPP or raises NotUnderRoot."""

    def test_absolute_under_root_relativizes(self, tmp_path: Path) -> None:
        """An absolute path under root returns its relative PPP."""
        given, expect = tmp_path / "subdir/file.txt", PPP("subdir/file.txt")
        assert to_rel(given, tmp_path) == expect

    def test_str_input_matches_path_input(self, tmp_path: Path) -> None:
        """The same location as str and as Path yield the same PPP."""
        given_str = str(given_path := tmp_path / "subdir/file.txt")
        assert to_rel(given_str, tmp_path) == to_rel(given_path, tmp_path)

    @pytest.mark.parametrize(
        "make_bad",
        [
            lambda root: root / "..",
            lambda root: root / ".." / "elsewhere",
            lambda _: Path("/definitely/elsewhere"),
        ],
    )
    def test_rejects_escape(
        self, tmp_path: Path, make_bad: Callable[[Path], Path]
    ) -> None:
        """A path resolving outside root raises error.NotUnderRoot."""
        bad_posix = (bad := make_bad(tmp_path)).as_posix()
        with pytest.raises(error.NotUnderRoot) as exc:
            to_rel(bad, tmp_path)
        assert_err_fields(exc, bad_posix, path=PPP(bad_posix))

    def test_root_itself_is_dot(self, tmp_path: Path) -> None:
        """root maps to PPP('.'), the root dir row's path."""
        assert to_rel(tmp_path, tmp_path) == PPP(".")


class TestIsExcluded:
    """is_excluded on plain PPP values, no disk."""

    def test_listed_path_is_excluded(self) -> None:
        """A path in exclude is excluded."""
        assert is_excluded(PPP("a"), frozenset({PPP("a")}))

    def test_path_under_listed_dir_is_excluded(self) -> None:
        """A path below an excluded directory is excluded."""
        assert is_excluded(PPP("a/b/c"), frozenset({PPP("a")}))

    def test_sibling_sharing_a_prefix_is_not_excluded(self) -> None:
        """With b excluded, ba and a.txt are not."""
        assert not is_excluded(PPP("ba"), frozenset({PPP("b")}))
        assert not is_excluded(PPP("a.txt"), frozenset({PPP("b")}))


class TestCheckSchemaVersion:
    """check_schema_version refuses versions Scout never wrote or cannot read."""

    @pytest.mark.parametrize("version", (0, -1))
    def test_rejects_below_one(self, version: int) -> None:
        """A version below 1 raises error.NotAManifest."""
        path = PPP("/m/.scout.db")
        with pytest.raises(error.NotAManifest) as exc:
            check_schema_version(version, 1, path)
        words = ("schema_version", str(version), "/m/.scout.db")
        assert_err_fields(exc, *words, path=path)

    def test_rejects_above_current(self) -> None:
        """A version above current raises error.SchemaTooNew
        telling the user to update Scout."""
        path = PPP("/m/.scout.db")
        with pytest.raises(error.SchemaTooNew) as exc:
            check_schema_version(3, 2, path)
        words = ("schema_version", "3", "/m/.scout.db", "update scout")
        assert_err_fields(exc, *words, path=path)

    @pytest.mark.parametrize("version", (1, 2))
    def test_accepts_one_through_current(self, version: int) -> None:
        """A version from 1 to current returns without raising."""
        assert check_schema_version(version, 2, PPP("/m/.scout.db")) is None
