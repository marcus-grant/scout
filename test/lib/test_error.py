# test/lib/test_error.py
"""Pin the ScoutDomain error hierarchy in scout.lib.error.
Author: Marcus
Created: 2026-09-08
License: AGPL-3.0-or-later
"""

import inspect
from collections.abc import Callable
from pathlib import PurePosixPath as PPP
from typing import cast

import pytest

from scout.lib import error

HIERARCHY: dict[type[error.ScoutDomain], type[error.ScoutDomain]] = {
    error.ScoutUnknown: error.ScoutDomain,
    error.ManifestDomain: error.ScoutDomain,
    error.NotAManifest: error.ManifestDomain,
    error.BadSchemaVersion: error.ManifestDomain,
    error.ManifestExists: error.ManifestDomain,
    error.NoManifest: error.ManifestDomain,
    error.NestedTransaction: error.ManifestDomain,
    error.HashDomain: error.ScoutDomain,
    error.BadHash: error.HashDomain,
    error.UnpairedHash: error.HashDomain,
    error.PathDomain: error.ScoutDomain,
    error.NotUnderRoot: error.PathDomain,
    error.RepoParentMissing: error.PathDomain,
    error.TargetNotDir: error.PathDomain,
    error.ExcludeMissing: error.PathDomain,
    error.FsDomain: error.ScoutDomain,
    error.Unreadable: error.FsDomain,
}


def defined_errors() -> set[type[error.ScoutDomain]]:
    """Return every ScoutDomain subclass defined in scout.lib.error."""
    return {
        cls
        for _, cls in inspect.getmembers(error, inspect.isclass)
        if issubclass(cls, error.ScoutDomain)
        and cls is not error.ScoutDomain
        and cls.__module__ == error.__name__
    }


class TestScoutDomain:
    """ScoutDomain is the root every Scout error descends from."""

    def test_is_exception(self) -> None:
        """ScoutDomain raises and is caught as a plain Exception."""
        with pytest.raises(Exception, match="x"):
            raise error.ScoutDomain("x")


class TestHierarchy:
    """Every error is caught by the parent HIERARCHY names for it."""

    @pytest.mark.parametrize(("child", "parent"), HIERARCHY.items())
    def test_child_caught_by_parent(
        self, child: type[error.ScoutDomain], parent: type[error.ScoutDomain]
    ) -> None:
        """Raising child is caught by except parent."""
        make = cast(Callable[..., error.ScoutDomain], child)
        takes_path = "path" in inspect.signature(child.__init__).parameters
        err = make("x", path=PPP("y")) if takes_path else make("x")
        with pytest.raises(parent, match="x"):
            raise err


class TestCoverage:
    """HIERARCHY names every error error.py defines, and nothing else."""

    def test_hierarchy_matches_module(self) -> None:
        """The set of defined errors equals the set HIERARCHY pins."""
        assert defined_errors() == set(HIERARCHY)


class TestManifestDomain:
    """ManifestDomain carries the optional path its children inherit."""

    @pytest.mark.parametrize(
        "cls", [c for c, p in HIERARCHY.items() if p is error.ManifestDomain]
    )
    def test_carries_optional_path(self, cls: type[error.ManifestDomain]) -> None:
        """path is None by default and stored when given, on every child."""
        assert cls("x").path is None
        assert cls("x", path=PPP("y")).path == PPP("y")


class TestScoutUnknown:
    """ScoutUnknown rewraps an exception Scout did not predict."""

    def test_wrap_keeps_cause(self) -> None:
        """wrap sets __cause__ to the wrapped exception."""
        err = error.ScoutUnknown.wrap(cause := RuntimeError("boom"))
        assert err.__cause__ is cause

    def test_wrap_message_names_cause(self) -> None:
        """str() of a wrapped error is the cause's type name and message."""
        cause = RuntimeError("boom")
        assert str(error.ScoutUnknown.wrap(cause)) == "RuntimeError: boom"


class TestHashDomain:
    """HashDomain carries the optional code its children inherit."""

    @pytest.mark.parametrize(
        "cls", [c for c, p in HIERARCHY.items() if p is error.HashDomain]
    )
    def test_carries_optional_code(self, cls: type[error.HashDomain]) -> None:
        """code is None by default and stored when given, on every child."""
        assert cls("x").code is None
        assert cls("x", code="y").code == "y"


class TestPathDomain:
    """PathDomain carries the optional path its children inherit."""

    @pytest.mark.parametrize(
        "cls", [c for c, p in HIERARCHY.items() if p is error.PathDomain]
    )
    def test_carries_optional_path(self, cls: type[error.PathDomain]) -> None:
        """path is None by default and stored when given, on every child."""
        assert cls("x").path is None
        assert cls("x", path=PPP("y")).path == PPP("y")

    def test_target_not_dir_carries_optional_role(self) -> None:
        """role is None by default and stored when given."""
        assert error.TargetNotDir("x").role is None
        assert error.TargetNotDir("x", role="y").role == "y"


class TestFsDomain:
    """FsDomain carries the required path & optional errno its children inherit."""

    @pytest.mark.parametrize(
        "cls", [c for c, p in HIERARCHY.items() if p is error.FsDomain]
    )
    def test_carries_path_and_optional_errno(self, cls: type[error.FsDomain]) -> None:
        """path is stored; errno None by default and stored when given."""
        default, specified = cls("x", path=PPP("y")), cls("x", path=PPP("y"), errno=42)
        assert default.path == PPP("y")
        assert default.errno is None
        assert specified.path == PPP("y")
        assert specified.errno == 42
