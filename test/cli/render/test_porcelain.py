# test/cli/render/test_porcelain.py
"""Pin porcelain rendering of verb events to fixed text.
Author: Marcus
Created: 2026-09-16
Revised: [2026-10-23]
License: AGPL-3.0-or-later
"""

from pathlib import Path
from pathlib import PurePosixPath as PPP

import factory
import pytest

from scout.cli import event
from scout.cli.render import Output, porcelain
from scout.lib import error
from scout.lib.models import RecordChange, RecordKind


class TestPorcelainInitDone:
    """porcelain turns InitDone into the fixed result lines."""

    _INIT_DONE = "Initialized scout manifest {repo} for {root}"

    def _expected_success_out(self, repo: Path, root: Path) -> tuple[str, ...]:
        """Expected out lines for a successful init on repo and root."""
        return (self._INIT_DONE.format(repo=repo, root=root),)

    def _expected_missing_err(self, missing: tuple[str, ...]) -> tuple[str, ...]:
        """Expected err lines naming each missing detail property."""
        return tuple(f"could not read {m}" for m in missing)

    def test_success_wording(self) -> None:
        """The exact success line, fully literal, pinned once."""
        evt = event.InitDone(Path("/data/.scout.db"), Path("/data"), missing=())
        assert porcelain.render(evt).out == (
            "Initialized scout manifest /data/.scout.db for /data",
        )

    def test_missing_wording(self) -> None:
        """The exact could-not-read line, fully literal, pinned once."""
        evt = event.InitDone(Path("/data/.scout.db"), Path("/data"), ("fs_uuid",))
        assert porcelain.render(evt).err == ("could not read fs_uuid",)

    def test_success_has_no_err_lines(self) -> None:
        """Nothing missing means an empty err stream."""
        evt = event.InitDone(Path("/data/.scout.db"), Path("/data"), missing=())
        assert porcelain.render(evt).err == ()

    def test_missing_details_each_get_a_line(self) -> None:
        """One err line per missing entry, out unchanged, via templates."""
        repo = (root := Path("/data")) / ".scout.db"
        missing = ("fs_uuid", "hostname")
        out = porcelain.render(event.InitDone(repo, root, missing))
        assert out.out == self._expected_success_out(repo, root)
        assert out.err == self._expected_missing_err(missing)

    def test_unknown_event_raises(self) -> None:
        """An event type porcelain does not know raises, not silence."""
        with pytest.raises(TypeError):
            porcelain.render(object())  # type: ignore[arg-type]


class TestPorcelainMigrateDone:
    """porcelain turns MigrateDone into one result line."""

    def test_stepped_wording(self) -> None:
        """The exact migrated line, fully literal, pinned once."""
        out = porcelain.render(event.MigrateDone(Path("/data/.scout.db"), 1, 2))
        assert out.out == ("migrated /data/.scout.db from schema 1 to 2",)
        assert out.err == ()

    def test_current_wording(self) -> None:
        """The exact already-at line, fully literal, pinned once."""
        out = porcelain.render(event.MigrateDone(Path("/data/.scout.db"), 1, 1))
        assert out.out == ("/data/.scout.db already at schema 1",)
        assert out.err == ()


class TestPorcelainScan:
    """Exact porcelain lines for the five scan events, pinned once each."""

    def test_file_line(self) -> None:
        """ScanFile(b/x.txt, any FileRecord, ADDED) renders out ("added b/x.txt",)."""
        args = (PPP("b/x.txt"), factory.mk_file_record(), RecordChange.ADDED)
        evt = event.ScanFile(*args)

        assert porcelain.render(evt).out == ("added b/x.txt",)
        assert porcelain.render(evt).err == ()

    @pytest.mark.parametrize(
        ("evt", "line"),
        [
            pytest.param(
                event.ScanGone(PPP("b/x.txt"), RecordKind.FILE),
                "gone b/x.txt",
                id="file",
            ),
            pytest.param(
                event.ScanGone(PPP("b/c"), RecordKind.DIR), "gone b/c/", id="dir"
            ),
        ],
    )
    def test_gone_line(self, evt: event.ScanGone, line: str) -> None:
        """A dir path ends in "/", a file path does not."""
        assert porcelain.render(evt).out == (line,)

    def test_excluded_line(self) -> None:
        """ScanExcluded(b/c) renders out ("excluded b/c",)."""
        assert porcelain.render(event.ScanExcluded(PPP("b/c"))).out == ("excluded b/c",)

    def test_error_line(self) -> None:
        """ScanError(b/c, Unreadable("Permission denied")) renders err
        ("b/c: Permission denied",) and empty out."""
        p, msg = PPP("b/c"), "Permission denied"
        evt = event.ScanError(p, error.Unreadable(msg, path=p))

        assert porcelain.render(evt) == Output(err=("b/c: Permission denied",))

    def test_access_lost_line(self) -> None:
        """ScanAccessLost(b) renders err ("b: access lost",) and empty out."""
        evt = event.ScanAccessLost(PPP("b"))
        assert porcelain.render(evt) == Output(err=("b: access lost",))

    def test_finished_line(self) -> None:
        """ScanFinished with counts 4 1 2 3 2 1 renders out
        ("added 4 updated 1 matched 2 gone_files 3 gone_dirs 2 errors 1",)."""
        evt = event.ScanFinished(
            1, 2, added=4, updated=1, matched=2, gone_files=3, gone_dirs=2, errors=1
        )
        msg = "added 4 updated 1 matched 2 gone_files 3 gone_dirs 2 errors 1"

        assert porcelain.render(evt) == Output(out=(msg,))
