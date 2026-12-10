# test/lib/manifest/test_manifest.py
"""Pin Manifest, the composite over one .scout.db file.
Author: Marcus
Created: 2026-09-09
Revised: [2026-09-29]
License: AGPL-3.0-or-later
"""

import sqlite3 as sql
from collections.abc import Generator
from pathlib import Path
from pathlib import PurePosixPath as PPP

import factory
import pytest
from assertion import assert_err_fields

from scout.lib import error
from scout.lib.manifest import Manifest

TABLES = {"meta", "scan", "dir", "file"}


def _mk_detail(**overrides: str | None) -> dict[str, str | None]:
    """Return a full detail dict with canned values; overrides replace them."""
    return {
        "fs_type": "btrfs",
        "fs_uuid": "1234-5678",
        "fs_label": "mydisk",
        "fs_model": "samsung",
        "hostname": "boblocal",
    } | overrides


class TestInit:
    """Manifest.init creates a manifest file with every table and its meta."""

    def test_creates_all_tables(self, tmp_path: Path) -> None:
        """After init, sqlite_master lists meta, scan, dir, and file."""
        Manifest.init((db_path := tmp_path / ".scout.db"), tmp_path)
        with sql.connect(db_path) as conn:
            q = """SELECT name FROM sqlite_master 
            WHERE type='table' AND name NOT LIKE 'sqlite_%'"""
            assert {r[0] for r in conn.execute(q)} == TABLES

    def test_writes_meta(self, tmp_path: Path) -> None:
        """schema_version, hash_algo, root, and comment are readable raw."""
        db_path = tmp_path / ".scout.db"
        Manifest.init(db_path, tmp_path, comment="Disk 1", detail={})
        with sql.connect(db_path) as conn:
            q = "SELECT property, value FROM meta ORDER BY property"
            assert conn.execute(q).fetchall() == [
                ("comment", "Disk 1"),
                ("hash_algo", "b3c32"),
                ("root", tmp_path.as_posix()),
                ("schema_version", "1"),
            ]

    def test_writes_detail_rows_from_readers(self, tmp_path: Path) -> None:
        """Entries in detail land as meta rows through init."""
        db_path, detail = tmp_path / ".scout.db", _mk_detail()
        Manifest.init(db_path, tmp_path, detail=detail)
        with sql.connect(db_path) as conn:
            rows = dict(conn.execute("SELECT property, value FROM meta"))
        assert all(rows[k] == v for k, v in detail.items())

    def test_omits_none_entries_in_detail(self, tmp_path: Path) -> None:
        """A None detail entry writes no row at all; others still write."""
        detail = _mk_detail(fs_type=None, fs_uuid=None, fs_label=None, fs_model=None)
        Manifest.init((db_path := tmp_path / ".scout.db"), tmp_path, detail=detail)
        with sql.connect(db_path) as conn:
            rows = dict(conn.execute("SELECT property, value FROM meta"))
        assert rows["hostname"] == "boblocal"
        assert all(k not in rows for k, v in detail.items() if v is None)

    def test_seeds_root_dir(self, tmp_path: Path) -> None:
        """The dir table holds (0, '.') after init."""
        Manifest.init((db_path := tmp_path / ".scout.db"), tmp_path)
        with sql.connect(db_path) as conn:
            assert conn.execute("SELECT id, path FROM dir").fetchall() == [(0, ".")]

    def test_refuses_existing_path(self, tmp_path: Path) -> None:
        """init on a path that exists raises error.ManifestExists with the path."""
        db_posix = (db_path := tmp_path / ".scout.db").as_posix()
        Manifest.init(db_path, tmp_path)
        with pytest.raises(error.ManifestExists) as exc:
            Manifest.init(db_path, tmp_path)
        assert_err_fields(exc, db_posix, "exists", path=PPP(db_posix))

    def test_rejects_missing_repo_parent(self, tmp_path: Path) -> None:
        """A repo path whose parent is absent raises error.RepoParentMissing
        naming the path, before any file is created."""
        parent_posix = (db_path := tmp_path / "not-dir" / ".scout.db").parent.as_posix()
        with pytest.raises(error.RepoParentMissing) as exc:
            Manifest.init(db_path, tmp_path)
        words = ("parent", "missing")
        assert_err_fields(exc, parent_posix, *words, path=PPP(parent_posix))
        assert not db_path.parent.exists()

    def test_rejects_file_target(self, tmp_path: Path) -> None:
        """A target that is a file raises error.TargetNotDir naming it,
        before any file is created."""
        (bad := tmp_path / "foobar.bin").write_bytes(b"not-a-dir")
        with pytest.raises(error.TargetNotDir) as exc:
            Manifest.init(tmp_path / ".scout.db", bad)
        bad_posix, words = bad.as_posix(), ("root", "not", "dir")
        assert_err_fields(exc, bad_posix, *words, path=PPP(bad_posix), role="root")
        assert not (tmp_path / ".scout.db").exists()

    def test_relative_root_stored_resolved(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A relative root lands in meta as its resolved absolute path."""
        monkeypatch.chdir(tmp_path)
        Manifest.init(tmp_path / ".scout.db", Path("."), detail={})
        with sql.connect(tmp_path / ".scout.db") as conn:
            q = "SELECT value FROM meta WHERE property = 'root'"
            assert conn.execute(q).fetchone()[0] == tmp_path.resolve().as_posix()


class TestConnect:
    """Manifest.connect resolves the path and builds the manifest."""

    def test_resolves_relative_path(self, tmp_path: Path, monkeypatch) -> None:
        """Connected from a relative path, db.path is absolute."""
        factory.mk_manifest(tmp_path)
        monkeypatch.chdir(tmp_path)
        expected = tmp_path.resolve() / Manifest.DEFAULT_NAME

        assert Manifest.connect(Path(".")).db.path == expected

    def test_accepts_the_root_directory(self, tmp_path: Path) -> None:
        """After mk_manifest(tmp_path), Manifest.connect(tmp_path) builds
        tmp_path/.scout.db and its meta.root is tmp_path."""
        factory.mk_manifest(tmp_path)
        connected = Manifest.connect(tmp_path)
        assert connected.db.path == tmp_path / ".scout.db"
        assert Path(connected.meta.root) == tmp_path.resolve()

    def test_repos_share_db(self, manifest: Manifest) -> None:
        """meta, scans, dirs, and files hold the same DBConnector."""
        man = Manifest.connect(manifest.db.path)
        assert man.meta.db is man.scans.db is man.dirs.db is man.files.db is man.db

    def test_rejects_non_manifest(self, tmp_path: Path) -> None:
        """A sqlite file without meta raises error.NotAManifest."""
        sql.connect(bad := tmp_path / "bad.db").execute("CREATE TABLE t (a)")
        with pytest.raises(error.NotAManifest) as exc:
            Manifest.connect(bad)
        bad_posix = bad.as_posix()
        assert_err_fields(exc, bad_posix, "meta", "table", path=PPP(bad_posix))

    def test_skips_the_version_check(self, manifest: Manifest) -> None:
        """A manifest at any schema_version is built, unchecked."""
        with sql.connect(db_path := manifest.db.path) as conn:
            q = "UPDATE meta SET value = ? WHERE property = 'schema_version';"
            conn.execute(q, (9999,))
        assert Manifest.connect(db_path).meta.schema_version == 9999


class TestOpen:
    """Manifest.open is Manifest.connect plus the schema_version check."""

    def test_reads_what_init_wrote(self, manifest: Manifest) -> None:
        """open on an init'd file exposes meta.root equal to the init root."""
        result = Manifest.open(manifest.db.path)
        assert result.meta.root == manifest.meta.root

    @pytest.mark.parametrize("version", (0, 9999))
    def test_rejects_wrong_schema_version(self, manifest: Manifest, version: int):
        """A manifest whose schema_version differs raises error.BadSchemaVersion."""
        with sql.connect(db_path := manifest.db.path) as conn:
            q = "UPDATE meta SET value = ? WHERE property = 'schema_version';"
            conn.execute(q, (version,))
        with pytest.raises(error.BadSchemaVersion) as exc:
            Manifest.open(db_path)
        words = ("schema_version", str(version), db_path.as_posix())
        assert_err_fields(exc, *words, path=PPP(db_path.as_posix()))


class TestTransaction:
    """with manifest: groups repo calls; commit on exit, rollback on error."""

    def test_commits_on_clean_exit(self, manifest: Manifest) -> None:
        """A dir added inside the block is visible to a fresh connection after."""
        with manifest:
            manifest.dirs.upsert(PPP("a"))
            q = "SELECT path FROM dir WHERE path = 'a'"
            assert manifest.db.conn.execute(q).fetchone() == ("a",)

    def test_rolls_back_on_exception(self, manifest: Manifest) -> None:
        """A dir added before an exception in the block is gone after it."""
        with pytest.raises(RuntimeError), manifest:
            manifest.dirs.upsert(PPP("a"))
            raise RuntimeError("boom")
        q = "SELECT path FROM dir WHERE path = 'a'"
        assert sql.connect(manifest.db.path).execute(q).fetchone() is None


class TestCommitEvery:
    """with manifest.commit_every(n): commits at every nth wrote() and on exit."""

    @staticmethod
    def _write_dirs(manifest: Manifest, count: int, start: int = 0) -> None:
        """Add d{start}..d{start+count-1} through manifest.dirs, wrote() after each."""
        for i in range(start, start + count):
            manifest.dirs.upsert(PPP(f"d{i}"))
            manifest.wrote()

    @staticmethod
    def _committed_dirs(manifest: Manifest) -> int:
        """Count non-root dir rows through a fresh connection to the manifest file."""
        with sql.connect(manifest.db.path) as conn:
            return conn.execute("SELECT COUNT(*) FROM dir WHERE id != 0;").fetchone()[0]

    def test_nth_write_commits(self, manifest: Manifest) -> None:
        """Rows written before the nth wrote() are visible to a fresh connection
        before the block exits."""
        with manifest.commit_every(2):
            self._write_dirs(manifest, 3)
            assert self._committed_dirs(manifest) == 2

    def test_exit_commits_the_remainder(self, manifest: Manifest) -> None:
        """Rows written after the last commit are visible after a clean exit."""
        with manifest.commit_every(2):
            self._write_dirs(manifest, 3)
        assert self._committed_dirs(manifest) == 3

    def test_exception_rolls_back_since_last_commit(self, manifest: Manifest) -> None:
        """Rows before the last commit stay; rows after it are gone."""
        with pytest.raises(RuntimeError), manifest.commit_every(2):
            self._write_dirs(manifest, 3)
            raise RuntimeError
        assert self._committed_dirs(manifest) == 2

    def test_abandoned_generator_rolls_back(self, manifest: Manifest) -> None:
        """Closing a generator suspended inside the block rolls back its
        uncommitted rows."""

        def writer() -> Generator[None, None, None]:
            with manifest.commit_every(2):
                self._write_dirs(manifest, 3)
                yield

        gen = writer()
        next(gen)
        gen.close()
        assert self._committed_dirs(manifest) == 2

    def test_threshold_lasts_one_block(self, manifest: Manifest) -> None:
        """After the block, a plain with manifest: block commits only on exit."""
        with manifest.commit_every(2):
            pass
        with manifest:
            self._write_dirs(manifest, 3)
            committed_dirs = self._committed_dirs(manifest)
        assert committed_dirs == 0
