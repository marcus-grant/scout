# src/scout/lib/manifest/repo/dir_repo.py
"""DirRepo: the dir table, paths relative to root, queried by prefix.
Author: Marcus
Created: 2026-09-08
License: AGPL-3.0-or-later
"""

from pathlib import PurePosixPath as PPP

from scout.lib import error
from scout.lib.manifest.clause import SqlWhere
from scout.lib.manifest.repo.db_connector import DBConnector
from scout.lib.models import DirRecord


class DirRepo:
    """Owns dir(id, path, gone); every query hides gone rows."""

    SCHEMA = """CREATE TABLE IF NOT EXISTS dir (
        id INTEGER PRIMARY KEY,
        path TEXT NOT NULL UNIQUE,
        gone INTEGER REFERENCES scan(started)
    ); INSERT OR IGNORE INTO dir (id, path) VALUES (0, '.');"""

    _SELECT = """SELECT id, path, gone FROM dir
                    WHERE GONE IS NULL AND ({}) ORDER BY path;"""

    _COUNT = "SELECT COUNT(*) FROM dir WHERE gone is NULL AND ({});"

    _UPSERT = """INSERT INTO dir (path) VALUES (?)
                    ON CONFLICT(path) DO UPDATE SET gone = NULL;"""

    _UPDATE_GONE = "UPDATE dir SET gone = ? WHERE gone IS NULL AND ({});"

    def __init__(self, db: DBConnector) -> None:
        """Bind to the manifest db shares."""
        self.db = db

    @staticmethod
    def _check(path: PPP) -> str:
        """Return path as text or raise error.NotUnderRoot if it leaves root."""
        if path.is_absolute() or ".." in path.parts:
            raise error.NotUnderRoot(f"not under root: {path}", path=path)
        return str(path)

    @staticmethod
    def _row_to_dir(row: tuple[int, str, int | None]) -> DirRecord:
        """Build a DirRecord from one (id, path, gone) row."""
        return DirRecord(id=row[0], path=PPP(row[1]), gone=row[2])

    @staticmethod
    def _rows_to_dirs(rows: list[tuple[int, str, int | None]]) -> list[DirRecord]:
        """Map a list of dir rows (id, path, gone) to a list of DirRecord."""
        return [DirRepo._row_to_dir(r) for r in rows]

    @staticmethod
    def where_under(parent: str) -> SqlWhere:
        """WHERE clause and params selecting dirs strictly under _path."""
        if parent == ".":
            return SqlWhere("id != 0", ())
        return SqlWhere("path >= ? AND path < ?", (f"{parent}/", f"{parent}0"))

    @staticmethod
    def where_at_or_under(parent: str) -> SqlWhere:
        """WHERE clause and params selecting _path itself and dirs under it."""
        where, params = DirRepo.where_under(parent)
        return SqlWhere(f"path = ? OR ({where})", (parent, *params))

    def _select_dirs(self, where: str, params: tuple = ()) -> list[DirRecord]:
        """Run _SELECT with where & params: id, path, gone FROM dir, ordered by path."""
        rows = self.db.conn.execute(self._SELECT.format(where), params).fetchall()
        return DirRepo._rows_to_dirs(rows)

    def upsert(self, path: PPP) -> DirRecord:
        """Upsert path as live and return its DirRecord; a gone row is revived."""
        _path = self._check(path)
        for p in (*reversed(path.parents), path):
            if p == PPP("."):
                continue
            self.db.conn.execute(self._UPSERT, (self._check(p),))
        dirs = self._select_dirs(where="path = ?", params=(_path,))
        assert len(dirs) == 1, f"add lost its own row: {_path}"
        return dirs[0]

    def get(self, path: PPP) -> DirRecord | None:
        """Return the live DirRecord at path, or None."""
        _path = DirRepo._check(path)
        dirs = self._select_dirs(where="path = ?", params=(_path,))
        return dirs[0] if dirs else None

    def descendants(self, path: PPP) -> list[DirRecord]:
        """Return live dirs strictly under path, ordered by path."""
        _path = self._check(path)
        where, params = "path >= ? AND path < ?", (f"{_path}/", f"{_path}0")
        if _path == ".":
            where, params = "id != 0", ()
        return self._select_dirs(where, params)

    def count(self, where: SqlWhere) -> int:
        """Return how many claimed dirs (gone IS NULL) satisfy where."""
        q = self._COUNT.format(where.sql)
        return self.db.conn.execute(q, where.params).fetchone()[0]

    def mark_gone(self, path: PPP, started: int) -> None:
        """Set gone to started on path and every dir under it."""
        _path = self._check(path)
        where, params = DirRepo.where_at_or_under(_path)
        params = (started, *params)
        self.db.conn.execute(self._UPDATE_GONE.format(where), params)
