PRAGMA foreign_keys=OFF;
BEGIN TRANSACTION;
CREATE TABLE meta (
    property TEXT PRIMARY KEY,
    value TEXT
    );
INSERT INTO meta VALUES('schema_version','1');
INSERT INTO meta VALUES('hash_algo','b3c32');
INSERT INTO meta VALUES('root','/snapshot-root');
CREATE TABLE scan (
        started INTEGER PRIMARY KEY,
        finished INTEGER,
        files_seen INTEGER
    ) WITHOUT ROWID;
CREATE TABLE dir (
        id INTEGER PRIMARY KEY,
        path TEXT NOT NULL UNIQUE,
        gone INTEGER REFERENCES scan(started)
    );
INSERT INTO dir VALUES(0,'.',NULL);
CREATE TABLE file (
        dir_id INTEGER NOT NULL REFERENCES dir(id),
        name TEXT NOT NULL,
        hash TEXT,
        size INTEGER NOT NULL,
        mtime INTEGER NOT NULL,
        hashed INTEGER REFERENCES scan(started),
        gone INTEGER REFERENCES scan(started),
        PRIMARY KEY (dir_id, name)
    ) WITHOUT ROWID;
CREATE INDEX file_hash ON file(hash);
COMMIT;
