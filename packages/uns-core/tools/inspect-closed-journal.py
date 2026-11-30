"""Inspect an offline SQLite journal described by a package-owned v1 declaration.

argv[1]: stopped instance directory. argv[2]: reviewed declaration. stdout: proof only.
No package code or package-provided SQL is executed.
"""
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import stat
import sys


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def signature(p):
    st = p.lstat()
    require(stat.S_ISREG(st.st_mode) and st.st_nlink == 1, "Linked or special journal file.")
    return (st.st_dev, st.st_ino, st.st_ctime_ns, st.st_size)


def identifier(name):
    require(isinstance(name, str) and re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,62}", name),
            "Invalid journal table or column.")
    return '"' + name + '"'


def inspect(root, spec):
    require(set(spec) - {"emptyJournalBaseIndexes"} == {"protocol", "directory", "database", "owner", "userVersion",
                          "schemaSha256", "records", "checks", "metadataTables"} and spec["protocol"] == 1,
            "Unsupported journal declaration.")
    directory = spec["directory"]
    parts = directory.split("/")
    require(1 <= len(parts) <= 6 and all(re.fullmatch(r"[a-zA-Z0-9_-]{1,64}", p) for p in parts),
            "Invalid instance-relative journal directory.")
    names = [spec["database"], spec["owner"]]
    require(len(set(names)) == 2 and all(re.fullmatch(r"[a-zA-Z0-9_-]{1,64}\.sqlite", n) for n in names),
            "Invalid journal filenames.")
    require(isinstance(spec["userVersion"], int) and re.fullmatch(r"[a-f0-9]{64}", spec["schemaSha256"]),
            "Invalid journal format identity.")
    folder = root.joinpath(*parts)
    require(folder.resolve() == folder, "Journal path contains a link.")
    require(set(os.listdir(folder)) == set(names), "Journal has sidecars or other unreviewed files.")
    dbfile, owner = [folder / n for n in names]
    initial = [signature(p) for p in (dbfile, owner)]
    require(initial[1][3] == 0 and 0 < initial[0][3] <= 64 * 1024**2, "Unsupported journal or owner file size.")
    require(1 <= len(spec["checks"]) <= 16 and spec["records"] in spec["checks"], "Missing record checks.")
    with closing(sqlite3.connect(dbfile.as_uri() + "?mode=ro&immutable=1", uri=True)) as db:
        db.execute("PRAGMA query_only=ON")
        db.execute("PRAGMA trusted_schema=OFF")
        require(db.execute("PRAGMA user_version").fetchone()[0] == spec["userVersion"], "Unknown journal version.")
        schema = db.execute("SELECT type,name,tbl_name,sql FROM sqlite_schema ORDER BY type,name").fetchall()
        digest = hashlib.sha256(json.dumps(schema, separators=(",", ":")).encode()).hexdigest()
        base_indexes = spec.get("emptyJournalBaseIndexes", [])
        require(isinstance(base_indexes, list) and len(base_indexes) <= 64 and
                all(isinstance(i, str) and re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,62}", i) for i in base_indexes),
                "Invalid base journal indexes.")
        index_variant = digest != spec["schemaSha256"]
        if index_variant:
            # Remove only supplementary, non-unique performance indexes. The
            # reviewed DDL for tables, triggers, constraints and original indexes must still match exactly.
            base_schema = [row for row in schema if not (row[0] == "index" and row[1] not in base_indexes and
                                                          (row[3] or "").upper().startswith("CREATE INDEX "))]
            base_digest = hashlib.sha256(json.dumps(base_schema, separators=(",", ":")).encode()).hexdigest()
            require("emptyJournalBaseIndexes" in spec and base_digest == spec["schemaSha256"], "Unknown journal schema.")
        require(db.execute("PRAGMA quick_check(1)").fetchone() == ("ok",), "Journal integrity check failed.")
        tables = {name for kind, name, _, sql in schema if kind == "table" and sql and sql.startswith("CREATE TABLE ")}
        metadata = spec["metadataTables"]
        require(isinstance(metadata, list) and len(metadata) <= 16 and all(isinstance(t, str) for t in metadata),
                "Invalid journal metadata tables.")
        require(tables == set(metadata) | set(spec["checks"]) and not set(metadata).intersection(spec["checks"]),
                "Journal contains an unclassified table.")
        for table, rules in spec["checks"].items():
            require(table in tables and isinstance(rules, dict) and len(rules) <= 16, "Invalid table checks.")
            columns = {r[1] for r in db.execute("PRAGMA table_info(" + identifier(table) + ")")}
            tests = []
            for column, value in rules.items():
                require(column in columns and (value is None or type(value) in (int, str)), "Invalid column check.")
                tests.append(identifier(column) + " IS ?")
            # Empty rule means that even a single row needs review.
            where = " WHERE NOT (" + " AND ".join(tests) + ")" if tests else ""
            require(db.execute("SELECT 1 FROM " + identifier(table) + where + " LIMIT 1",
                               list(rules.values())).fetchone() is None,
                    "Journal contains pending, uncertain or unacknowledged work.")
        records = db.execute("SELECT count(*) FROM " + identifier(spec["records"]) + " NOT INDEXED").fetchone()[0]
        require(not index_variant or records == 0, "Only an empty journal can use the supplementary index rule.")
    with dbfile.open("rb") as stream:
        sha = hashlib.file_digest(stream, "sha256").hexdigest() if hasattr(hashlib, "file_digest") else hashlib.sha256(stream.read()).hexdigest()
    require(initial == [signature(p) for p in (dbfile, owner)] and set(os.listdir(folder)) == set(names),
            "Journal changed during inspection.")
    return {"protocol": 1, "directory": directory, "database": names[0], "owner": names[1],
            "schemaSha256": digest, "declarationSha256": hashlib.sha256(json.dumps(spec, sort_keys=True, separators=(",", ":")).encode()).hexdigest(),
            "sha256": sha, "bytes": initial[0][3], "confirmed": records,
            "pending": 0, "files": [[str(d), str(i), str(c), size] for d, i, c, size in initial]}


if __name__ == "__main__":
    try:
        print(json.dumps(inspect(Path(sys.argv[1]), json.loads(sys.argv[2]))))
    except (OSError, sqlite3.Error, KeyError, TypeError, ValueError, IndexError) as exc:
        sys.exit(str(exc) if isinstance(exc, ValueError) else "Closed journal inspection could not verify the files.")
