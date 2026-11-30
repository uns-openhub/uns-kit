"""A second service with a different declared layout and acknowledgement model."""
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import unittest

module = importlib.util.spec_from_file_location("journal", Path(__file__).resolve().parents[1] /
    "packages/uns-core/tools/inspect-closed-journal.py")
journal = importlib.util.module_from_spec(module)
module.loader.exec_module(journal)


class ShippingJournalTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        self.folder = self.root / "shipping" / "ledger"
        self.folder.mkdir(parents=True)
        self.file = self.folder / "dispatch.sqlite"
        (self.folder / "lease.sqlite").touch()
        db = sqlite3.connect(self.file)
        db.executescript("CREATE TABLE deliveries(ticket INTEGER PRIMARY KEY, acknowledged INTEGER, body TEXT);"
                         "CREATE TABLE retries(ticket INTEGER); CREATE TABLE label(code TEXT);"
                         "INSERT INTO deliveries VALUES(3,1,NULL); PRAGMA user_version=7;")
        schema = db.execute("SELECT type,name,tbl_name,sql FROM sqlite_schema ORDER BY type,name").fetchall()
        db.close()
        self.spec = dict(protocol=1, directory="shipping/ledger", database="dispatch.sqlite", owner="lease.sqlite",
                         userVersion=7, records="deliveries", checks={"deliveries":{"acknowledged":1,"body":None},
                         "retries":{}}, metadataTables=["label"],
                         schemaSha256=hashlib.sha256(json.dumps(schema,separators=(",",":")).encode()).hexdigest())

    def inspect(self):
        return journal.inspect(self.root,self.spec)

    def change(self,sql):
        db = sqlite3.connect(self.file)
        try:
            db.execute(sql)
            db.commit()
        finally:
            db.close()

    def test_drained_second_service(self):
        proof = self.inspect()
        self.assertEqual((proof["confirmed"],proof["pending"]), (1,0))
        self.assertEqual(proof["sha256"], hashlib.sha256(self.file.read_bytes()).hexdigest())

    def test_unacknowledged(self):
        self.change("UPDATE deliveries SET acknowledged=NULL")
        with self.assertRaisesRegex(ValueError, "unacknowledged"): self.inspect()

    def test_retained_payload(self):
        self.change("UPDATE deliveries SET body='unsent'")
        with self.assertRaisesRegex(ValueError, "unacknowledged"): self.inspect()

    def test_scheduled_retry(self):
        self.change("INSERT INTO retries VALUES(3)")
        with self.assertRaisesRegex(ValueError, "unacknowledged"): self.inspect()

    def test_unclassified_table(self):
        self.spec["metadataTables"] = []
        with self.assertRaisesRegex(ValueError, "unclassified"): self.inspect()

    def test_foreign_schema(self):
        self.change("CREATE TABLE more(payload BLOB)")
        with self.assertRaisesRegex(ValueError, "schema"): self.inspect()

    def test_optional_extra_index_only_on_empty_journal(self):
        self.spec["emptyJournalBaseIndexes"] = []
        self.change("CREATE INDEX label_lookup ON label(code)")
        with self.assertRaisesRegex(ValueError, "empty journal"): self.inspect()
        self.change("DELETE FROM deliveries")
        self.assertEqual(self.inspect()["confirmed"], 0)
        self.change("INSERT INTO retries VALUES(4)")
        with self.assertRaisesRegex(ValueError, "unacknowledged"): self.inspect()

    def test_new_constraints_and_tables_are_not_performance_indexes(self):
        self.spec["emptyJournalBaseIndexes"] = []
        self.change("DELETE FROM deliveries")
        self.change("CREATE UNIQUE INDEX new_constraint ON label(code)")
        with self.assertRaisesRegex(ValueError, "schema"): self.inspect()
        self.change("DROP INDEX new_constraint")
        self.change("CREATE TABLE outstanding(ticket INTEGER)")
        with self.assertRaisesRegex(ValueError, "schema"): self.inspect()

    def test_sidecars(self):
        for suffix in ("-wal","-shm","-journal"):
            extra = Path(str(self.file)+suffix)
            extra.touch()
            with self.assertRaisesRegex(ValueError, "sidecars"): self.inspect()
            extra.unlink()

    def test_hard_link(self):
        os.link(self.file,self.root / "second-owner")
        with self.assertRaisesRegex(ValueError, "Linked"): self.inspect()

    def test_path_outside_instance(self):
        self.spec["directory"]="../elsewhere"
        with self.assertRaisesRegex(ValueError, "instance-relative"): self.inspect()


if __name__=="__main__":
    unittest.main()
