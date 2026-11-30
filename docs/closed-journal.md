# Declaring an offline journal

Ship `closed-journal.v1.json` at the package root to describe an instance-private SQLite journal that may be discarded after all work is acknowledged. The package author defines the meaning of acknowledgement. The Controller separately verifies that the placement is stopped, the installation is unused and the review still matches. A declaration does not grant permission to retire an instance.

The v1 inspector takes a canonical instance directory and the JSON declaration as its two arguments. It reads SQLite in immutable read-only mode. It accepts one database of up to 64 MiB and one empty ownership file in a dedicated directory. Sidecars, links, an unknown schema and unclassified tables require separate review.

| Field | Meaning |
| --- | --- |
| `protocol`, `userVersion` | Declaration version 1 and the exact SQLite user version |
| `directory`, `database`, `owner` | Instance-relative directory and the two distinct SQLite filenames |
| `schemaSha256` | SHA-256 of the compact Python JSON encoding of the ordered row arrays returned by `SELECT type,name,tbl_name,sql FROM sqlite_schema ORDER BY type,name` |
| `records` | Checked table whose acknowledged rows are counted |
| `checks` | Every row in each named table must match every listed column using SQLite `IS` and bound values. An empty mapping requires the table to be empty. |
| `metadataTables` | Exact names of auxiliary tables whose contents may be discarded. Every table belongs to exactly one of the two lists. |

The receipt identifies the declaration, schema and database checksums, file identities, size and acknowledged record count. It contains no payloads. A command exits unsuccessfully when evidence is incomplete. See `tests/test_closed_journal.py` for a complete second service using a shipping ledger and retry table.

An optional `emptyJournalBaseIndexes` array lists the reviewed non-unique index names. An empty record table may have additional non-unique indexes when the original schema digest still matches after excluding those additions. The inspector still verifies all declared checks, journal ownership, integrity and sidecars. The receipt records the observed full schema digest.
