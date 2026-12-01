# Additional instance data in portable backups

A service opts in through the optional `uns.backup.files` array in its instance configuration. With the field omitted or empty, the normal configuration-only policy applies. See the [configuration fragment](../examples/portable-backup/config-fragment.json) for a plain checkpoint and a SQLite job database.

Each entry requires a kind, a boolean `required`, and exactly one selector. Use `path` for a literal file or `pathFrom` for a dot-separated configuration key whose value is a file path. Paths are relative to the instance directory, below `state/` or `data/`. Directories, glob patterns, links and SQLite sidecars are unsupported. Declare each resource once. Review data sensitivity before enabling an entry; anyone with access to the archive can read its contents.

A supporting Runtime copies stable plain files and captures SQLite using its online backup API, including committed WAL transactions. Missing optional files are skipped. A missing required file, unreadable file or unsuccessful snapshot fails the backup. Restore recreates the captured files before the instance starts. Each database has its own snapshot time; replay after a historical restore requires application-level idempotency.

Upgrade Runtime Tools on each participating member before enabling this policy. Older helpers can ignore a configuration declaration during capture. An SDK upgrade by itself does not enable backup transport.
