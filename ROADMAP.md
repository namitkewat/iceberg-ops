# Roadmap

iceberg-ops is migration-first: versioned, reviewable schema changes for
Apache Iceberg, with the migration history stored in your own catalog. The
data mover and the maintenance helpers are included but secondary.

This page describes direction, not commitments. There are no dates; items
move when they are ready or when users ask for them. To argue for an item,
or for something missing, open an issue or start a Discussion (Ideas).

## Now (0.7.x): feedback from early users

- Fix what early users and reviewers report, starting with anything that
  can lose data or produce a wrong migration.
- Catalog compatibility reports: collect how iceberg-ops behaves on real
  catalogs (REST catalogs such as Apache Polaris, Lakekeeper and Nessie;
  AWS Glue; S3 Tables; Hive) and document the results.
- Improve the documentation site and contributor guide based on feedback.
- Run the experimental Apache Polaris snapshot-expiry executor against a
  live Polaris server.

## Next (0.8): the Polaris executor and the data mover

- A spec-correct Apache Polaris policy executor, after the live smoke run
  above.
- Data mover: a reader that bounds memory per source file, and a versioned
  checkpoint format.

## Later (0.9+): demand-driven

- Orphan-file removal on object storage. It was asked for together with
  compaction (which 0.7 has) and is held back because a wrong delete
  cannot be undone: it will default to a dry run, need an explicit
  delete flag and a minimum file age, and stop without deleting when
  any metadata cannot be read.
- Delegate orphan-file removal, snapshot expiry and compaction to
  PyIceberg's own maintenance APIs as they land (PyIceberg 0.13 and later).
  Until then the maintenance helpers change only when a user asks.
- A DuckDB-backed verify option for the data mover.
- Staged (branch-based) data migration.
- MCP or HTTP interfaces, only if users ask for them.

## Not planned in 0.x

- A managed compaction service competing with catalog or platform
  maintenance.
- Merge-on-read or deletion-vector writes (iceberg-ops follows PyIceberg's
  write support).
- Sort-strategy or non-identity-partition compaction of our own.
- A native policy engine.
- A file-layout simulator.
- A native (Rust) accelerator.
- A bundled UI.
