# SQLite persistence, backup, and recovery

## Persistent database configuration

Development may use the default `sqlite:///./linkedin_worker.db`. In
production, set `APP_ENV=production` and configure `DATABASE_PATH` as an
absolute path on a persistent volume. For example, mount durable storage at
`/var/lib/linkedin-post-worker` and set:

```text
APP_ENV=production
DATABASE_PATH=/var/lib/linkedin-post-worker/linkedin_worker.db
```

The application creates the parent directory when possible and reports a
startup error if it cannot initialize the database there. The repository and
the companion process-ownership lock resolve this configured path identically.
Keep the database and its `*.process-lock.sqlite3` companion on a filesystem
with reliable SQLite locking. Do not use ephemeral container storage or a
network filesystem with unsupported locking semantics. Mount the persistent
volume before starting the application.

## Creating a backup

SQLite's online backup API produces a consistent snapshot while the worker is
running. Use a unique destination filename and store it outside the container
and, ideally, on separate durable storage:

```sh
python -m app.database.backup backup \
  --database-path "$DATABASE_PATH" \
  --backup-path "/mnt/worker-backups/worker-$(date -u +%Y%m%dT%H%M%SZ).sqlite3"
```

The command validates the source and completed snapshot, refuses to overwrite
an existing backup, and publishes the completed file atomically. Retain backups
according to the deployment's recovery-point objectives and test them
periodically by restoring to a separate database path.

## Restoring a backup

Stop the worker before a planned restore. The restore command also acquires the
same SQLite companion lock as application startup and refuses to proceed if a
worker owns the database. It validates the backup, creates the restored copy
using SQLite's backup API, and atomically installs it at the configured path.
Existing inactive database contents at that destination will be replaced; the
command does not delete the database first. Restore is refused if WAL sidecar
or rollback journal files are present, since they may contain database state
that needs operator review.

```sh
python -m app.database.backup restore \
  --backup-path "/mnt/worker-backups/worker-20261204T120000Z.sqlite3" \
  --database-path "$DATABASE_PATH"
```

After restoring, start the worker normally. Its startup recovery handles
interrupted publication jobs, scheduled slots, and retries using the persisted
records; `outcome_unknown` jobs remain protected from automatic republishing.

## Schema versioning and migrations

The application stores its schema version in SQLite's `PRAGMA user_version`.
The initial migration adopts existing unversioned databases and creates missing
tables/indexes without dropping or rewriting existing job, retry, or slot
records. Schema changes must be added as sequential, transactional migrations;
each migration advances `user_version` only after its changes succeed. The
application refuses to start against a database version newer than it
understands rather than attempting a downgrade.

Before deploying a release that introduces a schema migration, create and
verify a backup. Keep the migration and its rollback/recovery expectations
covered by tests. Never replace or reset the only production database as a
migration strategy.
