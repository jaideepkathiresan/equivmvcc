# equivmvcc

Deterministic interleaving and crash-recovery falsifier for online PostgreSQL schema migrations.

Early WIP. Only the README is on `main` right now while the core runner, equivalence oracle, and shrinker are being built out.

## The problem

Online migrations avoid long `ACCESS EXCLUSIVE` locks by splitting a schema change across steps: add a column, attach a trigger, backfill in chunks, switch over, then clean up. Static linters catch unsafe DDL syntax, and schema differs compare final structures. Neither catches a race between a running backfill, concurrent traffic, and a crash halfway through.

A simple example:

```sql
-- T1 (concurrent app write)
BEGIN;
UPDATE orders SET status = 'shipped' WHERE id = 42;
COMMIT;

-- M (backfill chunk reading a stale snapshot or missing a guard)
UPDATE orders SET status = 'pending' WHERE id >= 1 AND id < 100;
```

Run an atomic `ALTER TABLE ... DEFAULT 'pending'` and row 42 ends up as `'shipped'` or `'pending'` depending on which ran first, never silently overwritten after commit. With an online migration, both transactions can commit cleanly and still lose T1's update.

## What `equivmvcc` does

It boots two isolated local PostgreSQL instances (one running the atomic DDL baseline, one running your online migration), replays concurrent queries in a fixed order using PostgreSQL's own lock-wait views instead of `sleep()`, and checks whether the result matches a valid placement of the atomic change.

When it finds a mismatch or crash bug, it shrinks the failing run down to a small SQL reproducer you can read and replay. It caches tested schedules so it doesn't repeat work, and re-runs failures twice to make sure they aren't flakes.

Over a bounded set of transaction templates and schedules, this is a falsifier: it finds concrete counterexamples. It does not prove equivalence over every possible interleaving.

## How it checks equivalence

- **Compares both query results and final state.** Each statement's returned rows are normalized and compared alongside the final logical rows (using a projection mapping pre-DDL schemas to post-DDL columns).
- **Handles `REPEATABLE READ` and `SERIALIZABLE`.** For a run with `k` committed transactions, it tests all `k+1` places where the atomic DDL could have happened.
- **Handles `READ COMMITTED` carefully.** Even a plain `SELECT` in PostgreSQL holds `ACCESS SHARE` until `COMMIT`, which blocks `ALTER TABLE`'s `ACCESS EXCLUSIVE`. That means you cannot just drop an atomic DDL in the middle of an open transaction. Instead, `equivmvcc` replays the same DML interleaving (keeping lock-wait edges so `EvalPlanQual` and `BEFORE UPDATE` double-firing match) and splits read-only straddling prefixes across pre- and post-DDL snapshots.
- **Tests immediate crashes.** It kills Postgres with `pg_ctl stop -m immediate` (with `synchronous_commit = on` and `full_page_writes = on`) and restarts it. In-flight commits that hit socket EOF during the kill are marked uncertain instead of falsely failing durability.

## What it targets

1. Missing `DELETE` trigger (ghost row left behind)
2. Backfill/`UPDATE` race (stale backfill overwrites a concurrent write)
3. Non-idempotent post-crash retry (double apply or `23505` after immediate stop)
4. `NOT NULL` dual-write gap (`23502` or unexpected `NULL` on concurrent insert)
5. `ACCESS EXCLUSIVE` lock-upgrade deadlock (`40P01` with the migration session in the cycle)
6. End-to-end `pgroll` migrations with concurrent v1 and v2 traffic

## Open problems and limitations

- `READ COMMITTED` write transactions that straddle a DDL switchover are still an open design problem; for now the plan is to flag them explicitly rather than guess.
- `fsync` defaults for crash runs on macOS APFS (`F_FULLFSYNC` cost vs realism) still need a quick benchmark.
- Retriable DML deadlocks are separated from deadlocks involving the migration session itself, so valid backfills don't drown in false alarms.
- Written in Go (`pgx/v5`) over Unix sockets only, mostly because goroutines map cleanly to Postgres backend connections and `pgroll` is also Go.

## Planned requirements

- Go 1.22+
- Local PostgreSQL binaries (`initdb`, `pg_ctl`, `pg_isready`, `psql`)
- macOS or Linux, no kernel modules or VMs
