# equivmvcc

Finds race conditions and crash bugs in online PostgreSQL schema migrations.

Work in progress. `main` currently has the Go module, local PostgreSQL cluster manager (`internal/pg`), schedule IR (`internal/sched`), lock-aware runner (`internal/runner`), and spec loader (`internal/spec`). The equivalence oracle, dual-cluster harness, shrinker, and repro emitter are in progress locally; the CLI is not started yet.

## The problem

Online migrations avoid long `ACCESS EXCLUSIVE` locks by splitting a schema change into steps: add a column, attach a trigger, backfill in chunks, switch over, then clean up. Static linters catch unsafe DDL syntax and schema differs check final columns. Neither catches a race between a running backfill, live traffic, and a crash halfway through.

```sql
-- Setup: expand step already added nullable orders.status

-- T1 (concurrent app write)
BEGIN;
UPDATE orders SET status = 'shipped' WHERE id = 42;
COMMIT;

-- M (backfill chunk missing `AND status IS NULL`)
UPDATE orders SET status = 'pending' WHERE id >= 1 AND id < 100;
```

With an atomic `UPDATE orders SET status = 'pending' WHERE status IS NULL` inside the switchover step, row 42 ends up as `'shipped'` or `'pending'` depending on order, without overwriting a concurrent update after it commits. With an unguarded online backfill, both transactions commit cleanly and T1's update is silently lost.

## What `equivmvcc` does

It boots two isolated local PostgreSQL instances over Unix sockets (no Docker): one runs the atomic DDL baseline, the other runs your online migration. It replays concurrent queries in a fixed order driven by PostgreSQL's lock-wait views instead of `sleep()`, and checks whether the result matches a valid placement of the atomic change.

When it finds a mismatch or crash bug, it caches tested schedules to avoid repeat work, re-runs failures twice to filter flakes, and shrinks the failing run down to a small SQL reproducer.

Over a bounded set of transaction templates and schedules, this is a falsifier: it finds concrete counterexamples. It does not prove equivalence over every possible interleaving.

## How it checks equivalence

- Compares both normalized per-statement results and final logical state through a pre-to-post DDL projection.
- For `REPEATABLE READ` and `SERIALIZABLE` with `k` committed transactions, tests all `k+1` placements of the atomic DDL.
- For `READ COMMITTED`, even a plain `SELECT` holds `ACCESS SHARE` until `COMMIT`, which blocks `ALTER TABLE`'s `ACCESS EXCLUSIVE` lock. You cannot drop an atomic DDL into the middle of an open transaction. Instead, `equivmvcc` replays the same DML interleaving (keeping lock-wait edges so `EvalPlanQual` and `BEFORE UPDATE` double-firing match) and splits read-only straddling prefixes across pre- and post-DDL snapshots.
- For crash tests, it stops Postgres with `pg_ctl stop -m immediate` (`synchronous_commit = on`, `full_page_writes = on`, `fsync = off` by default) and restarts it. This models process crash recovery with an intact OS page cache, not power loss. In-flight commits that hit socket EOF during the kill are marked uncertain rather than failing durability.

## Bugs it targets

1. Missing `DELETE` trigger (ghost row left behind)
2. Backfill/`UPDATE` race (stale backfill overwrites a concurrent write)
3. Non-idempotent post-crash retry (double apply or `23505` after immediate stop)
4. `NOT NULL` dual-write gap (`23502` or unexpected `NULL` on concurrent insert)
5. `ACCESS EXCLUSIVE` lock-upgrade deadlock (`40P01` with the migration session in the cycle; retriable DML deadlocks are separated out)
6. End-to-end `pgroll` migrations with concurrent v1 and v2 traffic

## Open problems and design notes

- `READ COMMITTED` write transactions that straddle a DDL switchover are still undecided. The planned oracle (`internal/oracle`, not yet on `main`) flags them explicitly as `INCONCLUSIVE_STRADDLE_WRITE` rather than guessing.
- Local APFS benchmark for `pg_ctl stop -m immediate` + restart (50 cycles each, `synchronous_commit = on`, `full_page_writes = on`, benchmark code not pushed to `main` yet): `fsync=off` averaged `349ms` (p95 `359ms`) vs `fsync=on` at `435ms` (p95 `445ms`), an `~86ms`/trial gap. Defaulting to `fsync=off` with an opt-in `--fsync=on` flag.
- Written in Go (`pgx/v5`) over Unix sockets. Same stack as `pgroll`, and goroutines map cleanly to Postgres backend connections.

## Requirements

- Go 1.27.1+
- Local PostgreSQL binaries (`initdb`, `pg_ctl`, `pg_isready`, `psql`)
- macOS or Linux, no kernel modules or VMs
