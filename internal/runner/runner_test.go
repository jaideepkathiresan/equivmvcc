package runner

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/jaideepkathiresan/equivmvcc/internal/pg"
	"github.com/jaideepkathiresan/equivmvcc/internal/sched"
)

const testSeedSQL = `
	CREATE TABLE items (id int PRIMARY KEY, val int NOT NULL);
	INSERT INTO items VALUES (1, 0);
`

func startTestCluster(t *testing.T, ctx context.Context, crashMode bool) *pg.Cluster {
	t.Helper()
	cluster, err := pg.NewCluster(ctx, pg.Config{CrashMode: crashMode})
	if err != nil {
		t.Fatalf("NewCluster: %v", err)
	}
	t.Cleanup(func() {
		if err := cluster.Close(context.Background()); err != nil {
			t.Errorf("Cluster.Close: %v", err)
		}
	})
	if err := cluster.Start(ctx); err != nil {
		t.Fatalf("Cluster.Start: %v", err)
	}
	if err := cluster.SeedTemplate(ctx, pg.DefaultTemplateDB, testSeedSQL); err != nil {
		t.Fatalf("SeedTemplate: %v", err)
	}
	return cluster
}

func TestRun100LockContentionSchedules(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	cluster := startTestCluster(t, ctx, false)

	for seed := uint64(1); seed <= 100; seed++ {
		if err := cluster.ResetTestDB(ctx, pg.DefaultTemplateDB, pg.DefaultTestDB); err != nil {
			t.Fatalf("seed %d ResetTestDB: %v", seed, err)
		}

		s := sched.GenerateLockContention(seed)
		tr, err := Run(ctx, cluster, s, Options{})
		if err != nil {
			t.Fatalf("seed %d Run: %v", seed, err)
		}

		for _, r := range tr.Results {
			if r.SQLSTATE != "" {
				t.Fatalf("seed %d step %d (%s) unexpected SQLSTATE %s: %s", seed, r.StepID, r.Session, r.SQLSTATE, r.ErrMsg)
			}
		}

		for _, st := range s.Steps {
			if st.Mode != sched.ModeWaitBlocked {
				continue
			}
			found := false
			for _, r := range tr.Results {
				if r.StepID == st.ID {
					found = true
					if !r.WasBlocked {
						t.Fatalf("seed %d step %d did not observe lock wait", seed, st.ID)
					}
				}
			}
			if !found {
				t.Fatalf("seed %d missing trace result for step %d", seed, st.ID)
			}
		}
	}
}

func TestCloneDataDirAndRestart(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	cluster := startTestCluster(t, ctx, true)
	if err := cluster.ResetTestDB(ctx, pg.DefaultTemplateDB, pg.DefaultTestDB); err != nil {
		t.Fatalf("ResetTestDB: %v", err)
	}
	if err := cluster.Stop(ctx); err != nil {
		t.Fatalf("Stop: %v", err)
	}

	tmpDir, err := os.MkdirTemp("/tmp", "emv-clone-*")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(tmpDir) })

	cloneDir := filepath.Join(tmpDir, "pgdata")
	sockDir := filepath.Join(tmpDir, "sock")
	if err := os.MkdirAll(sockDir, 0o700); err != nil {
		t.Fatalf("MkdirAll sockDir: %v", err)
	}
	if err := pg.CloneDataDir(ctx, cluster.Config.DataDir, cloneDir); err != nil {
		t.Fatalf("CloneDataDir: %v", err)
	}

	cloned := &pg.Cluster{
		Config: pg.Config{
			DataDir:   cloneDir,
			SocketDir: sockDir,
			LogFile:   filepath.Join(tmpDir, "postgres.log"),
		},
	}
	t.Cleanup(func() { _ = cloned.Stop(context.Background()) })

	if err := cloned.Start(ctx); err != nil {
		t.Fatalf("cloned Start: %v", err)
	}
	conn, err := cloned.Connect(ctx, pg.DefaultTestDB)
	if err != nil {
		t.Fatalf("cloned Connect: %v", err)
	}
	defer func() { _ = conn.Close(ctx) }()

	var val int
	if err := conn.QueryRow(ctx, "SELECT val FROM items WHERE id = 1").Scan(&val); err != nil {
		t.Fatalf("cloned query: %v", err)
	}
	if val != 0 {
		t.Fatalf("expected seeded val=0, got %d", val)
	}
}

func TestCrashRestartAndDeferred(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	cluster := startTestCluster(t, ctx, true)
	if err := cluster.ResetTestDB(ctx, pg.DefaultTemplateDB, pg.DefaultTestDB); err != nil {
		t.Fatalf("ResetTestDB: %v", err)
	}

	s := sched.Schedule{
		Version:      1,
		ProtocolMode: sched.ProtocolSimple,
		Sessions:     []string{"T1", "T2"},
		Steps: []sched.Step{
			{ID: 1, Session: "T1", Op: sched.OpBegin, TxnGroup: 1},
			{ID: 2, Session: "T1", Op: sched.OpStmt, TxnGroup: 1, SQL: "UPDATE items SET val = 99 WHERE id = 1"},
			{ID: 3, Session: "T2", Op: sched.OpBegin, TxnGroup: 2},
			{ID: 4, Session: "T2", Op: sched.OpStmt, TxnGroup: 2, SQL: "UPDATE items SET val = 42 WHERE id = 1", Mode: sched.ModeWaitBlocked, WaitTarget: "T1"},
			{ID: 5, Session: "T2", Op: sched.OpCommit, TxnGroup: 2},
			{ID: 6, Op: sched.OpCrashRestart},
			{ID: 7, Session: "T1", Op: sched.OpBegin, TxnGroup: 3},
			{ID: 8, Session: "T1", Op: sched.OpStmt, TxnGroup: 3, SQL: "SELECT val FROM items WHERE id = 1"},
			{ID: 9, Session: "T1", Op: sched.OpCommit, TxnGroup: 3},
		},
	}

	tr, err := Run(ctx, cluster, s, Options{})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}

	byID := make(map[int]StepResult, len(tr.Results))
	for _, r := range tr.Results {
		byID[r.StepID] = r
	}
	if byID[4].CommandTag != "ABORTED_BY_CRASH" {
		t.Fatalf("expected step 4 ABORTED_BY_CRASH, got %+v", byID[4])
	}
	if byID[5].CommandTag != "ABORTED_BY_CRASH" {
		t.Fatalf("expected deferred step 5 ABORTED_BY_CRASH, got %+v", byID[5])
	}
	if byID[6].CommandTag != "CRASH_RESTART" {
		t.Fatalf("expected step 6 CRASH_RESTART, got %+v", byID[6])
	}
	if len(byID[8].Rows) != 1 || byID[8].Rows[0][0] != int32(0) {
		t.Fatalf("expected uncommitted writes rolled back to 0, got %+v", byID[8].Rows)
	}
}

func TestRunnerErrorsAndAbort(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	cluster := startTestCluster(t, ctx, false)

	t.Run("aborted txn commit reports ROLLBACK tag", func(t *testing.T) {
		if err := cluster.ResetTestDB(ctx, pg.DefaultTemplateDB, pg.DefaultTestDB); err != nil {
			t.Fatalf("ResetTestDB: %v", err)
		}
		s := sched.Schedule{
			Version:      1,
			ProtocolMode: sched.ProtocolSimple,
			Sessions:     []string{"T1"},
			Steps: []sched.Step{
				{ID: 1, Session: "T1", Op: sched.OpBegin, TxnGroup: 1},
				{ID: 2, Session: "T1", Op: sched.OpStmt, TxnGroup: 1, SQL: "SELECT 1/0"},
				{ID: 3, Session: "T1", Op: sched.OpCommit, TxnGroup: 1},
			},
		}
		tr, err := Run(ctx, cluster, s, Options{})
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
		if tr.Results[1].SQLSTATE != "22012" {
			t.Fatalf("expected 22012, got %+v", tr.Results[1])
		}
		if tr.Results[2].SQLSTATE != "" || tr.Results[2].CommandTag != "ROLLBACK" {
			t.Fatalf("expected empty SQLSTATE and ROLLBACK tag, got %+v", tr.Results[2])
		}
	})

	t.Run("explicit abort", func(t *testing.T) {
		if err := cluster.ResetTestDB(ctx, pg.DefaultTemplateDB, pg.DefaultTestDB); err != nil {
			t.Fatalf("ResetTestDB: %v", err)
		}
		s := sched.Schedule{
			Version:      1,
			ProtocolMode: sched.ProtocolSimple,
			Sessions:     []string{"T1"},
			Steps: []sched.Step{
				{ID: 1, Session: "T1", Op: sched.OpBegin, TxnGroup: 1},
				{ID: 2, Session: "T1", Op: sched.OpStmt, TxnGroup: 1, SQL: "UPDATE items SET val = 7 WHERE id = 1"},
				{ID: 3, Session: "T1", Op: sched.OpAbort, TxnGroup: 1},
			},
		}
		tr, err := Run(ctx, cluster, s, Options{})
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
		if tr.Results[2].CommandTag != "ROLLBACK" {
			t.Fatalf("expected ROLLBACK tag, got %+v", tr.Results[2])
		}
	})

	t.Run("cancelled wait_blocked drains cleanly", func(t *testing.T) {
		if err := cluster.ResetTestDB(ctx, pg.DefaultTemplateDB, pg.DefaultTestDB); err != nil {
			t.Fatalf("ResetTestDB: %v", err)
		}
		runCtx, runCancel := context.WithTimeout(ctx, 250*time.Millisecond)
		defer runCancel()

		s := sched.Schedule{
			Version:      1,
			ProtocolMode: sched.ProtocolSimple,
			Sessions:     []string{"T1", "T2"},
			Steps: []sched.Step{
				{ID: 1, Session: "T1", Op: sched.OpBegin, TxnGroup: 1},
				{ID: 2, Session: "T1", Op: sched.OpStmt, TxnGroup: 1, SQL: "UPDATE items SET val = 99 WHERE id = 1"},
				{ID: 3, Session: "T2", Op: sched.OpBegin, TxnGroup: 2},
				{ID: 4, Session: "T2", Op: sched.OpStmt, TxnGroup: 2, SQL: "UPDATE items SET val = 42 WHERE id = 1", Mode: sched.ModeWaitBlocked, WaitTarget: "T1"},
				{ID: 5, Session: "T1", Op: sched.OpStmt, TxnGroup: 1, SQL: "SELECT pg_sleep(1)"},
				{ID: 6, Session: "T1", Op: sched.OpCommit, TxnGroup: 1},
				{ID: 7, Session: "T2", Op: sched.OpCommit, TxnGroup: 2},
			},
		}
		_, err := Run(runCtx, cluster, s, Options{WaitTimeout: time.Second})
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected context.DeadlineExceeded, got %v", err)
		}
	})
}
