package oracle

import (
	"context"
	"slices"
	"testing"

	"github.com/jaideepkathiresan/equivmvcc/internal/runner"
	"github.com/jaideepkathiresan/equivmvcc/internal/sched"
)

type fakeReplayer struct {
	calls    []Cut
	seenShed []sched.Schedule
	fn       func(s sched.Schedule, cut Cut) (ReplayOutcome, error)
}

func (f *fakeReplayer) Replay(_ context.Context, s sched.Schedule, cut Cut) (ReplayOutcome, error) {
	f.calls = append(f.calls, cut)
	f.seenShed = append(f.seenShed, s)
	return f.fn(s, cut)
}

func sampleTable(rows ...[]any) CanonTable {
	return CanonicalizeTable([]string{"id", "val"}, []uint32{23, 25}, []int32{-1, -1}, rows)
}

func baseModeASchedule() sched.Schedule {
	return sched.Schedule{
		Version:      1,
		ProtocolMode: sched.ProtocolSimple,
		Sessions:     []string{"M", "T1", "T2"},
		Steps: []sched.Step{
			{ID: 1, Session: "T1", Op: sched.OpBegin, TxnGroup: 1},
			{ID: 2, Session: "T1", Op: sched.OpStmt, TxnGroup: 1, SQL: "SELECT id, val FROM items ORDER BY id", Ordered: true},
			{ID: 3, Session: "T1", Op: sched.OpCommit, TxnGroup: 1},
			{ID: 4, Session: "M", Op: sched.OpBegin, TxnGroup: 2, IsMigration: true, MigStepID: "expand"},
			{ID: 5, Session: "M", Op: sched.OpStmt, TxnGroup: 2, SQL: "ALTER TABLE items ADD COLUMN status text", IsMigration: true, MigStepID: "expand"},
			{ID: 6, Session: "M", Op: sched.OpCommit, TxnGroup: 2, IsMigration: true, MigStepID: "expand"},
			{ID: 7, Session: "T2", Op: sched.OpBegin, TxnGroup: 3},
			{ID: 8, Session: "T2", Op: sched.OpStmt, TxnGroup: 3, SQL: "SELECT id, val FROM items ORDER BY id", Ordered: true},
			{ID: 9, Session: "T2", Op: sched.OpCommit, TxnGroup: 3},
		},
	}
}

func TestCheckModeAPassAtCut(t *testing.T) {
	s := baseModeASchedule()
	candState := map[string]CanonTable{"items": sampleTable([]any{int32(1), "a"})}
	candTrace := &runner.Trace{
		SessionPIDs: map[string][]int32{"M": {10}, "T1": {11}, "T2": {12}},
		Results: []runner.StepResult{
			{StepID: 1, Session: "T1", Op: sched.OpBegin, CommandTag: "BEGIN"},
			{StepID: 2, Session: "T1", Op: sched.OpStmt, ColNames: []string{"id", "val"}, ColOIDs: []uint32{23, 25}, Rows: [][]any{{int32(1), "pre"}}},
			{StepID: 3, Session: "T1", Op: sched.OpCommit, CommandTag: "COMMIT"},
			{StepID: 4, Session: "M", Op: sched.OpBegin, CommandTag: "BEGIN"},
			{StepID: 5, Session: "M", Op: sched.OpStmt, CommandTag: "ALTER TABLE"},
			{StepID: 6, Session: "M", Op: sched.OpCommit, CommandTag: "COMMIT"},
			{StepID: 7, Session: "T2", Op: sched.OpBegin, CommandTag: "BEGIN"},
			{StepID: 8, Session: "T2", Op: sched.OpStmt, ColNames: []string{"id", "val"}, ColOIDs: []uint32{23, 25}, Rows: [][]any{{int32(1), "a"}}},
			{StepID: 9, Session: "T2", Op: sched.OpCommit, CommandTag: "COMMIT"},
		},
	}

	replayer := &fakeReplayer{
		fn: func(_ sched.Schedule, cut Cut) (ReplayOutcome, error) {
			if cut.Index == 1 {
				return ReplayOutcome{Trace: candTrace, FinalState: candState}, nil
			}
			return ReplayOutcome{
				Trace:      &runner.Trace{Results: candTrace.Results},
				FinalState: map[string]CanonTable{"items": sampleTable([]any{int32(1), "wrong"})},
			}, nil
		},
	}

	v, err := Check(context.Background(), CheckRequest{
		Isolation:      "repeatable read",
		Schedule:       s,
		CandidateTrace: candTrace,
		CandidateState: candState,
	}, replayer)
	if err != nil {
		t.Fatalf("Check error: %v", err)
	}
	if !v.OK {
		t.Fatalf("expected OK, got %+v", v)
	}
	if v.MatchedCut == nil || v.MatchedCut.Kind != CutTxnBoundary || v.MatchedCut.Index != 1 {
		t.Fatalf("expected cut index 1, got %+v", v.MatchedCut)
	}
	if len(replayer.calls) != 2 {
		t.Fatalf("expected short-circuit after 2 cuts (0 and 1), got %d", len(replayer.calls))
	}
}

func TestCheckStateDivergence(t *testing.T) {
	s := baseModeASchedule()
	candTrace := &runner.Trace{
		Results: []runner.StepResult{
			{StepID: 2, Session: "T1", Op: sched.OpStmt, ColNames: []string{"id", "val"}, Rows: [][]any{{int32(1), "a"}}},
			{StepID: 3, Session: "T1", Op: sched.OpCommit, CommandTag: "COMMIT"},
			{StepID: 8, Session: "T2", Op: sched.OpStmt, ColNames: []string{"id", "val"}, Rows: [][]any{{int32(1), "a"}}},
			{StepID: 9, Session: "T2", Op: sched.OpCommit, CommandTag: "COMMIT"},
		},
	}
	replayer := &fakeReplayer{
		fn: func(_ sched.Schedule, _ Cut) (ReplayOutcome, error) {
			return ReplayOutcome{
				Trace:      candTrace,
				FinalState: map[string]CanonTable{"items": sampleTable([]any{int32(1), "b"})},
			}, nil
		},
	}

	v, err := Check(context.Background(), CheckRequest{
		Isolation:      "serializable",
		Schedule:       s,
		CandidateTrace: candTrace,
		CandidateState: map[string]CanonTable{"items": sampleTable([]any{int32(1), "a"})},
	}, replayer)
	if err != nil {
		t.Fatalf("Check error: %v", err)
	}
	if v.OK || v.Class != ClassStateDivergence || v.Sig.Table != "items" {
		t.Fatalf("expected STATE_DIVERGENCE on items, got %+v", v)
	}
}

func TestCheckResultDivergence(t *testing.T) {
	s := baseModeASchedule()
	state := map[string]CanonTable{"items": sampleTable([]any{int32(1), "a"})}
	candTrace := &runner.Trace{
		Results: []runner.StepResult{
			{StepID: 2, Session: "T1", Op: sched.OpStmt, ColNames: []string{"id", "val"}, Rows: [][]any{{int32(1), "cand"}}},
			{StepID: 3, Session: "T1", Op: sched.OpCommit, CommandTag: "COMMIT"},
			{StepID: 8, Session: "T2", Op: sched.OpStmt, ColNames: []string{"id", "val"}, Rows: [][]any{{int32(1), "a"}}},
			{StepID: 9, Session: "T2", Op: sched.OpCommit, CommandTag: "COMMIT"},
		},
	}
	baseTrace := &runner.Trace{
		Results: []runner.StepResult{
			{StepID: 2, Session: "T1", Op: sched.OpStmt, ColNames: []string{"id", "val"}, Rows: [][]any{{int32(1), "base"}}},
			{StepID: 3, Session: "T1", Op: sched.OpCommit, CommandTag: "COMMIT"},
			{StepID: 8, Session: "T2", Op: sched.OpStmt, ColNames: []string{"id", "val"}, Rows: [][]any{{int32(1), "a"}}},
			{StepID: 9, Session: "T2", Op: sched.OpCommit, CommandTag: "COMMIT"},
		},
	}
	replayer := &fakeReplayer{
		fn: func(_ sched.Schedule, _ Cut) (ReplayOutcome, error) {
			return ReplayOutcome{Trace: baseTrace, FinalState: state}, nil
		},
	}

	v, err := Check(context.Background(), CheckRequest{
		Isolation:      "repeatable read",
		Schedule:       s,
		CandidateTrace: candTrace,
		CandidateState: state,
	}, replayer)
	if err != nil {
		t.Fatalf("Check error: %v", err)
	}
	if v.OK || v.Class != ClassResultDivergence {
		t.Fatalf("expected RESULT_DIVERGENCE, got %+v", v)
	}
}

func TestCheckDurabilityLoss(t *testing.T) {
	s := sched.Schedule{
		Version:      1,
		ProtocolMode: sched.ProtocolSimple,
		Sessions:     []string{"T1"},
		Steps: []sched.Step{
			{ID: 1, Session: "T1", Op: sched.OpBegin, TxnGroup: 1},
			{ID: 2, Session: "T1", Op: sched.OpStmt, TxnGroup: 1, SQL: "INSERT INTO items VALUES (1, 'x')"},
			{ID: 3, Session: "T1", Op: sched.OpCommit, TxnGroup: 1},
			{ID: 4, Session: "T1", Op: sched.OpCrashRestart},
		},
	}
	trace := &runner.Trace{
		Results: []runner.StepResult{
			{StepID: 1, Session: "T1", Op: sched.OpBegin, CommandTag: "BEGIN"},
			{StepID: 2, Session: "T1", Op: sched.OpStmt, CommandTag: "INSERT 0 1"},
			{StepID: 3, Session: "T1", Op: sched.OpCommit, CommandTag: "COMMIT"},
			{StepID: 4, Op: sched.OpCrashRestart, CommandTag: "CRASH_RESTART"},
		},
	}
	v, err := Check(context.Background(), CheckRequest{
		Isolation:      "repeatable read",
		Schedule:       s,
		CandidateTrace: trace,
		DurableCheckFn: func(txnGroup int, _ map[string]CanonTable) (bool, bool) {
			return false, false
		},
	}, nil)
	if err != nil {
		t.Fatalf("Check error: %v", err)
	}
	if v.OK || v.Class != ClassDurabilityLoss {
		t.Fatalf("expected DURABILITY_LOSS, got %+v", v)
	}
}

func TestCheckCommitUncertain(t *testing.T) {
	s := sched.Schedule{
		Version:      1,
		ProtocolMode: sched.ProtocolSimple,
		Sessions:     []string{"T1"},
		Steps: []sched.Step{
			{ID: 1, Session: "T1", Op: sched.OpBegin, TxnGroup: 1},
			{ID: 2, Session: "T1", Op: sched.OpStmt, TxnGroup: 1, SQL: "INSERT INTO items VALUES (1, 'x')"},
			{ID: 3, Session: "T1", Op: sched.OpCommit, TxnGroup: 1},
			{ID: 4, Session: "T1", Op: sched.OpCrashRestart},
		},
	}
	trace := &runner.Trace{
		Results: []runner.StepResult{
			{StepID: 1, Session: "T1", Op: sched.OpBegin, CommandTag: "BEGIN"},
			{StepID: 2, Session: "T1", Op: sched.OpStmt, CommandTag: "INSERT 0 1"},
			{StepID: 3, Session: "T1", Op: sched.OpCommit, CommandTag: "COMMIT_UNCERTAIN"},
			{StepID: 4, Op: sched.OpCrashRestart, CommandTag: "CRASH_RESTART"},
		},
	}
	replayer := &fakeReplayer{
		fn: func(_ sched.Schedule, _ Cut) (ReplayOutcome, error) {
			return ReplayOutcome{Trace: &runner.Trace{}, FinalState: map[string]CanonTable{}}, nil
		},
	}

	for _, tc := range []struct {
		name    string
		present bool
		partial bool
		wantOK  bool
	}{
		{"all_present", true, false, true},
		{"all_absent", false, false, true},
		{"partial", false, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v, err := Check(context.Background(), CheckRequest{
				Isolation:      "repeatable read",
				Schedule:       s,
				CandidateTrace: trace,
				CandidateState: map[string]CanonTable{},
				DurableCheckFn: func(int, map[string]CanonTable) (bool, bool) {
					return tc.present, tc.partial
				},
			}, replayer)
			if err != nil {
				t.Fatalf("Check error: %v", err)
			}
			if v.OK != tc.wantOK {
				t.Fatalf("got OK=%v (%+v), want %v", v.OK, v, tc.wantOK)
			}
			if !tc.wantOK && v.Class != ClassDurabilityLoss {
				t.Fatalf("expected DURABILITY_LOSS, got %+v", v)
			}
		})
	}
}

func TestCheckDeadlockRegression(t *testing.T) {
	s := baseModeASchedule()
	trace := &runner.Trace{
		SessionPIDs: map[string][]int32{"M": {100}, "T1": {200}},
		Results: []runner.StepResult{
			{
				StepID:    2,
				Session:   "T1",
				Op:        sched.OpStmt,
				SQLSTATE:  "40P01",
				ErrDetail: "Process 200 waits for ShareLock on transaction 1; blocked by process 100.\nProcess 100 waits for AccessExclusiveLock on relation 123; blocked by process 200.",
			},
		},
	}
	v, err := Check(context.Background(), CheckRequest{
		Isolation:      "repeatable read",
		Schedule:       s,
		CandidateTrace: trace,
		MaxRetries:     2,
	}, nil)
	if err != nil {
		t.Fatalf("Check error: %v", err)
	}
	if v.OK || v.Class != ClassDeadlockRegression {
		t.Fatalf("expected LOCK_DEADLOCK_REGRESSION, got %+v", v)
	}
}

func TestCheckRetryableContentionPassesWithWarning(t *testing.T) {
	s := sched.Schedule{
		Version:      1,
		ProtocolMode: sched.ProtocolSimple,
		Sessions:     []string{"T1", "T2"},
		Steps: []sched.Step{
			{ID: 1, Session: "T1", Op: sched.OpBegin, TxnGroup: 1},
			{ID: 2, Session: "T1", Op: sched.OpStmt, TxnGroup: 1, SQL: "UPDATE items SET val='x'", RetryOn: []string{"40P01"}},
			{ID: 3, Session: "T1", Op: sched.OpCommit, TxnGroup: 1},
			{ID: 4, Session: "T2", Op: sched.OpBegin, TxnGroup: 2},
			{ID: 5, Session: "T2", Op: sched.OpStmt, TxnGroup: 2, SQL: "SELECT id, val FROM items ORDER BY id", Ordered: true},
			{ID: 6, Session: "T2", Op: sched.OpCommit, TxnGroup: 2},
		},
	}
	state := map[string]CanonTable{"items": sampleTable([]any{int32(1), "ok"})}
	trace := &runner.Trace{
		SessionPIDs: map[string][]int32{"T1": {200}, "T2": {201}},
		Results: []runner.StepResult{
			{StepID: 2, Session: "T1", Op: sched.OpStmt, SQLSTATE: "40P01", ErrDetail: "Process 200 waits for ShareLock; Process 201 waits for ExclusiveLock."},
			{StepID: 5, Session: "T2", Op: sched.OpStmt, ColNames: []string{"id", "val"}, Rows: [][]any{{int32(1), "ok"}}},
			{StepID: 6, Session: "T2", Op: sched.OpCommit, CommandTag: "COMMIT"},
		},
	}
	replayer := &fakeReplayer{
		fn: func(_ sched.Schedule, _ Cut) (ReplayOutcome, error) {
			return ReplayOutcome{Trace: trace, FinalState: state}, nil
		},
	}

	v, err := Check(context.Background(), CheckRequest{
		Isolation:      "repeatable read",
		Schedule:       s,
		CandidateTrace: trace,
		CandidateState: state,
		Attempt:        0,
		MaxRetries:     2,
	}, replayer)
	if err != nil {
		t.Fatalf("Check error: %v", err)
	}
	if !v.OK || len(v.Warnings) != 1 {
		t.Fatalf("expected OK with 1 retryable warning, got %+v", v)
	}
}

func TestCheckModeBSanitizesDMLSchedule(t *testing.T) {
	s := sched.Schedule{
		Version:      1,
		ProtocolMode: sched.ProtocolSimple,
		Sessions:     []string{"M", "T1"},
		Steps: []sched.Step{
			{ID: 1, Session: "M", Op: sched.OpBegin, TxnGroup: 1, IsMigration: true, MigStepID: "ddl"},
			{ID: 2, Session: "M", Op: sched.OpStmt, TxnGroup: 1, SQL: "ALTER TABLE items ADD COLUMN c int", IsMigration: true, MigStepID: "ddl"},
			{ID: 3, Session: "T1", Op: sched.OpBegin, TxnGroup: 2, After: []int{2}},
			{ID: 4, Session: "T1", Op: sched.OpStmt, TxnGroup: 2, SQL: "SELECT id, val FROM items ORDER BY id", Mode: sched.ModeWaitBlocked, WaitTarget: "M", After: []int{2, 3}, Ordered: true},
			{ID: 5, Session: "T1", Op: sched.OpCommit, TxnGroup: 2},
			{ID: 6, Session: "M", Op: sched.OpCommit, TxnGroup: 1, IsMigration: true, MigStepID: "ddl"},
		},
	}
	state := map[string]CanonTable{"items": sampleTable([]any{int32(1), "ok"})}
	trace := &runner.Trace{
		SessionPIDs: map[string][]int32{"M": {10}, "T1": {11}},
		Results: []runner.StepResult{
			{StepID: 4, Session: "T1", Op: sched.OpStmt, ColNames: []string{"id", "val"}, Rows: [][]any{{int32(1), "ok"}}},
			{StepID: 5, Session: "T1", Op: sched.OpCommit, CommandTag: "COMMIT"},
		},
	}
	replayer := &fakeReplayer{
		fn: func(_ sched.Schedule, _ Cut) (ReplayOutcome, error) {
			return ReplayOutcome{Trace: trace, FinalState: state}, nil
		},
	}

	v, err := Check(context.Background(), CheckRequest{
		Isolation:      "read committed",
		Schedule:       s,
		CandidateTrace: trace,
		CandidateState: state,
	}, replayer)
	if err != nil {
		t.Fatalf("Check error: %v", err)
	}
	if !v.OK {
		t.Fatalf("expected OK, got %+v", v)
	}
	if len(replayer.seenShed) == 0 {
		t.Fatalf("expected replay call")
	}
	dml := replayer.seenShed[0]
	if slices.Contains(dml.Sessions, "M") {
		t.Fatalf("expected migration session M stripped, got %v", dml.Sessions)
	}
	for _, st := range dml.Steps {
		if st.ID == 4 {
			if st.Mode != sched.ModeWaitComplete || st.WaitTarget != "" {
				t.Fatalf("expected WAIT_BLOCKED on M cleared, got mode=%q target=%q", st.Mode, st.WaitTarget)
			}
			if slices.Contains(st.After, 2) || !slices.Contains(st.After, 3) {
				t.Fatalf("expected dangling After[2] removed and After[3] kept, got %v", st.After)
			}
		}
	}
}

func TestCheckModeBStraddleWriteInconclusive(t *testing.T) {
	s := sched.Schedule{
		Version:      1,
		ProtocolMode: sched.ProtocolSimple,
		Sessions:     []string{"M", "T1"},
		Steps: []sched.Step{
			{ID: 1, Session: "T1", Op: sched.OpBegin, TxnGroup: 1},
			{ID: 2, Session: "T1", Op: sched.OpStmt, TxnGroup: 1, SQL: "UPDATE items SET val='pre' WHERE id=1"},
			{ID: 3, Session: "M", Op: sched.OpBegin, TxnGroup: 2, IsMigration: true, MigStepID: "cut"},
			{ID: 4, Session: "M", Op: sched.OpStmt, TxnGroup: 2, SQL: "ALTER TABLE items ADD COLUMN c int", IsMigration: true, MigStepID: "cut"},
			{ID: 5, Session: "M", Op: sched.OpCommit, TxnGroup: 2, IsMigration: true, MigStepID: "cut"},
			{ID: 6, Session: "T1", Op: sched.OpStmt, TxnGroup: 1, SQL: "SELECT id, val FROM items ORDER BY id"},
			{ID: 7, Session: "T1", Op: sched.OpCommit, TxnGroup: 1},
		},
	}
	trace := &runner.Trace{
		SessionPIDs: map[string][]int32{"M": {10}, "T1": {11}},
		Results: []runner.StepResult{
			{StepID: 2, Session: "T1", Op: sched.OpStmt, CommandTag: "UPDATE 1"},
			{StepID: 6, Session: "T1", Op: sched.OpStmt, CommandTag: "SELECT 1"},
			{StepID: 7, Session: "T1", Op: sched.OpCommit, CommandTag: "COMMIT"},
		},
	}
	replayer := &fakeReplayer{
		fn: func(_ sched.Schedule, _ Cut) (ReplayOutcome, error) {
			t.Fatalf("should not replay write-straddling schedule")
			return ReplayOutcome{}, nil
		},
	}

	v, err := Check(context.Background(), CheckRequest{
		Isolation:      "read committed",
		Schedule:       s,
		CandidateTrace: trace,
	}, replayer)
	if err != nil {
		t.Fatalf("Check error: %v", err)
	}
	if v.OK || v.Class != ClassInconclusiveStraddle {
		t.Fatalf("expected INCONCLUSIVE_STRADDLE_WRITE, got %+v", v)
	}
}

func TestCheckModeBStraddleReadOnlyUsesCutStraddleRO(t *testing.T) {
	s := sched.Schedule{
		Version:      1,
		ProtocolMode: sched.ProtocolSimple,
		Sessions:     []string{"M", "T1"},
		Steps: []sched.Step{
			{ID: 1, Session: "T1", Op: sched.OpBegin, TxnGroup: 1},
			{ID: 2, Session: "T1", Op: sched.OpStmt, TxnGroup: 1, SQL: "SELECT id, val FROM items ORDER BY id", Ordered: true},
			{ID: 3, Session: "M", Op: sched.OpBegin, TxnGroup: 2, IsMigration: true, MigStepID: "cut"},
			{ID: 4, Session: "M", Op: sched.OpStmt, TxnGroup: 2, SQL: "ALTER TABLE items ADD COLUMN c int", IsMigration: true, MigStepID: "cut"},
			{ID: 5, Session: "M", Op: sched.OpCommit, TxnGroup: 2, IsMigration: true, MigStepID: "cut"},
			{ID: 6, Session: "T1", Op: sched.OpStmt, TxnGroup: 1, SQL: "SELECT id, val FROM items ORDER BY id", Ordered: true},
			{ID: 7, Session: "T1", Op: sched.OpCommit, TxnGroup: 1},
		},
	}
	state := map[string]CanonTable{"items": sampleTable([]any{int32(1), "ok"})}
	trace := &runner.Trace{
		SessionPIDs: map[string][]int32{"M": {10}, "T1": {11}},
		Results: []runner.StepResult{
			{StepID: 2, Session: "T1", Op: sched.OpStmt, ColNames: []string{"id", "val"}, Rows: [][]any{{int32(1), "ok"}}},
			{StepID: 6, Session: "T1", Op: sched.OpStmt, ColNames: []string{"id", "val"}, Rows: [][]any{{int32(1), "ok"}}},
			{StepID: 7, Session: "T1", Op: sched.OpCommit, CommandTag: "COMMIT"},
		},
	}
	replayer := &fakeReplayer{
		fn: func(_ sched.Schedule, cut Cut) (ReplayOutcome, error) {
			if cut.Kind == CutStraddleRO && cut.SplitBeforeStep == 6 {
				return ReplayOutcome{Trace: trace, FinalState: state}, nil
			}
			return ReplayOutcome{Trace: &runner.Trace{}, FinalState: map[string]CanonTable{}}, nil
		},
	}

	v, err := Check(context.Background(), CheckRequest{
		Isolation:      "read committed",
		Schedule:       s,
		CandidateTrace: trace,
		CandidateState: state,
	}, replayer)
	if err != nil {
		t.Fatalf("Check error: %v", err)
	}
	if !v.OK || v.MatchedCut == nil || v.MatchedCut.Kind != CutStraddleRO || v.MatchedCut.SplitBeforeStep != 6 {
		t.Fatalf("expected CutStraddleRO split before 6, got %+v", v)
	}
}
