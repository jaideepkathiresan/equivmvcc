package sched

import "testing"

func TestGenerateLockContentionDeterministic(t *testing.T) {
	for seed := uint64(1); seed <= 100; seed++ {
		s1 := GenerateLockContention(seed)
		s2 := GenerateLockContention(seed)
		if err := s1.Validate(); err != nil {
			t.Fatalf("seed %d invalid schedule: %v", seed, err)
		}
		h1, err := s1.Hash()
		if err != nil {
			t.Fatalf("seed %d hash error: %v", seed, err)
		}
		h2, err := s2.Hash()
		if err != nil {
			t.Fatalf("seed %d hash error: %v", seed, err)
		}
		if h1 != h2 {
			t.Fatalf("seed %d non-deterministic hash: %s != %s", seed, h1, h2)
		}
	}
}

func TestValidateAcceptsCrashResettingOpenTxn(t *testing.T) {
	s := Schedule{
		Version:  1,
		Sessions: []string{"T1"},
		Steps: []Step{
			{ID: 1, Session: "T1", Op: OpBegin, TxnGroup: 1},
			{ID: 2, Session: "T1", Op: OpStmt, TxnGroup: 1, SQL: "SELECT 1"},
			{ID: 3, Op: OpCrashRestart},
			{ID: 4, Session: "T1", Op: OpBegin, TxnGroup: 2},
			{ID: 5, Session: "T1", Op: OpCommit, TxnGroup: 2},
		},
	}
	if err := s.Validate(); err != nil {
		t.Fatalf("expected valid schedule across crash restart, got: %v", err)
	}
}

func TestValidateRejectsBrokenSchedules(t *testing.T) {
	cases := []struct {
		name string
		s    Schedule
	}{
		{
			name: "duplicate session",
			s:    Schedule{Version: 1, Sessions: []string{"T1", "T1"}},
		},
		{
			name: "duplicate step id",
			s: Schedule{
				Version:  1,
				Sessions: []string{"T1"},
				Steps: []Step{
					{ID: 1, Session: "T1", Op: OpBegin, TxnGroup: 1},
					{ID: 1, Session: "T1", Op: OpCommit, TxnGroup: 1},
				},
			},
		},
		{
			name: "unknown session",
			s: Schedule{
				Version:  1,
				Sessions: []string{"T1"},
				Steps:    []Step{{ID: 1, Session: "T2", Op: OpBegin, TxnGroup: 1}},
			},
		},
		{
			name: "nested begin",
			s: Schedule{
				Version:  1,
				Sessions: []string{"T1"},
				Steps: []Step{
					{ID: 1, Session: "T1", Op: OpBegin, TxnGroup: 1},
					{ID: 2, Session: "T1", Op: OpBegin, TxnGroup: 2},
				},
			},
		},
		{
			name: "mismatched txn group",
			s: Schedule{
				Version:  1,
				Sessions: []string{"T1"},
				Steps: []Step{
					{ID: 1, Session: "T1", Op: OpBegin, TxnGroup: 1},
					{ID: 2, Session: "T1", Op: OpCommit, TxnGroup: 2},
				},
			},
		},
		{
			name: "empty stmt sql",
			s: Schedule{
				Version:  1,
				Sessions: []string{"T1"},
				Steps: []Step{
					{ID: 1, Session: "T1", Op: OpBegin, TxnGroup: 1},
					{ID: 2, Session: "T1", Op: OpStmt, TxnGroup: 1},
					{ID: 3, Session: "T1", Op: OpCommit, TxnGroup: 1},
				},
			},
		},
		{
			name: "unclosed begin",
			s: Schedule{
				Version:  1,
				Sessions: []string{"T1"},
				Steps:    []Step{{ID: 1, Session: "T1", Op: OpBegin, TxnGroup: 1}},
			},
		},
		{
			name: "commit without begin",
			s: Schedule{
				Version:  1,
				Sessions: []string{"T1"},
				Steps:    []Step{{ID: 1, Session: "T1", Op: OpCommit, TxnGroup: 1}},
			},
		},
		{
			name: "missing after dependency",
			s: Schedule{
				Version:  1,
				Sessions: []string{"T1"},
				Steps: []Step{
					{ID: 1, Session: "T1", Op: OpBegin, TxnGroup: 1, After: []int{99}},
					{ID: 2, Session: "T1", Op: OpCommit, TxnGroup: 1},
				},
			},
		},
		{
			name: "cycle in after dag",
			s: Schedule{
				Version:  1,
				Sessions: []string{"T1"},
				Steps: []Step{
					{ID: 1, Session: "T1", Op: OpBegin, TxnGroup: 1, After: []int{2}},
					{ID: 2, Session: "T1", Op: OpCommit, TxnGroup: 1, After: []int{1}},
				},
			},
		},
		{
			name: "self wait target",
			s: Schedule{
				Version:  1,
				Sessions: []string{"T1"},
				Steps: []Step{
					{ID: 1, Session: "T1", Op: OpBegin, TxnGroup: 1},
					{ID: 2, Session: "T1", Op: OpStmt, TxnGroup: 1, SQL: "SELECT 1", Mode: ModeWaitBlocked, WaitTarget: "T1"},
					{ID: 3, Session: "T1", Op: OpCommit, TxnGroup: 1},
				},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.s.Validate(); err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
		})
	}
}
