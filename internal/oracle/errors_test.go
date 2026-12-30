package oracle

import (
	"slices"
	"testing"

	"github.com/jaideepkathiresan/equivmvcc/internal/runner"
)

func TestParseDeadlockDetail(t *testing.T) {
	detail := `Process 4201 waits for ShareLock on transaction 812; blocked by process 4202.
Process 4202 waits for AccessExclusiveLock on relation 16384 of database 16385; blocked by process 4201.`

	info := ParseDeadlockDetail(detail, map[int32]bool{4202: true})
	if !slices.Equal(info.PIDs, []int32{4201, 4202}) {
		t.Fatalf("unexpected PIDs: %v", info.PIDs)
	}
	if !info.HasMigration {
		t.Fatal("expected HasMigration=true when migration PID is in cycle")
	}

	noMig := ParseDeadlockDetail(detail, map[int32]bool{9999: true})
	if noMig.HasMigration {
		t.Fatal("expected HasMigration=false when migration PID is absent")
	}
}

func TestClassifyStep(t *testing.T) {
	dlDetail := "Process 10 waits for ShareLock on transaction 1; blocked by process 20.\nProcess 20 waits for ShareLock on transaction 2; blocked by process 10."

	tests := []struct {
		name      string
		res       runner.StepResult
		opts      ClassifyOpts
		wantClass FailureClass
		wantRetry bool
	}{
		{
			name:      "no error",
			res:       runner.StepResult{},
			opts:      ClassifyOpts{RetryOn: []string{"40P01"}, MaxRetries: 3},
			wantClass: ClassNone,
			wantRetry: false,
		},
		{
			name:      "deadlock involving migration fails",
			res:       runner.StepResult{SQLSTATE: "40P01", ErrDetail: dlDetail, ErrTable: "users"},
			opts:      ClassifyOpts{MigPIDs: map[int32]bool{20: true}, RetryOn: []string{"40P01"}, Attempt: 0, MaxRetries: 3, MigStepID: "switch"},
			wantClass: ClassDeadlockRegression,
			wantRetry: false,
		},
		{
			name:      "dml-only deadlock retries",
			res:       runner.StepResult{SQLSTATE: "40P01", ErrDetail: dlDetail},
			opts:      ClassifyOpts{MigPIDs: map[int32]bool{99: true}, RetryOn: []string{"40P01"}, Attempt: 0, MaxRetries: 3},
			wantClass: ClassRetryableContention,
			wantRetry: true,
		},
		{
			name:      "strict deadlocks promotes dml deadlock to fail",
			res:       runner.StepResult{SQLSTATE: "40P01", ErrDetail: dlDetail},
			opts:      ClassifyOpts{MigPIDs: map[int32]bool{99: true}, RetryOn: []string{"40P01"}, Attempt: 0, MaxRetries: 3, StrictDeadlocks: true},
			wantClass: ClassDeadlockRegression,
			wantRetry: false,
		},
		{
			name:      "deadlock exhausted retries fails",
			res:       runner.StepResult{SQLSTATE: "40P01", ErrDetail: dlDetail},
			opts:      ClassifyOpts{RetryOn: []string{"40P01"}, Attempt: 3, MaxRetries: 3},
			wantClass: ClassDeadlockRegression,
			wantRetry: false,
		},
		{
			name:      "disconnect outside crash fails",
			res:       runner.StepResult{SQLSTATE: "57P01"},
			opts:      ClassifyOpts{InCrash: false},
			wantClass: ClassUnexpectedAbort,
			wantRetry: false,
		},
		{
			name:      "disconnect during crash ignored",
			res:       runner.StepResult{SQLSTATE: "57P01"},
			opts:      ClassifyOpts{InCrash: true},
			wantClass: ClassNone,
			wantRetry: false,
		},
		{
			name:      "retryable 40001 with budget left",
			res:       runner.StepResult{SQLSTATE: "40001"},
			opts:      ClassifyOpts{RetryOn: []string{"40001"}, Attempt: 1, MaxRetries: 3},
			wantClass: ClassRetryableContention,
			wantRetry: true,
		},
		{
			name:      "unexpected 23502 fails",
			res:       runner.StepResult{SQLSTATE: "23502", ErrTable: "orders"},
			opts:      ClassifyOpts{RetryOn: []string{"40001"}, Attempt: 0, MaxRetries: 3},
			wantClass: ClassUnexpectedAbort,
			wantRetry: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			sig, retry := ClassifyStep(tc.res, tc.opts)
			if sig.Class != tc.wantClass || retry != tc.wantRetry {
				t.Fatalf("got (%+v, retry=%v), want (%s, retry=%v)", sig, retry, tc.wantClass, tc.wantRetry)
			}
		})
	}
}
