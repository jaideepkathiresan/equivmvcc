package oracle

import (
	"regexp"
	"slices"
	"strconv"

	"github.com/jaideepkathiresan/equivmvcc/internal/runner"
)

type FailureClass string

const (
	ClassNone                 FailureClass = ""
	ClassUnexpectedAbort      FailureClass = "UNEXPECTED_ABORT"
	ClassDeadlockRegression   FailureClass = "LOCK_DEADLOCK_REGRESSION"
	ClassRetryableContention  FailureClass = "RETRYABLE_CONTENTION"
	ClassStateDivergence      FailureClass = "STATE_DIVERGENCE"
	ClassResultDivergence     FailureClass = "RESULT_DIVERGENCE"
	ClassDurabilityLoss       FailureClass = "DURABILITY_LOSS"
	ClassInconclusiveStraddle FailureClass = "INCONCLUSIVE_STRADDLE_WRITE"
)

type FailureSig struct {
	Class     FailureClass `json:"class"`
	SQLSTATE  string       `json:"sqlstate,omitempty"`
	Table     string       `json:"table,omitempty"`
	MigStepID string       `json:"mig_step_id,omitempty"`
}

type DeadlockInfo struct {
	PIDs         []int32 `json:"pids"`
	RawDetail    string  `json:"raw_detail"`
	HasMigration bool    `json:"has_migration"`
}

type ClassifyOpts struct {
	MigPIDs         map[int32]bool
	RetryOn         []string
	Attempt         int
	MaxRetries      int
	InCrash         bool
	StrictDeadlocks bool
	MigStepID       string
}

var deadlockPIDRe = regexp.MustCompile(`Process (\d+) waits for`)

func ParseDeadlockDetail(detail string, migPIDs map[int32]bool) DeadlockInfo {
	info := DeadlockInfo{RawDetail: detail}
	if detail == "" {
		return info
	}

	seen := make(map[int32]bool)
	for _, match := range deadlockPIDRe.FindAllStringSubmatch(detail, -1) {
		pid64, err := strconv.ParseInt(match[1], 10, 32)
		if err != nil {
			continue
		}
		pid := int32(pid64)
		if !seen[pid] {
			seen[pid] = true
			info.PIDs = append(info.PIDs, pid)
			if migPIDs[pid] {
				info.HasMigration = true
			}
		}
	}
	slices.Sort(info.PIDs)
	return info
}

func ClassifyStep(res runner.StepResult, opts ClassifyOpts) (FailureSig, bool) {
	if res.SQLSTATE == "" {
		return FailureSig{}, false
	}

	sig := FailureSig{
		SQLSTATE:  res.SQLSTATE,
		Table:     res.ErrTable,
		MigStepID: opts.MigStepID,
	}

	if isDisconnectSQLSTATE(res.SQLSTATE) {
		if opts.InCrash {
			return FailureSig{}, false
		}
		sig.Class = ClassUnexpectedAbort
		return sig, false
	}

	if res.SQLSTATE == "40P01" {
		info := ParseDeadlockDetail(res.ErrDetail, opts.MigPIDs)
		canRetry := slices.Contains(opts.RetryOn, "40P01") && opts.Attempt < opts.MaxRetries
		if info.HasMigration || !canRetry || opts.StrictDeadlocks {
			sig.Class = ClassDeadlockRegression
			return sig, false
		}
		sig.Class = ClassRetryableContention
		return sig, true
	}

	if slices.Contains(opts.RetryOn, res.SQLSTATE) {
		if opts.Attempt < opts.MaxRetries {
			sig.Class = ClassRetryableContention
			return sig, true
		}
		sig.Class = ClassUnexpectedAbort
		return sig, false
	}

	sig.Class = ClassUnexpectedAbort
	return sig, false
}

func isDisconnectSQLSTATE(code string) bool {
	switch code {
	case "57P01", "57P02", "57P03", "08006":
		return true
	default:
		return false
	}
}
