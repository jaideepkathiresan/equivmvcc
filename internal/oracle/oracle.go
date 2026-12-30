package oracle

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/jaideepkathiresan/equivmvcc/internal/runner"
	"github.com/jaideepkathiresan/equivmvcc/internal/sched"
	"github.com/jaideepkathiresan/equivmvcc/internal/spec"
)

type CutKind string

const (
	CutTxnBoundary CutKind = "txn_boundary"
	CutStraddleRO  CutKind = "straddle_ro"
)

type Cut struct {
	Kind            CutKind `json:"kind"`
	Index           int     `json:"index"`
	SplitBeforeStep int     `json:"split_before_step,omitempty"`
}

type ReplayOutcome struct {
	Trace      *runner.Trace
	FinalState map[string]CanonTable
}

type BaselineReplayer interface {
	Replay(ctx context.Context, s sched.Schedule, cut Cut) (ReplayOutcome, error)
}

type CheckRequest struct {
	Isolation       string
	StrictDeadlocks bool
	Schedule        sched.Schedule
	CandidateTrace  *runner.Trace
	CandidateState  map[string]CanonTable
	MigPIDs         map[int32]bool
	Projection      []spec.TableProjection
	AtomicDDL       string
	Attempt         int
	MaxRetries      int
	DurableCheckFn  func(txnGroup int, state map[string]CanonTable) (present bool, partial bool)
}

type Verdict struct {
	OK         bool         `json:"ok"`
	Class      FailureClass `json:"class,omitempty"`
	Sig        FailureSig   `json:"sig,omitempty"`
	MatchedCut *Cut         `json:"matched_cut,omitempty"`
	Warnings   []string     `json:"warnings,omitempty"`
	Reason     string       `json:"reason,omitempty"`
}

// Check runs pure error classification, crash durability verification, and
// Mode A or hybrid Mode B cut comparison against a BaselineReplayer.
func Check(ctx context.Context, req CheckRequest, r BaselineReplayer) (Verdict, error) {
	if req.CandidateTrace == nil {
		return Verdict{}, fmt.Errorf("candidate trace is required")
	}

	stepByID := make(map[int]sched.Step, len(req.Schedule.Steps))
	txnOfStep := make(map[int]int, len(req.Schedule.Steps))
	openTxn := make(map[string]int)
	migSessions := make(map[string]bool)

	for _, st := range req.Schedule.Steps {
		stepByID[st.ID] = st
		if st.Op == sched.OpCrashRestart {
			clear(openTxn)
			continue
		}
		if st.IsMigration {
			migSessions[st.Session] = true
		}
		switch st.Op {
		case sched.OpBegin:
			openTxn[st.Session] = st.TxnGroup
			txnOfStep[st.ID] = st.TxnGroup
		case sched.OpStmt:
			if st.TxnGroup != 0 {
				txnOfStep[st.ID] = st.TxnGroup
			} else {
				txnOfStep[st.ID] = openTxn[st.Session]
			}
		case sched.OpCommit, sched.OpAbort:
			grp := st.TxnGroup
			if grp == 0 {
				grp = openTxn[st.Session]
			}
			txnOfStep[st.ID] = grp
			delete(openTxn, st.Session)
		}
	}

	migPIDs := req.MigPIDs
	if migPIDs == nil {
		migPIDs = deriveMigPIDs(req.CandidateTrace.SessionPIDs, migSessions)
	}

	var warnings []string
	abortedTxns := make(map[int]bool)

	for _, res := range req.CandidateTrace.Results {
		if res.Op == sched.OpCrashRestart {
			continue
		}
		st := stepByID[res.StepID]
		inCrash := res.CommandTag == "ABORTED_BY_CRASH" || res.CommandTag == "COMMIT_UNCERTAIN"
		opts := ClassifyOpts{
			MigPIDs:         migPIDs,
			RetryOn:         st.RetryOn,
			Attempt:         req.Attempt,
			MaxRetries:      req.MaxRetries,
			InCrash:         inCrash,
			StrictDeadlocks: req.StrictDeadlocks,
			MigStepID:       st.MigStepID,
		}
		sig, retryable := ClassifyStep(res, opts)
		if sig.Class != ClassNone {
			if retryable {
				warnings = append(warnings, fmt.Sprintf("step %d (%s): %s", res.StepID, res.Session, sig.SQLSTATE))
				if grp := txnOfStep[res.StepID]; grp > 0 {
					abortedTxns[grp] = true
				}
				continue
			}
			return Verdict{
				OK:       false,
				Class:    sig.Class,
				Sig:      sig,
				Warnings: warnings,
				Reason:   fmt.Sprintf("step %d (%s) failed with %s (%s)", res.StepID, res.Session, sig.Class, res.SQLSTATE),
			}, nil
		}
		if res.Op == sched.OpAbort || res.CommandTag == "ABORTED_BY_CRASH" {
			if grp := txnOfStep[res.StepID]; grp > 0 {
				abortedTxns[grp] = true
			}
		}
	}

	if v, failed := checkCrashDurability(req, stepByID, txnOfStep, warnings); failed {
		return v, nil
	}

	committedTxns := committedTxnOrder(req.CandidateTrace.Results, stepByID, txnOfStep, abortedTxns)
	candResByID := indexResults(req.CandidateTrace.Results)

	iso := strings.ToLower(strings.TrimSpace(req.Isolation))
	switch iso {
	case "repeatable read", "serializable":
		if r == nil {
			return Verdict{}, fmt.Errorf("baseline replayer is required for %s mode", req.Isolation)
		}
		cuts := txnBoundaryCuts(len(committedTxns))
		return searchCuts(ctx, r, req.Schedule, cuts, committedTxns, stepByID, txnOfStep, candResByID, req.CandidateState, warnings)

	case "read committed":
		if r == nil {
			return Verdict{}, fmt.Errorf("baseline replayer is required for %s mode", req.Isolation)
		}
		dmlSched := extractDMLSchedule(req.Schedule, abortedTxns)
		if err := dmlSched.Validate(); err != nil {
			return Verdict{}, fmt.Errorf("invalid extracted DML schedule: %w", err)
		}
		straddle := detectStraddle(req.Schedule, dmlSched, abortedTxns)
		if straddle.hasWritePrefix {
			sig := FailureSig{Class: ClassInconclusiveStraddle}
			return Verdict{
				OK:       false,
				Class:    ClassInconclusiveStraddle,
				Sig:      sig,
				Warnings: warnings,
				Reason:   fmt.Sprintf("txn_group %d straddles migration cut with a write prefix before step %d", straddle.txnGroup, straddle.splitStepID),
			}, nil
		}
		var cuts []Cut
		if straddle.hasROPrefix {
			cuts = append(cuts, Cut{
				Kind:            CutStraddleRO,
				Index:           straddle.cutIndex,
				SplitBeforeStep: straddle.splitStepID,
			})
		}
		cuts = append(cuts, txnBoundaryCuts(len(committedTxns))...)
		return searchCuts(ctx, r, dmlSched, cuts, committedTxns, stepByID, txnOfStep, candResByID, req.CandidateState, warnings)

	default:
		return Verdict{}, fmt.Errorf("unsupported isolation level %q", req.Isolation)
	}
}

func deriveMigPIDs(sessionPIDs map[string][]int32, migSessions map[string]bool) map[int32]bool {
	out := make(map[int32]bool)
	for sess, isMig := range migSessions {
		if !isMig {
			continue
		}
		for _, pid := range sessionPIDs[sess] {
			out[pid] = true
		}
	}
	return out
}

func checkCrashDurability(
	req CheckRequest,
	stepByID map[int]sched.Step,
	txnOfStep map[int]int,
	warnings []string,
) (Verdict, bool) {
	if req.DurableCheckFn == nil {
		return Verdict{}, false
	}

	hasCrash := false
	for _, st := range req.Schedule.Steps {
		if st.Op == sched.OpCrashRestart {
			hasCrash = true
			break
		}
	}
	if !hasCrash {
		return Verdict{}, false
	}

	// Track committed, uncertain, and open txns across crashes.
	openBeforeCrash := make(map[string]int)
	seenMigTxn := make(map[int]bool)
	for _, st := range req.Schedule.Steps {
		if st.IsMigration {
			if grp := txnOfStep[st.ID]; grp > 0 {
				seenMigTxn[grp] = true
			}
		}
	}

	resByID := indexResults(req.CandidateTrace.Results)
	var preCrashCommitted []int
	var uncertain []int
	var uncommittedAtCrash []int
	committedSet := make(map[int]bool)
	uncertainSet := make(map[int]bool)
	uncommittedSet := make(map[int]bool)

	for _, st := range req.Schedule.Steps {
		if st.Op == sched.OpCrashRestart {
			for _, grp := range openBeforeCrash {
				if grp > 0 && !seenMigTxn[grp] && !committedSet[grp] && !uncertainSet[grp] && !uncommittedSet[grp] {
					uncommittedSet[grp] = true
					uncommittedAtCrash = append(uncommittedAtCrash, grp)
				}
			}
			clear(openBeforeCrash)
			continue
		}

		grp := txnOfStep[st.ID]
		res, hasRes := resByID[st.ID]
		switch st.Op {
		case sched.OpBegin:
			openBeforeCrash[st.Session] = grp
		case sched.OpCommit:
			delete(openBeforeCrash, st.Session)
			if grp == 0 || seenMigTxn[grp] || !hasRes {
				continue
			}
			switch {
			case res.CommandTag == "COMMIT_UNCERTAIN":
				if !uncertainSet[grp] {
					uncertainSet[grp] = true
					uncertain = append(uncertain, grp)
				}
			case res.CommandTag == "ABORTED_BY_CRASH" || res.SQLSTATE != "":
				if !uncommittedSet[grp] {
					uncommittedSet[grp] = true
					uncommittedAtCrash = append(uncommittedAtCrash, grp)
				}
			default:
				if !committedSet[grp] {
					committedSet[grp] = true
					preCrashCommitted = append(preCrashCommitted, grp)
				}
			}
		case sched.OpAbort:
			delete(openBeforeCrash, st.Session)
			if grp > 0 && !seenMigTxn[grp] && !uncommittedSet[grp] {
				uncommittedSet[grp] = true
				uncommittedAtCrash = append(uncommittedAtCrash, grp)
			}
		}
	}

	// Only txns committed before the final crash need pre-crash durability checks;
	// post-crash commits are still covered by state comparison.
	lastCrashPos := -1
	for i, st := range req.Schedule.Steps {
		if st.Op == sched.OpCrashRestart {
			lastCrashPos = i
		}
	}
	commitPos := make(map[int]int)
	for i, st := range req.Schedule.Steps {
		if st.Op == sched.OpCommit {
			if grp := txnOfStep[st.ID]; grp > 0 {
				commitPos[grp] = i
			}
		}
	}

	for _, grp := range preCrashCommitted {
		if commitPos[grp] >= lastCrashPos {
			continue
		}
		present, partial := req.DurableCheckFn(grp, req.CandidateState)
		if !present || partial {
			sig := FailureSig{Class: ClassDurabilityLoss}
			return Verdict{
				OK:       false,
				Class:    ClassDurabilityLoss,
				Sig:      sig,
				Warnings: warnings,
				Reason:   fmt.Sprintf("committed txn_group %d missing or partial after crash recovery (present=%v partial=%v)", grp, present, partial),
			}, true
		}
	}

	for _, grp := range uncertain {
		_, partial := req.DurableCheckFn(grp, req.CandidateState)
		if partial {
			sig := FailureSig{Class: ClassDurabilityLoss}
			return Verdict{
				OK:       false,
				Class:    ClassDurabilityLoss,
				Sig:      sig,
				Warnings: warnings,
				Reason:   fmt.Sprintf("COMMIT_UNCERTAIN txn_group %d partially persisted after crash recovery", grp),
			}, true
		}
	}

	for _, grp := range uncommittedAtCrash {
		present, partial := req.DurableCheckFn(grp, req.CandidateState)
		if present || partial {
			sig := FailureSig{Class: ClassDurabilityLoss}
			return Verdict{
				OK:       false,
				Class:    ClassDurabilityLoss,
				Sig:      sig,
				Warnings: warnings,
				Reason:   fmt.Sprintf("uncommitted pre-crash txn_group %d left durable effect (present=%v partial=%v)", grp, present, partial),
			}, true
		}
	}

	_ = stepByID
	return Verdict{}, false
}

func committedTxnOrder(
	results []runner.StepResult,
	stepByID map[int]sched.Step,
	txnOfStep map[int]int,
	abortedTxns map[int]bool,
) []int {
	seen := make(map[int]bool)
	var order []int
	for _, res := range results {
		if res.Op != sched.OpCommit {
			continue
		}
		st := stepByID[res.StepID]
		if st.IsMigration {
			continue
		}
		grp := txnOfStep[res.StepID]
		if grp <= 0 || abortedTxns[grp] || seen[grp] {
			continue
		}
		if res.SQLSTATE != "" || res.CommandTag == "ABORTED_BY_CRASH" || res.CommandTag == "COMMIT_UNCERTAIN" {
			continue
		}
		seen[grp] = true
		order = append(order, grp)
	}
	return order
}

func txnBoundaryCuts(k int) []Cut {
	cuts := make([]Cut, 0, k+1)
	for i := 0; i <= k; i++ {
		cuts = append(cuts, Cut{Kind: CutTxnBoundary, Index: i})
	}
	return cuts
}

func searchCuts(
	ctx context.Context,
	r BaselineReplayer,
	replaySched sched.Schedule,
	cuts []Cut,
	committedTxns []int,
	stepByID map[int]sched.Step,
	txnOfStep map[int]int,
	candResByID map[int]runner.StepResult,
	candState map[string]CanonTable,
	warnings []string,
) (Verdict, error) {
	committedSet := make(map[int]bool, len(committedTxns))
	for _, grp := range committedTxns {
		committedSet[grp] = true
	}

	var firstClass FailureClass
	var firstTable string
	var firstReason string

	for _, cut := range cuts {
		outcome, err := r.Replay(ctx, replaySched, cut)
		if err != nil {
			return Verdict{}, fmt.Errorf("baseline replay at cut %+v: %w", cut, err)
		}

		resMatch, resReason := compareCommittedResults(replaySched.Steps, committedSet, stepByID, txnOfStep, candResByID, outcome.Trace)
		stateMatch, diffTable, stateReason := compareStates(candState, outcome.FinalState)

		if resMatch && stateMatch {
			c := cut
			return Verdict{
				OK:         true,
				MatchedCut: &c,
				Warnings:   warnings,
			}, nil
		}

		if firstClass == ClassNone {
			if !stateMatch {
				firstClass = ClassStateDivergence
				firstTable = diffTable
				firstReason = stateReason
			} else {
				firstClass = ClassResultDivergence
				firstReason = resReason
			}
		} else if firstClass == ClassResultDivergence && !stateMatch {
			firstClass = ClassStateDivergence
			firstTable = diffTable
			firstReason = stateReason
		}
	}

	if firstClass == ClassNone {
		firstClass = ClassStateDivergence
		firstReason = "no matching cut found"
	}

	return Verdict{
		OK:    false,
		Class: firstClass,
		Sig: FailureSig{
			Class: firstClass,
			Table: firstTable,
		},
		Warnings: warnings,
		Reason:   firstReason,
	}, nil
}

func compareCommittedResults(
	steps []sched.Step,
	committedSet map[int]bool,
	stepByID map[int]sched.Step,
	txnOfStep map[int]int,
	candResByID map[int]runner.StepResult,
	baseTrace *runner.Trace,
) (bool, string) {
	if baseTrace == nil {
		return false, "baseline trace is nil"
	}
	baseResByID := indexResults(baseTrace.Results)

	for _, st := range steps {
		if st.Op != sched.OpStmt || st.IsMigration {
			continue
		}
		grp := txnOfStep[st.ID]
		if !committedSet[grp] {
			continue
		}
		candRes, okC := candResByID[st.ID]
		baseRes, okB := baseResByID[st.ID]
		if !okC || !okB {
			if okC != okB {
				return false, fmt.Sprintf("step %d presence mismatch (candidate=%v baseline=%v)", st.ID, okC, okB)
			}
			continue
		}
		if candRes.SQLSTATE != baseRes.SQLSTATE {
			return false, fmt.Sprintf("step %d SQLSTATE mismatch (candidate=%q baseline=%q)", st.ID, candRes.SQLSTATE, baseRes.SQLSTATE)
		}
		candRows := CanonicalizeRows(candRes.ColNames, candRes.ColOIDs, candRes.ColTypeMods, candRes.Rows)
		baseRows := CanonicalizeRows(baseRes.ColNames, baseRes.ColOIDs, baseRes.ColTypeMods, baseRes.Rows)
		ordered := stepByID[st.ID].Ordered
		if !EqualRows(candRows, baseRows, ordered) {
			return false, fmt.Sprintf("step %d result rows diverge", st.ID)
		}
	}
	return true, ""
}

func compareStates(cand, base map[string]CanonTable) (bool, string, string) {
	keys := make([]string, 0, len(cand)+len(base))
	seen := make(map[string]bool, len(cand)+len(base))
	for k := range cand {
		if !seen[k] {
			seen[k] = true
			keys = append(keys, k)
		}
	}
	for k := range base {
		if !seen[k] {
			seen[k] = true
			keys = append(keys, k)
		}
	}
	slices.Sort(keys)

	for _, name := range keys {
		ct, okC := cand[name]
		bt, okB := base[name]
		if !okC || !okB {
			return false, name, fmt.Sprintf("logical table %q missing (candidate=%v baseline=%v)", name, okC, okB)
		}
		if !EqualRows(ct.Rows, bt.Rows, false) {
			return false, name, fmt.Sprintf("logical table %q rows diverge (candidate=%d baseline=%d)", name, len(ct.Rows), len(bt.Rows))
		}
	}
	return true, "", ""
}

// extractDMLSchedule strips migration steps, crash restarts, and aborted retry
// txn groups, and sanitizes WAIT_BLOCKED/After references so Validate passes.
func extractDMLSchedule(s sched.Schedule, abortedTxns map[int]bool) sched.Schedule {
	txnOfStep := make(map[int]int, len(s.Steps))
	openTxn := make(map[string]int)
	for _, st := range s.Steps {
		if st.Op == sched.OpCrashRestart {
			clear(openTxn)
			continue
		}
		switch st.Op {
		case sched.OpBegin:
			openTxn[st.Session] = st.TxnGroup
			txnOfStep[st.ID] = st.TxnGroup
		case sched.OpStmt:
			if st.TxnGroup != 0 {
				txnOfStep[st.ID] = st.TxnGroup
			} else {
				txnOfStep[st.ID] = openTxn[st.Session]
			}
		case sched.OpCommit, sched.OpAbort:
			grp := st.TxnGroup
			if grp == 0 {
				grp = openTxn[st.Session]
			}
			txnOfStep[st.ID] = grp
			delete(openTxn, st.Session)
		}
	}

	keptSteps := make([]sched.Step, 0, len(s.Steps))
	keptIDs := make(map[int]bool, len(s.Steps))
	keptSessions := make(map[string]bool, len(s.Sessions))

	for _, st := range s.Steps {
		if st.Op == sched.OpCrashRestart || st.IsMigration {
			continue
		}
		if grp := txnOfStep[st.ID]; grp > 0 && abortedTxns[grp] {
			continue
		}
		keptSteps = append(keptSteps, st)
		keptIDs[st.ID] = true
		keptSessions[st.Session] = true
	}

	for i := range keptSteps {
		st := &keptSteps[i]
		if st.Mode == sched.ModeWaitBlocked && st.WaitTarget != "" && !keptSessions[st.WaitTarget] {
			st.Mode = sched.ModeWaitComplete
			st.WaitTarget = ""
		} else if st.WaitTarget != "" && !keptSessions[st.WaitTarget] {
			st.WaitTarget = ""
		}
		if len(st.After) > 0 {
			filtered := make([]int, 0, len(st.After))
			for _, dep := range st.After {
				if keptIDs[dep] {
					filtered = append(filtered, dep)
				}
			}
			st.After = filtered
		}
	}

	sessions := make([]string, 0, len(keptSessions))
	for _, sess := range s.Sessions {
		if keptSessions[sess] {
			sessions = append(sessions, sess)
		}
	}

	return sched.Schedule{
		Version:      s.Version,
		Seed:         s.Seed,
		ProtocolMode: s.ProtocolMode,
		Sessions:     sessions,
		Steps:        keptSteps,
	}
}

type straddleInfo struct {
	hasROPrefix    bool
	hasWritePrefix bool
	txnGroup       int
	cutIndex       int
	splitStepID    int
}

func detectStraddle(orig sched.Schedule, dml sched.Schedule, abortedTxns map[int]bool) straddleInfo {
	firstMigIdx := -1
	for i, st := range orig.Steps {
		if st.IsMigration {
			firstMigIdx = i
			break
		}
	}
	if firstMigIdx < 0 {
		return straddleInfo{}
	}

	openTxn := make(map[string]int)
	txnStepOrder := make(map[int][]int)
	stepPos := make(map[int]int, len(orig.Steps))
	stepSQL := make(map[int]string, len(orig.Steps))

	for i, st := range orig.Steps {
		stepPos[st.ID] = i
		stepSQL[st.ID] = st.SQL
		if st.Op == sched.OpCrashRestart {
			clear(openTxn)
			continue
		}
		if st.IsMigration {
			continue
		}
		var grp int
		switch st.Op {
		case sched.OpBegin:
			openTxn[st.Session] = st.TxnGroup
			grp = st.TxnGroup
		case sched.OpStmt:
			grp = st.TxnGroup
			if grp == 0 {
				grp = openTxn[st.Session]
			}
			if grp > 0 && !abortedTxns[grp] {
				txnStepOrder[grp] = append(txnStepOrder[grp], st.ID)
			}
		case sched.OpCommit, sched.OpAbort:
			grp = st.TxnGroup
			if grp == 0 {
				grp = openTxn[st.Session]
			}
			delete(openTxn, st.Session)
		}
	}

	var roInfo straddleInfo
	seenTxnsBeforeCut := 0
	counted := make(map[int]bool)
	for i := 0; i < firstMigIdx; i++ {
		st := orig.Steps[i]
		if st.Op == sched.OpCommit && !st.IsMigration && st.TxnGroup > 0 && !abortedTxns[st.TxnGroup] && !counted[st.TxnGroup] {
			counted[st.TxnGroup] = true
			seenTxnsBeforeCut++
		}
	}

	for _, st := range dml.Steps {
		if st.Op != sched.OpStmt || st.TxnGroup == 0 {
			continue
		}
		ids := txnStepOrder[st.TxnGroup]
		if len(ids) < 2 {
			continue
		}
		var preIDs []int
		firstPostID := 0
		for _, id := range ids {
			if stepPos[id] < firstMigIdx {
				preIDs = append(preIDs, id)
			} else if firstPostID == 0 {
				firstPostID = id
			}
		}
		if len(preIDs) == 0 || firstPostID == 0 {
			continue
		}
		for _, id := range preIDs {
			if !isReadOnlySQL(stepSQL[id]) {
				return straddleInfo{
					hasWritePrefix: true,
					txnGroup:       st.TxnGroup,
					cutIndex:       seenTxnsBeforeCut,
					splitStepID:    firstPostID,
				}
			}
		}
		if !roInfo.hasROPrefix {
			roInfo = straddleInfo{
				hasROPrefix: true,
				txnGroup:    st.TxnGroup,
				cutIndex:    seenTxnsBeforeCut,
				splitStepID: firstPostID,
			}
		}
	}
	return roInfo
}

func isReadOnlySQL(sql string) bool {
	trimmed := strings.TrimSpace(stripLeadingComments(sql))
	upper := strings.ToUpper(trimmed)
	if upper == "" {
		return true
	}
	if strings.Contains(upper, "FOR UPDATE") ||
		strings.Contains(upper, "FOR NO KEY UPDATE") ||
		strings.Contains(upper, "FOR SHARE") ||
		strings.Contains(upper, "FOR KEY SHARE") {
		return false
	}
	for _, prefix := range []string{"SELECT", "VALUES", "SHOW", "EXPLAIN", "TABLE"} {
		if upper == prefix || strings.HasPrefix(upper, prefix+" ") || strings.HasPrefix(upper, prefix+"\t") || strings.HasPrefix(upper, prefix+"\n") || strings.HasPrefix(upper, prefix+"(") {
			return true
		}
	}
	return false
}

func stripLeadingComments(s string) string {
	for {
		s = strings.TrimSpace(s)
		switch {
		case strings.HasPrefix(s, "--"):
			if idx := strings.IndexByte(s, '\n'); idx >= 0 {
				s = s[idx+1:]
				continue
			}
			return ""
		case strings.HasPrefix(s, "/*"):
			if idx := strings.Index(s, "*/"); idx >= 0 {
				s = s[idx+2:]
				continue
			}
			return ""
		default:
			return s
		}
	}
}

func indexResults(results []runner.StepResult) map[int]runner.StepResult {
	out := make(map[int]runner.StepResult, len(results))
	for _, res := range results {
		out[res.StepID] = res
	}
	return out
}
