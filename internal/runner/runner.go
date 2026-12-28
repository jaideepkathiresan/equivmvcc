package runner

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/jaideepkathiresan/equivmvcc/internal/pg"
	"github.com/jaideepkathiresan/equivmvcc/internal/sched"
)

const (
	defaultPollInterval = 3 * time.Millisecond
	defaultWaitTimeout  = 3 * time.Second
	crashDrainTimeout   = 5 * time.Second
	closeTimeout        = 2 * time.Second
)

type Options struct {
	DBName         string
	PollInterval   time.Duration
	WaitTimeout    time.Duration
	SessionInitSQL map[string]string
}

type StepResult struct {
	StepID        int
	Session       string
	BackendPID    int32
	Op            sched.OpKind
	SQLSTATE      string
	ErrMsg        string
	ErrDetail     string
	ErrTable      string
	ErrConstraint string
	CommandTag    string
	ColNames      []string
	ColOIDs       []uint32
	ColTypeMods   []int32
	Rows          [][]any
	WasBlocked    bool
	BlockerPIDs   []int32
}

type Trace struct {
	ScheduleHash string
	Results      []StepResult
	SessionPIDs  map[string][]int32
}

type sessionWorker struct {
	name    string
	conn    *pgx.Conn
	pid     int32
	pending <-chan stepOutcome
}

type stepOutcome struct {
	res StepResult
	err error
}

// Run executes s on cluster using a dedicated c_ctrl connection to observe lock waits.
func Run(ctx context.Context, cluster *pg.Cluster, s sched.Schedule, opts Options) (*Trace, error) {
	if err := s.Validate(); err != nil {
		return nil, fmt.Errorf("invalid schedule: %w", err)
	}
	hash, err := s.Hash()
	if err != nil {
		return nil, err
	}

	if opts.DBName == "" {
		opts.DBName = pg.DefaultTestDB
	}
	if opts.PollInterval <= 0 {
		opts.PollInterval = defaultPollInterval
	}
	if opts.WaitTimeout <= 0 {
		opts.WaitTimeout = defaultWaitTimeout
	}

	runCtx, runCancel := context.WithCancel(ctx)
	defer runCancel()

	ctrl, err := cluster.Connect(runCtx, opts.DBName)
	if err != nil {
		return nil, fmt.Errorf("connect c_ctrl: %w", err)
	}

	mode := pgxMode(s.ProtocolMode)
	workers := make(map[string]*sessionWorker, len(s.Sessions))

	// Cancel in-flight queries and wait for worker goroutines before closing pgx conns.
	defer func() {
		runCancel()
		drainCtx, drainCancel := context.WithTimeout(context.Background(), crashDrainTimeout)
		defer drainCancel()
		for _, w := range workers {
			if w.pending != nil {
				_, _ = waitStep(drainCtx, w.pending)
				w.pending = nil
			}
		}
		closeCtx, closeCancel := context.WithTimeout(context.Background(), closeTimeout)
		defer closeCancel()
		for _, w := range workers {
			if w.conn != nil {
				_ = w.conn.Close(closeCtx)
			}
		}
		if ctrl != nil {
			_ = ctrl.Close(closeCtx)
		}
	}()

	sessionPIDs := make(map[string][]int32, len(s.Sessions))
	for _, name := range s.Sessions {
		w, err := connectSession(runCtx, cluster, opts.DBName, mode, name, opts.SessionInitSQL[name])
		if err != nil {
			return nil, err
		}
		workers[name] = w
		sessionPIDs[name] = append(sessionPIDs[name], w.pid)
	}

	results := make([]StepResult, 0, len(s.Steps))
	resultIdx := make(map[int]int, len(s.Steps))

	reserve := func(st sched.Step) {
		if _, exists := resultIdx[st.ID]; exists {
			return
		}
		resultIdx[st.ID] = len(results)
		results = append(results, StepResult{
			StepID:  st.ID,
			Session: st.Session,
			Op:      st.Op,
		})
	}

	recordOutcome := func(out stepOutcome) {
		if idx, ok := resultIdx[out.res.StepID]; ok {
			wasBlocked := results[idx].WasBlocked
			blockers := results[idx].BlockerPIDs
			results[idx] = out.res
			results[idx].WasBlocked = wasBlocked
			results[idx].BlockerPIDs = blockers
			return
		}
		resultIdx[out.res.StepID] = len(results)
		results = append(results, out.res)
	}

	// COMMIT/ABORT steps whose session still has a parked query are deferred so
	// other waiters can finish first (avoids harness self-deadlock on wakeup reordering).
	var deferred []sched.Step

	flushDeferred := func(waitAll bool) error {
		deadline := time.Now().Add(opts.WaitTimeout)
		for len(deferred) > 0 {
			progressed := false
			var remaining []sched.Step
			for _, dst := range deferred {
				dw := workers[dst.Session]
				if dw.pending != nil {
					select {
					case out := <-dw.pending:
						dw.pending = nil
						recordOutcome(out)
						if out.err != nil {
							return fmt.Errorf("drain pending on %s before step %d: %w", dw.name, dst.ID, out.err)
						}
					default:
						remaining = append(remaining, dst)
						continue
					}
				}
				out := execStep(runCtx, dw.conn, dw.pid, dst)
				recordOutcome(out)
				if out.err != nil {
					return fmt.Errorf("step %d (%s) failed: %w", dst.ID, dst.Session, out.err)
				}
				progressed = true
			}
			deferred = remaining
			if !progressed {
				if !waitAll {
					return nil
				}
				if time.Now().After(deadline) {
					return fmt.Errorf("timed out draining %d deferred step(s)", len(deferred))
				}
				select {
				case <-runCtx.Done():
					return runCtx.Err()
				case <-time.After(opts.PollInterval):
				}
			}
		}
		return nil
	}

	for _, st := range s.Steps {
		if err := flushDeferred(false); err != nil {
			return nil, err
		}

		if st.Op == sched.OpCrashRestart {
			// Do not drain deferred commits before crashing: the crash is meant to kill them.
			for _, dst := range deferred {
				results[resultIdx[dst.ID]].CommandTag = "ABORTED_BY_CRASH"
			}
			deferred = nil

			if err := cluster.Crash(runCtx); err != nil {
				return nil, fmt.Errorf("crash at step %d: %w", st.ID, err)
			}

			drainCtx, drainCancel := context.WithTimeout(runCtx, crashDrainTimeout)
			for _, w := range workers {
				if w.pending != nil {
					out, err := waitStep(drainCtx, w.pending)
					if err != nil {
						drainCancel()
						return nil, fmt.Errorf("drain %s after crash at step %d: %w", w.name, st.ID, err)
					}
					w.pending = nil
					if out.err != nil {
						out.res.ErrMsg = out.err.Error()
						if out.res.Op == sched.OpCommit {
							out.res.CommandTag = "COMMIT_UNCERTAIN"
						} else {
							out.res.CommandTag = "ABORTED_BY_CRASH"
						}
					} else if out.res.SQLSTATE == "57P01" || out.res.SQLSTATE == "57P02" || out.res.SQLSTATE == "57P03" {
						if out.res.Op == sched.OpCommit {
							out.res.CommandTag = "COMMIT_UNCERTAIN"
						} else {
							out.res.CommandTag = "ABORTED_BY_CRASH"
						}
					}
					recordOutcome(out)
				}
				if w.conn != nil {
					closeCtx, closeCancel := context.WithTimeout(context.Background(), closeTimeout)
					_ = w.conn.Close(closeCtx)
					closeCancel()
					w.conn = nil
				}
			}
			drainCancel()

			if err := cluster.Start(runCtx); err != nil {
				return nil, fmt.Errorf("restart after step %d: %w", st.ID, err)
			}
			if ctrl != nil {
				closeCtx, closeCancel := context.WithTimeout(context.Background(), closeTimeout)
				_ = ctrl.Close(closeCtx)
				closeCancel()
				ctrl = nil
			}
			ctrl, err = cluster.Connect(runCtx, opts.DBName)
			if err != nil {
				return nil, fmt.Errorf("reconnect c_ctrl: %w", err)
			}
			for _, name := range s.Sessions {
				w, err := connectSession(runCtx, cluster, opts.DBName, mode, name, opts.SessionInitSQL[name])
				if err != nil {
					return nil, fmt.Errorf("reconnect: %w", err)
				}
				workers[name] = w
				sessionPIDs[name] = append(sessionPIDs[name], w.pid)
			}
			recordOutcome(stepOutcome{res: StepResult{StepID: st.ID, Op: st.Op, CommandTag: "CRASH_RESTART"}})
			continue
		}

		w := workers[st.Session]
		if st.Op == sched.OpCommit || st.Op == sched.OpAbort {
			if w.pending != nil {
				select {
				case out := <-w.pending:
					w.pending = nil
					recordOutcome(out)
					if out.err != nil {
						return nil, fmt.Errorf("check pending on %s before step %d: %w", w.name, st.ID, out.err)
					}
				default:
					reserve(st)
					deferred = append(deferred, st)
					continue
				}
			}
		} else if w.pending != nil {
			out, err := waitStep(runCtx, w.pending)
			if err != nil {
				return nil, fmt.Errorf("wait pending on %s before step %d: %w", w.name, st.ID, err)
			}
			w.pending = nil
			recordOutcome(out)
			if out.err != nil {
				return nil, fmt.Errorf("pending step on %s before step %d failed: %w", w.name, st.ID, out.err)
			}
		}

		ch := make(chan stepOutcome, 1)
		go func(conn *pgx.Conn, pid int32, step sched.Step) {
			ch <- execStep(runCtx, conn, pid, step)
		}(w.conn, w.pid, st)

		if st.Mode == sched.ModeWaitBlocked {
			// Assign before polling so the cleanup defer always drains ch on error/cancel.
			w.pending = ch
			var targetPID int32
			if st.WaitTarget != "" {
				targetPID = workers[st.WaitTarget].pid
			}
			blocked, blockers, doneOut, err := waitUntilBlockedOrDone(runCtx, ctrl, w.pid, targetPID, ch, opts.PollInterval, opts.WaitTimeout)
			if err != nil {
				return nil, fmt.Errorf("step %d (%s) wait_blocked failed: %w", st.ID, st.Session, err)
			}
			if doneOut != nil {
				w.pending = nil
				recordOutcome(*doneOut)
				continue
			}
			if !blocked {
				return nil, fmt.Errorf("step %d (%s) did not block as expected", st.ID, st.Session)
			}
			reserve(st)
			idx := resultIdx[st.ID]
			results[idx].WasBlocked = true
			results[idx].BlockerPIDs = blockers
			continue
		}

		w.pending = ch
		out, err := waitStep(runCtx, ch)
		if err != nil {
			return nil, fmt.Errorf("step %d (%s) failed: %w", st.ID, st.Session, err)
		}
		w.pending = nil
		recordOutcome(out)
		if out.err != nil {
			return nil, fmt.Errorf("step %d (%s) failed: %w", st.ID, st.Session, out.err)
		}
	}

	if err := flushDeferred(true); err != nil {
		return nil, err
	}
	for _, name := range s.Sessions {
		w := workers[name]
		if w.pending == nil {
			continue
		}
		out, err := waitStep(runCtx, w.pending)
		if err != nil {
			return nil, fmt.Errorf("drain pending on %s: %w", name, err)
		}
		w.pending = nil
		recordOutcome(out)
		if out.err != nil {
			return nil, fmt.Errorf("drain pending on %s: %w", name, out.err)
		}
	}

	return &Trace{ScheduleHash: hash, Results: results, SessionPIDs: sessionPIDs}, nil
}

func connectSession(ctx context.Context, cluster *pg.Cluster, dbName string, mode pgx.QueryExecMode, name, initSQL string) (*sessionWorker, error) {
	conn, err := cluster.ConnectWithMode(ctx, dbName, mode)
	if err != nil {
		return nil, fmt.Errorf("connect session %s: %w", name, err)
	}
	if initSQL != "" {
		if _, err := conn.Exec(ctx, initSQL); err != nil {
			_ = conn.Close(ctx)
			return nil, fmt.Errorf("init session %s: %w", name, err)
		}
	}
	var pid int32
	if err := conn.QueryRow(ctx, "SELECT pg_backend_pid()").Scan(&pid); err != nil {
		_ = conn.Close(ctx)
		return nil, fmt.Errorf("fetch backend pid for %s: %w", name, err)
	}
	return &sessionWorker{name: name, conn: conn, pid: pid}, nil
}

func waitStep(ctx context.Context, ch <-chan stepOutcome) (stepOutcome, error) {
	select {
	case out := <-ch:
		return out, nil
	case <-ctx.Done():
		return stepOutcome{}, ctx.Err()
	}
}

func classifyStepErr(res StepResult, err error) stepOutcome {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		res.SQLSTATE = pgErr.Code
		res.ErrMsg = pgErr.Message
		res.ErrDetail = pgErr.Detail
		res.ErrTable = pgErr.TableName
		res.ErrConstraint = pgErr.ConstraintName
		return stepOutcome{res: res}
	}
	return stepOutcome{res: res, err: err}
}

func execStep(ctx context.Context, conn *pgx.Conn, pid int32, st sched.Step) stepOutcome {
	res := StepResult{
		StepID:     st.ID,
		Session:    st.Session,
		BackendPID: pid,
		Op:         st.Op,
	}

	sql := st.SQL
	switch st.Op {
	case sched.OpBegin:
		sql = "BEGIN"
	case sched.OpCommit:
		sql = "COMMIT"
	case sched.OpAbort:
		sql = "ROLLBACK"
	}

	rows, err := conn.Query(ctx, sql)
	if err != nil {
		return classifyStepErr(res, err)
	}
	defer rows.Close()

	if fds := rows.FieldDescriptions(); len(fds) > 0 {
		res.ColNames = make([]string, len(fds))
		res.ColOIDs = make([]uint32, len(fds))
		res.ColTypeMods = make([]int32, len(fds))
		for i, fd := range fds {
			res.ColNames[i] = fd.Name
			res.ColOIDs[i] = fd.DataTypeOID
			res.ColTypeMods[i] = fd.TypeModifier
		}
	}

	for rows.Next() {
		vals, vErr := rows.Values()
		if vErr != nil {
			return stepOutcome{res: res, err: vErr}
		}
		rowCopy := make([]any, len(vals))
		copy(rowCopy, vals)
		res.Rows = append(res.Rows, rowCopy)
	}
	if err := rows.Err(); err != nil {
		return classifyStepErr(res, err)
	}
	res.CommandTag = rows.CommandTag().String()
	return stepOutcome{res: res}
}

const lockWaitQuery = `
WITH RECURSIVE blockers(pid) AS (
	SELECT unnest(pg_blocking_pids($1))
	UNION
	SELECT unnest(pg_blocking_pids(b.pid))
	FROM blockers b
)
SELECT
	EXISTS (
		SELECT 1 FROM pg_stat_activity
		WHERE pid = $1 AND state = 'active' AND wait_event_type = 'Lock'
	) AS is_lock_wait,
	EXISTS (
		SELECT 1 FROM pg_locks
		WHERE pid = $1 AND NOT granted
	) AS has_ungranted,
	COALESCE((SELECT array_agg(pid ORDER BY pid) FROM blockers WHERE pid <> $1), '{}') AS blocker_pids
`

func waitUntilBlockedOrDone(
	ctx context.Context,
	ctrl *pgx.Conn,
	pid int32,
	targetPID int32,
	done <-chan stepOutcome,
	interval time.Duration,
	timeout time.Duration,
) (bool, []int32, *stepOutcome, error) {
	deadline := time.Now().Add(timeout)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case out := <-done:
			return false, nil, &out, nil
		case <-ctx.Done():
			return false, nil, nil, ctx.Err()
		case <-ticker.C:
			var isLockWait, hasUngranted bool
			var blockers []int32
			if err := ctrl.QueryRow(ctx, lockWaitQuery, pid).Scan(&isLockWait, &hasUngranted, &blockers); err != nil {
				return false, nil, nil, fmt.Errorf("poll lock wait: %w", err)
			}
			if isLockWait && hasUngranted && len(blockers) > 0 {
				if targetPID == 0 || slices.Contains(blockers, targetPID) {
					return true, blockers, nil, nil
				}
			}
			if time.Now().After(deadline) {
				return false, blockers, nil, fmt.Errorf("timed out waiting for pid %d to block on target %d (isLockWait=%v hasUngranted=%v last blockers=%v)", pid, targetPID, isLockWait, hasUngranted, blockers)
			}
		}
	}
}

func pgxMode(mode sched.ProtocolMode) pgx.QueryExecMode {
	switch mode {
	case sched.ProtocolExtendedExec:
		return pgx.QueryExecModeExec
	case sched.ProtocolExtendedCached:
		return pgx.QueryExecModeCacheStatement
	default:
		return pgx.QueryExecModeSimpleProtocol
	}
}
