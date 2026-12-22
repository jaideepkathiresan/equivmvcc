package sched

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
)

type OpKind string

const (
	OpBegin        OpKind = "BEGIN"
	OpStmt         OpKind = "STMT"
	OpCommit       OpKind = "COMMIT"
	OpAbort        OpKind = "ABORT"
	OpCrashRestart OpKind = "CRASH_RESTART"
)

type CompletionMode string

const (
	ModeWaitComplete CompletionMode = "WAIT_COMPLETE"
	ModeWaitBlocked  CompletionMode = "WAIT_BLOCKED"
)

type ProtocolMode string

const (
	ProtocolSimple         ProtocolMode = "simple"
	ProtocolExtendedExec   ProtocolMode = "extended_exec"
	ProtocolExtendedCached ProtocolMode = "extended_cached"
)

type Schedule struct {
	Version      int          `json:"version"`
	Seed         uint64       `json:"seed"`
	ProtocolMode ProtocolMode `json:"protocol_mode"`
	Sessions     []string     `json:"sessions"`
	Steps        []Step       `json:"steps"`
}

type Step struct {
	ID         int            `json:"id"`
	Session    string         `json:"session"`
	Op         OpKind         `json:"op"`
	SQL        string         `json:"sql,omitempty"`
	TxnGroup   int            `json:"txn_group,omitempty"`
	Mode       CompletionMode `json:"mode,omitempty"`
	WaitTarget string         `json:"wait_target,omitempty"`
	// After is validated structurally; runner does not enforce it yet.
	After       []int    `json:"after,omitempty"`
	IsMigration bool     `json:"is_migration,omitempty"`
	MigStepID   string   `json:"mig_step_id,omitempty"`
	Ordered     bool     `json:"ordered,omitempty"`
	RetryOn     []string `json:"retry_on,omitempty"`
}

// Hash returns a SHA-256 hex digest of the JSON-encoded schedule.
func (s Schedule) Hash() (string, error) {
	b, err := json.Marshal(s)
	if err != nil {
		return "", fmt.Errorf("marshal schedule: %w", err)
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:]), nil
}

func (s Schedule) Validate() error {
	if s.Version <= 0 {
		return fmt.Errorf("invalid schedule version: %d", s.Version)
	}
	switch s.ProtocolMode {
	case "", ProtocolSimple, ProtocolExtendedExec, ProtocolExtendedCached:
	default:
		return fmt.Errorf("invalid protocol mode: %q", s.ProtocolMode)
	}

	knownSessions := make(map[string]bool, len(s.Sessions))
	for _, sess := range s.Sessions {
		if sess == "" {
			return fmt.Errorf("empty session name")
		}
		if knownSessions[sess] {
			return fmt.Errorf("duplicate session name: %q", sess)
		}
		knownSessions[sess] = true
	}

	openTxn := make(map[string]int)
	stepIDs := make(map[int]int, len(s.Steps))
	adj := make(map[int][]int, len(s.Steps))

	for i, st := range s.Steps {
		if _, dup := stepIDs[st.ID]; dup {
			return fmt.Errorf("duplicate step id %d", st.ID)
		}
		stepIDs[st.ID] = i

		if st.Op == OpCrashRestart {
			// Crash restarts kill all active sessions and roll back open txns.
			clear(openTxn)
			adj[st.ID] = st.After
			continue
		}

		if !knownSessions[st.Session] {
			return fmt.Errorf("step %d references unknown session %q", st.ID, st.Session)
		}
		if st.WaitTarget != "" && !knownSessions[st.WaitTarget] {
			return fmt.Errorf("step %d wait_target references unknown session %q", st.ID, st.WaitTarget)
		}
		if st.Mode != "" && st.Mode != ModeWaitComplete && st.Mode != ModeWaitBlocked {
			return fmt.Errorf("step %d has invalid mode %q", st.ID, st.Mode)
		}
		if st.Mode == ModeWaitBlocked && st.WaitTarget == st.Session {
			return fmt.Errorf("step %d cannot wait on its own session %q", st.ID, st.Session)
		}

		switch st.Op {
		case OpBegin:
			if openTxn[st.Session] != 0 {
				return fmt.Errorf("step %d begins nested txn on session %q", st.ID, st.Session)
			}
			if st.TxnGroup <= 0 {
				return fmt.Errorf("step %d BEGIN requires positive txn_group", st.ID)
			}
			openTxn[st.Session] = st.TxnGroup
		case OpStmt:
			if st.SQL == "" {
				return fmt.Errorf("step %d STMT requires SQL", st.ID)
			}
			if st.TxnGroup != 0 && openTxn[st.Session] != st.TxnGroup {
				return fmt.Errorf("step %d stmt txn_group %d does not match open txn %d on %q",
					st.ID, st.TxnGroup, openTxn[st.Session], st.Session)
			}
		case OpCommit, OpAbort:
			if openTxn[st.Session] == 0 {
				return fmt.Errorf("step %d %s without open BEGIN on session %q", st.ID, st.Op, st.Session)
			}
			if st.TxnGroup != 0 && openTxn[st.Session] != st.TxnGroup {
				return fmt.Errorf("step %d %s txn_group %d does not match open txn %d on %q",
					st.ID, st.Op, st.TxnGroup, openTxn[st.Session], st.Session)
			}
			delete(openTxn, st.Session)
		default:
			return fmt.Errorf("step %d has unknown op %q", st.ID, st.Op)
		}
		adj[st.ID] = st.After
	}

	for _, sess := range s.Sessions {
		if grp := openTxn[sess]; grp != 0 {
			return fmt.Errorf("session %q left txn_group %d unclosed", sess, grp)
		}
	}

	for id, deps := range adj {
		for _, dep := range deps {
			if _, ok := stepIDs[dep]; !ok {
				return fmt.Errorf("step %d depends on missing step %d", id, dep)
			}
		}
	}

	if hasCycle(adj) {
		return fmt.Errorf("schedule after-DAG contains a cycle")
	}
	return nil
}

func hasCycle(adj map[int][]int) bool {
	// 0 = unvisited, 1 = visiting, 2 = done.
	color := make(map[int]uint8, len(adj))
	var visit func(id int) bool
	visit = func(id int) bool {
		color[id] = 1
		for _, dep := range adj[id] {
			switch color[dep] {
			case 1:
				return true
			case 0:
				if visit(dep) {
					return true
				}
			}
		}
		color[id] = 2
		return false
	}
	for id := range adj {
		if color[id] == 0 && visit(id) {
			return true
		}
	}
	return false
}
