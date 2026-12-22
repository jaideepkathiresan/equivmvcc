package sched

import (
	"math/rand/v2"
	"strconv"
)

// GenerateLockContention builds a deterministic lock-contention schedule
// targeting `items(id int primary key, val int)`.
func GenerateLockContention(seed uint64) Schedule {
	r := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
	variant := r.IntN(3)

	switch variant {
	case 0:
		// T2 blocks on T1's transactionid lock.
		delta1 := 1 + r.IntN(10)
		delta2 := 1 + r.IntN(10)
		return Schedule{
			Version:      1,
			Seed:         seed,
			ProtocolMode: ProtocolSimple,
			Sessions:     []string{"T1", "T2"},
			Steps: []Step{
				{ID: 1, Session: "T1", Op: OpBegin, TxnGroup: 1, Mode: ModeWaitComplete},
				{ID: 2, Session: "T2", Op: OpBegin, TxnGroup: 2, Mode: ModeWaitComplete},
				{ID: 3, Session: "T1", Op: OpStmt, TxnGroup: 1, SQL: "UPDATE items SET val = val + " + strconv.Itoa(delta1) + " WHERE id = 1", Mode: ModeWaitComplete},
				{ID: 4, Session: "T2", Op: OpStmt, TxnGroup: 2, SQL: "UPDATE items SET val = val + " + strconv.Itoa(delta2) + " WHERE id = 1", Mode: ModeWaitBlocked, WaitTarget: "T1"},
				{ID: 5, Session: "T1", Op: OpCommit, TxnGroup: 1, Mode: ModeWaitComplete},
				{ID: 6, Session: "T2", Op: OpCommit, TxnGroup: 2, Mode: ModeWaitComplete},
			},
		}
	case 1:
		// Transitive wait chain: T3 waits on T2's tuple lock, which waits on T1's transactionid.
		return Schedule{
			Version:      1,
			Seed:         seed,
			ProtocolMode: ProtocolSimple,
			Sessions:     []string{"T1", "T2", "T3"},
			Steps: []Step{
				{ID: 1, Session: "T1", Op: OpBegin, TxnGroup: 1, Mode: ModeWaitComplete},
				{ID: 2, Session: "T2", Op: OpBegin, TxnGroup: 2, Mode: ModeWaitComplete},
				{ID: 3, Session: "T3", Op: OpBegin, TxnGroup: 3, Mode: ModeWaitComplete},
				{ID: 4, Session: "T1", Op: OpStmt, TxnGroup: 1, SQL: "UPDATE items SET val = val + 1 WHERE id = 1", Mode: ModeWaitComplete},
				{ID: 5, Session: "T2", Op: OpStmt, TxnGroup: 2, SQL: "UPDATE items SET val = val + 2 WHERE id = 1", Mode: ModeWaitBlocked, WaitTarget: "T1"},
				{ID: 6, Session: "T3", Op: OpStmt, TxnGroup: 3, SQL: "UPDATE items SET val = val + 3 WHERE id = 1", Mode: ModeWaitBlocked, WaitTarget: "T1"},
				{ID: 7, Session: "T1", Op: OpCommit, TxnGroup: 1, Mode: ModeWaitComplete},
				{ID: 8, Session: "T2", Op: OpCommit, TxnGroup: 2, Mode: ModeWaitComplete},
				{ID: 9, Session: "T3", Op: OpCommit, TxnGroup: 3, Mode: ModeWaitComplete},
			},
		}
	default:
		// DDL lock queue: T1 holds ACCESS SHARE, M waits for ACCESS EXCLUSIVE, T2 queues behind M.
		return Schedule{
			Version:      1,
			Seed:         seed,
			ProtocolMode: ProtocolSimple,
			Sessions:     []string{"M", "T1", "T2"},
			Steps: []Step{
				{ID: 1, Session: "T1", Op: OpBegin, TxnGroup: 1, Mode: ModeWaitComplete},
				{ID: 2, Session: "T1", Op: OpStmt, TxnGroup: 1, SQL: "SELECT val FROM items WHERE id = 1", Mode: ModeWaitComplete},
				{ID: 3, Session: "M", Op: OpBegin, TxnGroup: 2, Mode: ModeWaitComplete},
				{ID: 4, Session: "M", Op: OpStmt, TxnGroup: 2, SQL: "LOCK TABLE items IN ACCESS EXCLUSIVE MODE", Mode: ModeWaitBlocked, WaitTarget: "T1"},
				{ID: 5, Session: "T2", Op: OpBegin, TxnGroup: 3, Mode: ModeWaitComplete},
				{ID: 6, Session: "T2", Op: OpStmt, TxnGroup: 3, SQL: "SELECT val FROM items WHERE id = 1", Mode: ModeWaitBlocked, WaitTarget: "M"},
				{ID: 7, Session: "T1", Op: OpCommit, TxnGroup: 1, Mode: ModeWaitComplete},
				{ID: 8, Session: "M", Op: OpCommit, TxnGroup: 2, Mode: ModeWaitComplete},
				{ID: 9, Session: "T2", Op: OpCommit, TxnGroup: 3, Mode: ModeWaitComplete},
			},
		}
	}
}
