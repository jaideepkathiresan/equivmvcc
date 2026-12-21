package pg

import (
	"fmt"
	"strings"
)

const (
	DefaultTemplateDB = "template_equiv"
	DefaultTestDB     = "testdb"
	DefaultUser       = "equivmvcc"
)

type Config struct {
	SocketDir        string
	DataDir          string
	LogFile          string
	User             string
	CrashMode        bool
	Fsync            bool
	DeadlockTimeout  string
	LockTimeout      string
	StatementTimeout string
}

func (c Config) withDefaults() Config {
	if c.User == "" {
		c.User = DefaultUser
	}
	if c.DeadlockTimeout == "" {
		c.DeadlockTimeout = "200ms"
	}
	if c.LockTimeout == "" {
		c.LockTimeout = "1500ms"
	}
	if c.StatementTimeout == "" {
		c.StatementTimeout = "5s"
	}
	return c
}

// RenderPostgresqlConf builds deterministic postgresql.conf overrides.
func (c Config) RenderPostgresqlConf() string {
	c = c.withDefaults()

	fsync := "off"
	syncCommit := "off"
	fullPageWrites := "off"
	if c.CrashMode {
		syncCommit = "on"
		fullPageWrites = "on"
		if c.Fsync {
			fsync = "on"
		}
	}

	esc := func(s string) string { return strings.ReplaceAll(s, "'", "''") }

	lines := []string{
		"listen_addresses = ''",
		fmt.Sprintf("unix_socket_directories = '%s'", esc(c.SocketDir)),
		"autovacuum = off",
		"jit = off",
		"max_parallel_workers_per_gather = 0",
		"synchronize_seqscans = off",
		"timezone = 'UTC'",
		"lc_messages = 'C'",
		"DateStyle = 'ISO, YMD'",
		"extra_float_digits = 1",
		"standard_conforming_strings = on",
		fmt.Sprintf("deadlock_timeout = '%s'", esc(c.DeadlockTimeout)),
		fmt.Sprintf("lock_timeout = '%s'", esc(c.LockTimeout)),
		fmt.Sprintf("statement_timeout = '%s'", esc(c.StatementTimeout)),
		"idle_in_transaction_session_timeout = 0",
		"wal_level = replica",
		"checkpoint_timeout = '1h'",
		fmt.Sprintf("fsync = %s", fsync),
		fmt.Sprintf("synchronous_commit = %s", syncCommit),
		fmt.Sprintf("full_page_writes = %s", fullPageWrites),
	}
	return strings.Join(lines, "\n") + "\n"
}
