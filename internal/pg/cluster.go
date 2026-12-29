package pg

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type Cluster struct {
	Config  Config
	rootDir string
	ownsDir bool
}

// NewCluster runs initdb under /tmp so Unix socket paths stay well below sun_path limits.
func NewCluster(ctx context.Context, cfg Config) (*Cluster, error) {
	rootDir, err := os.MkdirTemp("/tmp", "emv-*")
	if err != nil {
		return nil, fmt.Errorf("create temp cluster dir: %w", err)
	}
	ok := false
	defer func() {
		if !ok {
			_ = os.RemoveAll(rootDir)
		}
	}()

	cfg = cfg.withDefaults()
	if cfg.SocketDir == "" {
		cfg.SocketDir = filepath.Join(rootDir, "sock")
	}
	if cfg.DataDir == "" {
		cfg.DataDir = filepath.Join(rootDir, "pgdata")
	}
	if cfg.LogFile == "" {
		cfg.LogFile = filepath.Join(rootDir, "postgres.log")
	}

	if err := os.MkdirAll(cfg.SocketDir, 0o700); err != nil {
		return nil, fmt.Errorf("create socket dir: %w", err)
	}

	initCmd := exec.CommandContext(ctx, "initdb",
		"-D", cfg.DataDir,
		"-U", cfg.User,
		"-A", "trust",
		"--encoding=UTF8",
		"--locale=C",
		"--no-sync",
	)
	if out, err := initCmd.CombinedOutput(); err != nil {
		return nil, fmt.Errorf("initdb failed: %w\n%s", err, string(out))
	}

	confPath := filepath.Join(cfg.DataDir, "postgresql.conf")
	f, err := os.OpenFile(confPath, os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open postgresql.conf: %w", err)
	}
	if _, err := f.WriteString("\n" + cfg.RenderPostgresqlConf()); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("append postgresql.conf: %w", err)
	}
	if err := f.Close(); err != nil {
		return nil, fmt.Errorf("close postgresql.conf: %w", err)
	}

	ok = true
	return &Cluster{
		Config:  cfg,
		rootDir: rootDir,
		ownsDir: true,
	}, nil
}

func (c *Cluster) ConnString(dbName string) string {
	cfg := c.Config.withDefaults()
	q := url.Values{}
	q.Set("host", cfg.SocketDir)
	u := url.URL{
		Scheme:   "postgres",
		User:     url.User(cfg.User),
		Path:     "/" + dbName,
		RawQuery: q.Encode(),
	}
	return u.String()
}

func (c *Cluster) Start(ctx context.Context) error {
	args := []string{
		"-D", c.Config.DataDir,
		"-l", c.Config.LogFile,
		"-w",
	}
	if c.Config.SocketDir != "" {
		// Override unix_socket_directories so cloned PGDATA binds to this cluster's socket dir.
		args = append(args, "-o", fmt.Sprintf("-k '%s'", strings.ReplaceAll(c.Config.SocketDir, "'", "''")))
	}
	args = append(args, "start")

	cmd := exec.CommandContext(ctx, "pg_ctl", args...)
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("pg_ctl start failed: %w\n%s", err, string(out))
	}
	return c.WaitReady(ctx, 10*time.Second)
}

// WaitReady retries transient startup errors (57P03 and socket-not-up yet) and
// fails fast on permanent auth/config errors.
func (c *Cluster) WaitReady(ctx context.Context, timeout time.Duration) error {
	cfg := c.Config.withDefaults()
	deadline := time.Now().Add(timeout)

	for {
		checkCtx, cancel := context.WithTimeout(ctx, time.Second)
		readyOut, readyErr := exec.CommandContext(checkCtx, "pg_isready", "-h", cfg.SocketDir, "-U", cfg.User, "-d", "postgres").CombinedOutput()
		if readyErr == nil {
			conn, err := c.Connect(checkCtx, "postgres")
			if err == nil {
				var one int
				qErr := conn.QueryRow(checkCtx, "SELECT 1").Scan(&one)
				_ = conn.Close(checkCtx)
				cancel()
				if qErr == nil && one == 1 {
					return nil
				}
				if qErr != nil && !isTransientStartupErr(qErr) {
					return fmt.Errorf("readiness probe failed: %w", qErr)
				}
			} else {
				cancel()
				if !isTransientStartupErr(err) {
					return fmt.Errorf("readiness connect failed: %w", err)
				}
			}
		} else {
			cancel()
		}

		if time.Now().After(deadline) {
			return fmt.Errorf("postgres not ready within %s (last pg_isready: %s)", timeout, strings.TrimSpace(string(readyOut)))
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(25 * time.Millisecond):
		}
	}
}

func isTransientStartupErr(err error) bool {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code == "57P03"
	}
	if errors.Is(err, io.EOF) ||
		errors.Is(err, syscall.ECONNREFUSED) ||
		errors.Is(err, syscall.ENOENT) ||
		errors.Is(err, syscall.ECONNRESET) ||
		errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	return false
}

func (c *Cluster) Stop(ctx context.Context) error {
	return c.stopWithMode(ctx, "fast")
}

// Crash sends SIGQUIT via pg_ctl -m immediate so the next Start runs WAL recovery.
func (c *Cluster) Crash(ctx context.Context) error {
	return c.stopWithMode(ctx, "immediate")
}

func (c *Cluster) stopWithMode(ctx context.Context, mode string) error {
	pidPath := filepath.Join(c.Config.DataDir, "postmaster.pid")
	if _, err := os.Stat(pidPath); os.IsNotExist(err) {
		return nil
	}
	cmd := exec.CommandContext(ctx, "pg_ctl",
		"-D", c.Config.DataDir,
		"-m", mode,
		"-w",
		"stop",
	)
	if out, err := cmd.CombinedOutput(); err != nil {
		c.forceKillFromPIDFile(pidPath)
		return fmt.Errorf("pg_ctl stop -m %s failed: %w\n%s", mode, err, string(out))
	}
	return nil
}

func (c *Cluster) forceKillFromPIDFile(pidPath string) {
	data, err := os.ReadFile(pidPath)
	if err != nil {
		return
	}
	lines := strings.Split(string(data), "\n")
	if len(lines) == 0 {
		return
	}
	pid, err := strconv.Atoi(strings.TrimSpace(lines[0]))
	if err != nil || pid <= 0 {
		return
	}
	_ = syscall.Kill(pid, syscall.SIGKILL)

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if err := syscall.Kill(pid, 0); errors.Is(err, syscall.ESRCH) {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func (c *Cluster) Close(ctx context.Context) error {
	stopCtx := ctx
	if ctx.Err() != nil {
		var cancel context.CancelFunc
		stopCtx, cancel = context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
	}

	stopErr := c.Stop(stopCtx)
	if stopErr != nil {
		if _, err := os.Stat(filepath.Join(c.Config.DataDir, "postmaster.pid")); err == nil {
			// Do not delete PGDATA out from under a postmaster that may still be alive.
			return stopErr
		}
	}

	var rmErr error
	if c.ownsDir && c.rootDir != "" {
		rmErr = os.RemoveAll(c.rootDir)
	}
	return errors.Join(stopErr, rmErr)
}

// Connect opens a pgx connection using simple protocol.
func (c *Cluster) Connect(ctx context.Context, dbName string) (*pgx.Conn, error) {
	return c.ConnectWithMode(ctx, dbName, pgx.QueryExecModeSimpleProtocol)
}

func (c *Cluster) ConnectWithMode(ctx context.Context, dbName string, mode pgx.QueryExecMode) (*pgx.Conn, error) {
	cfg, err := pgx.ParseConfig(c.ConnString(dbName))
	if err != nil {
		return nil, fmt.Errorf("parse conn config: %w", err)
	}
	cfg.DefaultQueryExecMode = mode
	return pgx.ConnectConfig(ctx, cfg)
}

// SeedTemplate creates, seeds, freezes, and locks templateDB as a non-connectable template.
func (c *Cluster) SeedTemplate(ctx context.Context, templateDB, seedSQL string) error {
	admin, err := c.Connect(ctx, "postgres")
	if err != nil {
		return err
	}
	defer func() { _ = admin.Close(ctx) }()

	ident := pgx.Identifier{templateDB}.Sanitize()
	// DROP DATABASE rejects datistemplate=true even with WITH (FORCE).
	if _, err := admin.Exec(ctx, "ALTER DATABASE "+ident+" WITH IS_TEMPLATE false"); err != nil {
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != "3D000" {
			return fmt.Errorf("unmark template db %s: %w", templateDB, err)
		}
	}
	if _, err := admin.Exec(ctx, "DROP DATABASE IF EXISTS "+ident+" WITH (FORCE)"); err != nil {
		return fmt.Errorf("drop template db %s: %w", templateDB, err)
	}
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+ident); err != nil {
		return fmt.Errorf("create template db %s: %w", templateDB, err)
	}

	tplConn, err := c.Connect(ctx, templateDB)
	if err != nil {
		return err
	}
	closed := false
	defer func() {
		if !closed {
			_ = tplConn.Close(ctx)
		}
	}()

	if seedSQL != "" {
		if _, err := tplConn.Exec(ctx, seedSQL); err != nil {
			return fmt.Errorf("seed template db %s: %w", templateDB, err)
		}
	}
	if _, err := tplConn.Exec(ctx, "VACUUM FREEZE ANALYZE"); err != nil {
		return fmt.Errorf("freeze template db %s: %w", templateDB, err)
	}
	closed = true
	if err := tplConn.Close(ctx); err != nil {
		return fmt.Errorf("close template db %s: %w", templateDB, err)
	}

	if _, err := admin.Exec(ctx, "ALTER DATABASE "+ident+" WITH IS_TEMPLATE true ALLOW_CONNECTIONS false"); err != nil {
		return fmt.Errorf("lock template db %s: %w", templateDB, err)
	}
	return nil
}

// ResetTestDB checks for lingering prepared transactions, forces testDB down,
// and clones a fresh testDB from templateDB.
func (c *Cluster) ResetTestDB(ctx context.Context, templateDB, testDB string) error {
	admin, err := c.Connect(ctx, "postgres")
	if err != nil {
		return err
	}
	defer func() { _ = admin.Close(ctx) }()

	var preparedCount int
	if err := admin.QueryRow(ctx, "SELECT count(*) FROM pg_prepared_xacts").Scan(&preparedCount); err != nil {
		return fmt.Errorf("check pg_prepared_xacts: %w", err)
	}
	if preparedCount > 0 {
		return fmt.Errorf("refusing template clone with %d lingering prepared transaction(s)", preparedCount)
	}

	if err := terminateDBSessions(ctx, admin, testDB); err != nil {
		return err
	}

	testIdent := pgx.Identifier{testDB}.Sanitize()
	tplIdent := pgx.Identifier{templateDB}.Sanitize()
	if _, err := admin.Exec(ctx, "DROP DATABASE IF EXISTS "+testIdent+" WITH (FORCE)"); err != nil {
		return fmt.Errorf("drop test db %s: %w", testDB, err)
	}
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+testIdent+" TEMPLATE "+tplIdent); err != nil {
		return fmt.Errorf("create test db %s from %s: %w", testDB, templateDB, err)
	}
	return nil
}

func terminateDBSessions(ctx context.Context, admin *pgx.Conn, dbName string) error {
	_, err := admin.Exec(ctx,
		`SELECT pg_terminate_backend(pid, 5000)
		 FROM pg_stat_activity
		 WHERE datname = $1 AND pid <> pg_backend_pid()`,
		dbName,
	)
	if err != nil {
		return fmt.Errorf("terminate sessions on %s: %w", dbName, err)
	}
	return nil
}
