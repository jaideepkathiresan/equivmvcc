package pg

import (
	"strings"
	"testing"
)

func TestRenderPostgresqlConfDefaults(t *testing.T) {
	conf := Config{SocketDir: "/tmp/sock"}.RenderPostgresqlConf()
	for _, want := range []string{
		"listen_addresses = ''",
		"autovacuum = off",
		"jit = off",
		"max_parallel_workers_per_gather = 0",
		"synchronize_seqscans = off",
		"deadlock_timeout = '200ms'",
		"lock_timeout = '1500ms'",
		"statement_timeout = '5s'",
		"fsync = off",
		"synchronous_commit = off",
		"full_page_writes = off",
	} {
		if !strings.Contains(conf, want) {
			t.Fatalf("missing %q in rendered config:\n%s", want, conf)
		}
	}
}

func TestRenderPostgresqlConfCrashMode(t *testing.T) {
	conf := Config{SocketDir: "/tmp/sock", CrashMode: true, Fsync: false}.RenderPostgresqlConf()
	for _, want := range []string{
		"synchronous_commit = on",
		"full_page_writes = on",
		"fsync = off",
	} {
		if !strings.Contains(conf, want) {
			t.Fatalf("missing %q in crash config:\n%s", want, conf)
		}
	}

	confFsync := Config{SocketDir: "/tmp/sock", CrashMode: true, Fsync: true}.RenderPostgresqlConf()
	if !strings.Contains(confFsync, "fsync = on") {
		t.Fatalf("expected fsync = on when opted in:\n%s", confFsync)
	}
}
