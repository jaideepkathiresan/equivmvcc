package spec

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func validSpecJSON() string {
	return `{
  "version": 1,
  "name": "add_status_col",
  "postgres": {
    "major": 16,
    "shared_settings": {"work_mem": "16MB"}
  },
  "seed_sql": "CREATE TABLE items (id int PRIMARY KEY, val text NOT NULL);",
  "projection": {
    "tables": [
      {
        "logical_name": "items",
        "primary_key": ["id"],
        "columns": [
          {"name": "id", "type": "integer"},
          {"name": "val", "type": "text"},
          {"name": "status", "type": "text", "is_new": true, "pre_expr": "'pending'::text"}
        ]
      }
    ]
  },
  "baseline": {
    "isolation": "read committed",
    "atomic_ddl": "ALTER TABLE items ADD COLUMN status text NOT NULL DEFAULT 'pending';"
  },
  "candidate": {
    "steps": [
      {"id": "expand", "kind": "expand", "sql": "ALTER TABLE items ADD COLUMN status text;", "target_table": "items"},
      {"id": "backfill", "kind": "backfill_chunk", "sql": "UPDATE items SET status = 'pending' WHERE id BETWEEN $1 AND $2;", "chunks": ["1,10", "11,20"], "idempotent": true}
    ]
  },
  "crash_policy": {
    "enabled": true,
    "max_crashes": 1,
    "allowed_after_steps": ["expand"],
    "retry_mode": "idempotent_only"
  },
  "workload": {
    "max_concurrent_txns": 2,
    "protocol_mode": "simple",
    "templates": [
      {
        "name": "read_top",
        "search_path": "public",
        "isolation": "repeatable read",
        "retry_on": ["40001", "40P01"],
        "max_retries": 2,
        "statements": [
          {
            "kind": "read",
            "sql": "SELECT id, val FROM items ORDER BY id LIMIT 5;",
            "ordered": true,
            "result_schema": [{"name": "id", "type": "integer"}, {"name": "val", "type": "text"}]
          }
        ]
      }
    ]
  }
}`
}

func TestParseAndLoadValidSpec(t *testing.T) {
	s, err := Parse(strings.NewReader(validSpecJSON()))
	if err != nil {
		t.Fatalf("Parse valid spec failed: %v", err)
	}
	tbl := s.Projection.Tables[0]
	if got := tbl.EffectivePreRelation(); got != "items" {
		t.Fatalf("EffectivePreRelation = %q, want items", got)
	}
	if got := tbl.EffectivePostRelation(); got != "items" {
		t.Fatalf("EffectivePostRelation = %q, want items", got)
	}
	if got := tbl.Columns[1].EffectiveExpr(); got != "val" {
		t.Fatalf("EffectiveExpr = %q, want val", got)
	}

	p := filepath.Join(t.TempDir(), "spec.json")
	if err := os.WriteFile(p, []byte(validSpecJSON()), 0o600); err != nil {
		t.Fatalf("write temp spec: %v", err)
	}
	if _, err := Load(p); err != nil {
		t.Fatalf("Load valid spec failed: %v", err)
	}
}

func TestParseRejectsUnknownAndTrailing(t *testing.T) {
	badUnknown := strings.Replace(validSpecJSON(), `"version": 1,`, `"version": 1, "typo": true,`, 1)
	if _, err := Parse(strings.NewReader(badUnknown)); err == nil {
		t.Fatal("expected unknown field error")
	}
	badTrailing := validSpecJSON() + ` {}`
	if _, err := Parse(strings.NewReader(badTrailing)); err == nil {
		t.Fatal("expected trailing content error")
	}
}

func TestValidateRules(t *testing.T) {
	cases := []struct {
		name string
		old  string
		new  string
	}{
		{"bad version", `"version": 1`, `"version": 2`},
		{"missing pre_expr on new col", `"pre_expr": "'pending'::text"`, `"pre_expr": ""`},
		{"missing protocol_mode", `"protocol_mode": "simple"`, `"protocol_mode": ""`},
		{"invalid protocol_mode", `"protocol_mode": "simple"`, `"protocol_mode": "binary"`},
		{"invalid retry_on", `"40P01"`, `"40p01"`},
		{"unknown allowed_after_steps", `"allowed_after_steps": ["expand"]`, `"allowed_after_steps": ["missing"]`},
		{"invalid retry_mode", `"retry_mode": "idempotent_only"`, `"retry_mode": "skip"`},
		{"empty backfill chunks", `"chunks": ["1,10", "11,20"]`, `"chunks": []`},
		{"invalid isolation override", `"isolation": "repeatable read"`, `"isolation": "snapshot"`},
		{"search_path injection", `"search_path": "public"`, `"search_path": "public; DROP TABLE items"`},
		{"negative max_retries", `"max_retries": 2`, `"max_retries": -1`},
		{"pk missing from columns", `"primary_key": ["id"]`, `"primary_key": ["nope"]`},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			raw := strings.Replace(validSpecJSON(), tc.old, tc.new, 1)
			if _, err := Parse(strings.NewReader(raw)); err == nil {
				t.Fatalf("expected validation error for %s", tc.name)
			}
		})
	}
}

func TestCheckTemplateSQL(t *testing.T) {
	pass := []struct {
		name    string
		sql     string
		ordered bool
		retried bool
	}{
		{"top-level order and limit", "SELECT id FROM items ORDER BY id LIMIT 10;", true, true},
		{"scoped subquery order and limit", "SELECT id FROM (SELECT id FROM items ORDER BY id LIMIT 1) s;", false, true},
		{"keywords in string literal", "SELECT 'NOTIFY pg_advisory_lock LIMIT 1' FROM items;", false, true},
		{"escaped single quote", "SELECT 'it''s NOTIFY' FROM items;", false, true},
		{"E-string backslash quote", `SELECT E'it\'s ALTER SYSTEM' FROM items;`, false, true},
		{"dollar quote", "SELECT $$CREATE ROLE x LIMIT 1$$ FROM items;", false, true},
		{"tagged dollar quote", "SELECT $body$NOTIFY foo;$body$ FROM items;", false, true},
		{"nested block comment", "SELECT /* outer /* NOTIFY */ LIMIT 1 */ id FROM items;", false, true},
		{"line comment at EOF", "SELECT id FROM items -- NOTIFY LIMIT 1", false, true},
		{"identifier prefix", "SELECT notify_user FROM items;", false, true},
		{"quoted limit ident", `SELECT "limit" FROM items;`, false, true},
		{"notify allowed when not retried", "NOTIFY chan;", false, false},
		{"advisory lock allowed when not retried", "SELECT pg_advisory_lock(1);", false, false},
	}
	for _, tc := range pass {
		t.Run("pass/"+tc.name, func(t *testing.T) {
			if err := checkTemplateSQL(tc.sql, tc.ordered, tc.retried); err != nil {
				t.Fatalf("unexpected error for %q: %v", tc.sql, err)
			}
		})
	}

	fail := []struct {
		name    string
		sql     string
		ordered bool
		retried bool
	}{
		{"limit without order by", "SELECT id FROM items LIMIT 1;", false, false},
		{"outer order by does not mask inner limit", "SELECT id FROM (SELECT id FROM items LIMIT 1) s ORDER BY id;", true, false},
		{"ordered true without order by", "SELECT id FROM items;", true, false},
		{"notify in retried", "NOTIFY ch;", false, true},
		{"alter system in retried", "ALTER SYSTEM SET work_mem = '1MB';", false, true},
		{"create role in retried", "CREATE ROLE r;", false, true},
		{"pg_advisory_lock in retried", "SELECT pg_advisory_lock(42);", false, true},
		{"pg_try_advisory_lock in retried", "SELECT pg_try_advisory_lock(42);", false, true},
		{"unterminated single quote", "SELECT 'oops", false, false},
		{"unterminated escape string", `SELECT E'oops\'`, false, false},
		{"unterminated block comment", "SELECT /* /* inner */", false, false},
		{"unterminated dollar quote", "SELECT $tag$oops", false, false},
	}
	for _, tc := range fail {
		t.Run("fail/"+tc.name, func(t *testing.T) {
			if err := checkTemplateSQL(tc.sql, tc.ordered, tc.retried); err == nil {
				t.Fatalf("expected error for %q", tc.sql)
			}
		})
	}
}
