package spec

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"regexp"
	"strings"

	"github.com/jaideepkathiresan/equivmvcc/internal/sched"
)

const SupportedVersion = 1

var (
	sqlstateRe = regexp.MustCompile(`^[0-9A-Z]{5}$`)
	identRe    = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_$]*$`)
)

type Spec struct {
	Version     int         `json:"version"`
	Name        string      `json:"name"`
	Postgres    PostgresCfg `json:"postgres"`
	SeedSQL     string      `json:"seed_sql"`
	Projection  Projection  `json:"projection"`
	Baseline    Baseline    `json:"baseline"`
	Candidate   Candidate   `json:"candidate"`
	CrashPolicy CrashPolicy `json:"crash_policy"`
	Workload    Workload    `json:"workload"`
}

type PostgresCfg struct {
	Major          int               `json:"major"`
	SharedSettings map[string]string `json:"shared_settings,omitempty"`
}

type Projection struct {
	Tables    []TableProjection `json:"tables"`
	Sequences []string          `json:"sequences,omitempty"`
}

type TableProjection struct {
	LogicalName  string             `json:"logical_name"`
	PreRelation  string             `json:"pre_relation,omitempty"`
	PostRelation string             `json:"post_relation,omitempty"`
	PrimaryKey   []string           `json:"primary_key"`
	Columns      []ColumnProjection `json:"columns"`
}

func (t TableProjection) EffectivePreRelation() string {
	if t.PreRelation != "" {
		return t.PreRelation
	}
	return t.LogicalName
}

func (t TableProjection) EffectivePostRelation() string {
	if t.PostRelation != "" {
		return t.PostRelation
	}
	return t.LogicalName
}

type ColumnProjection struct {
	Name    string `json:"name"`
	Type    string `json:"type"`
	Expr    string `json:"expr,omitempty"`
	PreExpr string `json:"pre_expr,omitempty"`
	IsNew   bool   `json:"is_new,omitempty"`
}

func (c ColumnProjection) EffectiveExpr() string {
	if c.Expr != "" {
		return c.Expr
	}
	return c.Name
}

type Baseline struct {
	Isolation string `json:"isolation"`
	AtomicDDL string `json:"atomic_ddl"`
}

type Candidate struct {
	Steps []MigrationStep `json:"steps"`
}

type MigrationStep struct {
	ID          string   `json:"id"`
	Kind        string   `json:"kind"`
	SQL         string   `json:"sql"`
	TargetTable string   `json:"target_table,omitempty"`
	Idempotent  bool     `json:"idempotent,omitempty"`
	AtomicCut   bool     `json:"atomic_cut,omitempty"`
	Chunks      []string `json:"chunks,omitempty"`
}

type CrashPolicy struct {
	Enabled           bool     `json:"enabled"`
	MaxCrashes        int      `json:"max_crashes"`
	AllowedAfterSteps []string `json:"allowed_after_steps,omitempty"`
	RetryMode         string   `json:"retry_mode,omitempty"`
}

type Workload struct {
	MaxConcurrentTxns int                `json:"max_concurrent_txns"`
	ProtocolMode      sched.ProtocolMode `json:"protocol_mode"`
	Templates         []TxTemplate       `json:"templates"`
}

type TxTemplate struct {
	Name       string         `json:"name"`
	Isolation  string         `json:"isolation,omitempty"`
	SearchPath string         `json:"search_path,omitempty"`
	RetryOn    []string       `json:"retry_on,omitempty"`
	MaxRetries int            `json:"max_retries,omitempty"`
	Statements []StmtTemplate `json:"statements"`
}

type StmtTemplate struct {
	Kind         string      `json:"kind"`
	SQL          string      `json:"sql"`
	Ordered      bool        `json:"ordered,omitempty"`
	Params       []ParamDef  `json:"params,omitempty"`
	ResultSchema []ColumnDef `json:"result_schema,omitempty"`
}

type ParamDef struct {
	Name string `json:"name"`
	Type string `json:"type"`
}

type ColumnDef struct {
	Name string `json:"name"`
	Type string `json:"type"`
}

func Load(path string) (*Spec, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read spec %q: %w", path, err)
	}
	return Parse(bytes.NewReader(data))
}

func Parse(r io.Reader) (*Spec, error) {
	dec := json.NewDecoder(r)
	dec.DisallowUnknownFields()

	var s Spec
	if err := dec.Decode(&s); err != nil {
		return nil, fmt.Errorf("decode spec: %w", err)
	}
	var trailing any
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("decode spec: unexpected trailing content")
	}
	if err := s.Validate(); err != nil {
		return nil, err
	}
	return &s, nil
}

func (s Spec) Validate() error {
	if s.Version != SupportedVersion {
		return fmt.Errorf("unsupported spec version %d (want %d)", s.Version, SupportedVersion)
	}
	if strings.TrimSpace(s.Name) == "" {
		return fmt.Errorf("spec name is required")
	}
	if s.Postgres.Major <= 0 {
		return fmt.Errorf("postgres.major must be positive, got %d", s.Postgres.Major)
	}
	if strings.TrimSpace(s.SeedSQL) == "" {
		return fmt.Errorf("seed_sql is required")
	}

	if err := validateProjection(s.Projection); err != nil {
		return fmt.Errorf("projection: %w", err)
	}

	if !validIsolation(s.Baseline.Isolation) {
		return fmt.Errorf("baseline.isolation %q must be one of read committed, repeatable read, serializable", s.Baseline.Isolation)
	}
	if strings.TrimSpace(s.Baseline.AtomicDDL) == "" {
		return fmt.Errorf("baseline.atomic_ddl is required")
	}

	stepIDs, err := validateCandidate(s.Candidate)
	if err != nil {
		return fmt.Errorf("candidate: %w", err)
	}

	if err := validateCrashPolicy(s.CrashPolicy, stepIDs); err != nil {
		return fmt.Errorf("crash_policy: %w", err)
	}

	if err := validateWorkload(s.Workload); err != nil {
		return fmt.Errorf("workload: %w", err)
	}
	return nil
}

func validateProjection(p Projection) error {
	if len(p.Tables) == 0 {
		return fmt.Errorf("at least one table is required")
	}
	seenTables := make(map[string]bool, len(p.Tables))
	for i, tbl := range p.Tables {
		if strings.TrimSpace(tbl.LogicalName) == "" {
			return fmt.Errorf("tables[%d]: logical_name is required", i)
		}
		if seenTables[tbl.LogicalName] {
			return fmt.Errorf("duplicate logical table %q", tbl.LogicalName)
		}
		seenTables[tbl.LogicalName] = true

		if len(tbl.PrimaryKey) == 0 {
			return fmt.Errorf("table %q: primary_key is required", tbl.LogicalName)
		}
		if len(tbl.Columns) == 0 {
			return fmt.Errorf("table %q: at least one column is required", tbl.LogicalName)
		}

		colSet := make(map[string]bool, len(tbl.Columns))
		for j, col := range tbl.Columns {
			if strings.TrimSpace(col.Name) == "" {
				return fmt.Errorf("table %q columns[%d]: name is required", tbl.LogicalName, j)
			}
			if colSet[col.Name] {
				return fmt.Errorf("table %q: duplicate column %q", tbl.LogicalName, col.Name)
			}
			colSet[col.Name] = true
			if strings.TrimSpace(col.Type) == "" {
				return fmt.Errorf("table %q column %q: type is required", tbl.LogicalName, col.Name)
			}
			if col.IsNew && strings.TrimSpace(col.PreExpr) == "" {
				return fmt.Errorf("table %q column %q: pre_expr is required when is_new is true", tbl.LogicalName, col.Name)
			}
		}

		seenPK := make(map[string]bool, len(tbl.PrimaryKey))
		for _, pk := range tbl.PrimaryKey {
			if strings.TrimSpace(pk) == "" {
				return fmt.Errorf("table %q: empty primary_key column", tbl.LogicalName)
			}
			if seenPK[pk] {
				return fmt.Errorf("table %q: duplicate primary_key column %q", tbl.LogicalName, pk)
			}
			seenPK[pk] = true
			if !colSet[pk] {
				return fmt.Errorf("table %q: primary_key column %q not listed in columns", tbl.LogicalName, pk)
			}
		}
	}

	seenSeq := make(map[string]bool, len(p.Sequences))
	for i, seq := range p.Sequences {
		seq = strings.TrimSpace(seq)
		if seq == "" {
			return fmt.Errorf("sequences[%d]: name is required", i)
		}
		if seenSeq[seq] {
			return fmt.Errorf("duplicate sequence %q", seq)
		}
		seenSeq[seq] = true
	}
	return nil
}

func validateCandidate(c Candidate) (map[string]bool, error) {
	if len(c.Steps) == 0 {
		return nil, fmt.Errorf("at least one migration step is required")
	}
	stepIDs := make(map[string]bool, len(c.Steps))
	for i, st := range c.Steps {
		if strings.TrimSpace(st.ID) == "" {
			return nil, fmt.Errorf("steps[%d]: id is required", i)
		}
		if stepIDs[st.ID] {
			return nil, fmt.Errorf("duplicate step id %q", st.ID)
		}
		stepIDs[st.ID] = true

		switch st.Kind {
		case "expand", "install_trigger", "backfill_chunk", "switchover", "contract":
		default:
			return nil, fmt.Errorf("step %q: invalid kind %q", st.ID, st.Kind)
		}
		if strings.TrimSpace(st.SQL) == "" {
			return nil, fmt.Errorf("step %q: sql is required", st.ID)
		}
		if st.Kind == "backfill_chunk" {
			if len(st.Chunks) == 0 {
				return nil, fmt.Errorf("step %q: backfill_chunk requires non-empty chunks", st.ID)
			}
			for j, ch := range st.Chunks {
				if strings.TrimSpace(ch) == "" {
					return nil, fmt.Errorf("step %q: chunks[%d] is empty", st.ID, j)
				}
			}
		}
	}
	return stepIDs, nil
}

func validateCrashPolicy(cp CrashPolicy, stepIDs map[string]bool) error {
	if cp.MaxCrashes < 0 {
		return fmt.Errorf("max_crashes must be >= 0, got %d", cp.MaxCrashes)
	}
	if cp.RetryMode != "" && !validRetryMode(cp.RetryMode) {
		return fmt.Errorf("invalid retry_mode %q", cp.RetryMode)
	}
	if cp.Enabled {
		if cp.MaxCrashes == 0 {
			return fmt.Errorf("max_crashes must be > 0 when enabled")
		}
		if !validRetryMode(cp.RetryMode) {
			return fmt.Errorf("retry_mode is required when enabled")
		}
	}
	for _, id := range cp.AllowedAfterSteps {
		if !stepIDs[id] {
			return fmt.Errorf("allowed_after_steps references unknown step %q", id)
		}
	}
	return nil
}

func validateWorkload(w Workload) error {
	if w.MaxConcurrentTxns <= 0 {
		return fmt.Errorf("max_concurrent_txns must be positive, got %d", w.MaxConcurrentTxns)
	}
	switch w.ProtocolMode {
	case sched.ProtocolSimple, sched.ProtocolExtendedExec, sched.ProtocolExtendedCached:
	default:
		return fmt.Errorf("protocol_mode %q must be one of simple, extended_exec, extended_cached", w.ProtocolMode)
	}
	if len(w.Templates) == 0 {
		return fmt.Errorf("at least one template is required")
	}

	seenTmpl := make(map[string]bool, len(w.Templates))
	for i, tmpl := range w.Templates {
		if strings.TrimSpace(tmpl.Name) == "" {
			return fmt.Errorf("templates[%d]: name is required", i)
		}
		if seenTmpl[tmpl.Name] {
			return fmt.Errorf("duplicate template name %q", tmpl.Name)
		}
		seenTmpl[tmpl.Name] = true

		if tmpl.Isolation != "" && !validIsolation(tmpl.Isolation) {
			return fmt.Errorf("template %q: invalid isolation %q", tmpl.Name, tmpl.Isolation)
		}
		if tmpl.SearchPath != "" {
			if err := validateSearchPath(tmpl.SearchPath); err != nil {
				return fmt.Errorf("template %q: search_path: %w", tmpl.Name, err)
			}
		}
		if tmpl.MaxRetries < 0 {
			return fmt.Errorf("template %q: max_retries must be >= 0, got %d", tmpl.Name, tmpl.MaxRetries)
		}
		for _, code := range tmpl.RetryOn {
			if !sqlstateRe.MatchString(code) {
				return fmt.Errorf("template %q: invalid SQLSTATE %q in retry_on", tmpl.Name, code)
			}
		}
		if len(tmpl.Statements) == 0 {
			return fmt.Errorf("template %q: at least one statement is required", tmpl.Name)
		}

		retried := len(tmpl.RetryOn) > 0
		for j, stmt := range tmpl.Statements {
			switch stmt.Kind {
			case "read", "write":
			default:
				return fmt.Errorf("template %q stmt[%d]: kind %q must be read or write", tmpl.Name, j, stmt.Kind)
			}
			if strings.TrimSpace(stmt.SQL) == "" {
				return fmt.Errorf("template %q stmt[%d]: sql is required", tmpl.Name, j)
			}
			if err := checkTemplateSQL(stmt.SQL, stmt.Ordered, retried); err != nil {
				return fmt.Errorf("template %q stmt[%d]: %w", tmpl.Name, j, err)
			}
		}
	}
	return nil
}

func validateSearchPath(sp string) error {
	parts := strings.Split(sp, ",")
	if len(parts) == 0 {
		return fmt.Errorf("empty value")
	}
	for _, part := range parts {
		id := strings.TrimSpace(part)
		if !identRe.MatchString(id) {
			return fmt.Errorf("invalid identifier %q", id)
		}
	}
	return nil
}

func validIsolation(iso string) bool {
	switch strings.ToLower(strings.TrimSpace(iso)) {
	case "read committed", "repeatable read", "serializable":
		return true
	default:
		return false
	}
}

func validRetryMode(mode string) bool {
	switch mode {
	case "none", "idempotent_only", "all":
		return true
	default:
		return false
	}
}
