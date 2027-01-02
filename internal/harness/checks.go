package harness

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"

	"github.com/jaideepkathiresan/equivmvcc/internal/oracle"
	"github.com/jaideepkathiresan/equivmvcc/internal/spec"
)

const notValidConstraintsBySchemaSQL = `
SELECT n.nspname, c.relname, con.conname
FROM pg_constraint con
JOIN pg_class c ON c.oid = con.conrelid
JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE NOT con.convalidated
  AND con.contype IN ('c', 'f')
  AND con.conrelid <> 0
  AND n.nspname = ANY($1)
ORDER BY n.nspname, c.relname, con.conname
`

const notValidConstraintsUserSchemasSQL = `
SELECT n.nspname, c.relname, con.conname
FROM pg_constraint con
JOIN pg_class c ON c.oid = con.conrelid
JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE NOT con.convalidated
  AND con.contype IN ('c', 'f')
  AND con.conrelid <> 0
  AND n.nspname NOT IN ('pg_catalog', 'information_schema')
  AND n.nspname NOT LIKE 'pg_toast%'
ORDER BY n.nspname, c.relname, con.conname
`

const ownedSequencesBySchemaSQL = `
SELECT
	sn.nspname,
	sc.relname,
	tn.nspname,
	tc.relname,
	a.attname,
	ps.increment_by,
	ps.cycle
FROM pg_depend d
JOIN pg_class sc ON sc.oid = d.objid AND sc.relkind = 'S'
JOIN pg_namespace sn ON sn.oid = sc.relnamespace
JOIN pg_class tc ON tc.oid = d.refobjid
JOIN pg_namespace tn ON tn.oid = tc.relnamespace
JOIN pg_attribute a ON a.attrelid = tc.oid AND a.attnum = d.refobjsubid
JOIN pg_sequences ps ON ps.schemaname = sn.nspname AND ps.sequencename = sc.relname
WHERE d.classid = 'pg_class'::regclass
  AND d.refclassid = 'pg_class'::regclass
  AND d.deptype IN ('a', 'i')
  AND NOT a.attisdropped
  AND tn.nspname = ANY($1)
ORDER BY sn.nspname, sc.relname
`

const ownedSequencesUserSchemasSQL = `
SELECT
	sn.nspname,
	sc.relname,
	tn.nspname,
	tc.relname,
	a.attname,
	ps.increment_by,
	ps.cycle
FROM pg_depend d
JOIN pg_class sc ON sc.oid = d.objid AND sc.relkind = 'S'
JOIN pg_namespace sn ON sn.oid = sc.relnamespace
JOIN pg_class tc ON tc.oid = d.refobjid
JOIN pg_namespace tn ON tn.oid = tc.relnamespace
JOIN pg_attribute a ON a.attrelid = tc.oid AND a.attnum = d.refobjsubid
JOIN pg_sequences ps ON ps.schemaname = sn.nspname AND ps.sequencename = sc.relname
WHERE d.classid = 'pg_class'::regclass
  AND d.refclassid = 'pg_class'::regclass
  AND d.deptype IN ('a', 'i')
  AND NOT a.attisdropped
  AND tn.nspname NOT IN ('pg_catalog', 'information_schema')
  AND tn.nspname NOT LIKE 'pg_toast%'
ORDER BY sn.nspname, sc.relname
`

func CheckNotValidConstraints(ctx context.Context, conn *pgx.Conn, schemas []string) ([]string, error) {
	var rows pgx.Rows
	var err error
	if len(schemas) > 0 {
		rows, err = conn.Query(ctx, notValidConstraintsBySchemaSQL, schemas)
	} else {
		rows, err = conn.Query(ctx, notValidConstraintsUserSchemasSQL)
	}
	if err != nil {
		return nil, fmt.Errorf("query NOT VALID constraints: %w", err)
	}
	defer rows.Close()

	var found []string
	for rows.Next() {
		var schema, table, conname string
		if err := rows.Scan(&schema, &table, &conname); err != nil {
			return nil, fmt.Errorf("scan NOT VALID constraint: %w", err)
		}
		found = append(found, fmt.Sprintf("%s.%s.%s", schema, table, conname))
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate NOT VALID constraints: %w", err)
	}
	return found, nil
}

type ownedSeq struct {
	seqSchema   string
	seqName     string
	tblSchema   string
	tblName     string
	colName     string
	incrementBy int64
	cycle       bool
}

func CheckSequences(ctx context.Context, conn *pgx.Conn, schemas []string) ([]string, error) {
	var rows pgx.Rows
	var err error
	if len(schemas) > 0 {
		rows, err = conn.Query(ctx, ownedSequencesBySchemaSQL, schemas)
	} else {
		rows, err = conn.Query(ctx, ownedSequencesUserSchemasSQL)
	}
	if err != nil {
		return nil, fmt.Errorf("query owned sequences: %w", err)
	}

	var seqs []ownedSeq
	for rows.Next() {
		var osq ownedSeq
		if err := rows.Scan(
			&osq.seqSchema,
			&osq.seqName,
			&osq.tblSchema,
			&osq.tblName,
			&osq.colName,
			&osq.incrementBy,
			&osq.cycle,
		); err != nil {
			rows.Close()
			return nil, fmt.Errorf("scan owned sequence: %w", err)
		}
		seqs = append(seqs, osq)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, fmt.Errorf("iterate owned sequences: %w", err)
	}
	rows.Close()

	var warnings []string
	for _, osq := range seqs {
		seqIdent := pgx.Identifier{osq.seqSchema, osq.seqName}.Sanitize()
		var lastValue int64
		var isCalled bool
		if err := conn.QueryRow(ctx, "SELECT last_value, is_called FROM "+seqIdent).Scan(&lastValue, &isCalled); err != nil {
			return warnings, fmt.Errorf("read sequence %s.%s: %w", osq.seqSchema, osq.seqName, err)
		}

		tblIdent := pgx.Identifier{osq.tblSchema, osq.tblName}.Sanitize()
		colIdent := pgx.Identifier{osq.colName}.Sanitize()
		statsSQL := fmt.Sprintf(
			"SELECT count(*), count(DISTINCT %s), min(%s), max(%s) FROM %s WHERE %s IS NOT NULL",
			colIdent, colIdent, colIdent, tblIdent, colIdent,
		)
		var total, distinct int64
		var minID, maxID *int64
		if err := conn.QueryRow(ctx, statsSQL).Scan(&total, &distinct, &minID, &maxID); err != nil {
			return warnings, fmt.Errorf("scan column bounds %s.%s.%s: %w", osq.tblSchema, osq.tblName, osq.colName, err)
		}

		state := oracle.SequenceState{
			Name:        fmt.Sprintf("%s.%s", osq.seqSchema, osq.seqName),
			LastValue:   lastValue,
			IsCalled:    isCalled,
			IncrementBy: osq.incrementBy,
			Cycle:       osq.cycle,
			HasRows:     total > 0 && minID != nil && maxID != nil,
			HasDupes:    total > 0 && distinct != total,
		}
		if minID != nil {
			state.MinID = *minID
		}
		if maxID != nil {
			state.MaxID = *maxID
		}

		if state.Cycle {
			warnings = append(warnings, fmt.Sprintf("sequence %s has CYCLE enabled; skipping monotonicity check", state.Name))
		}
		if err := oracle.CheckSequence(state); err != nil {
			return warnings, err
		}
	}
	return warnings, nil
}

func DumpLogicalState(ctx context.Context, conn *pgx.Conn, proj spec.Projection, preDDL bool) (map[string]oracle.CanonTable, error) {
	out := make(map[string]oracle.CanonTable, len(proj.Tables))
	for _, tbl := range proj.Tables {
		rel := tbl.EffectivePostRelation()
		if preDDL {
			rel = tbl.EffectivePreRelation()
		}
		cols := make([]string, len(tbl.Columns))
		for i, col := range tbl.Columns {
			expr := col.EffectiveExpr()
			if preDDL && col.IsNew {
				expr = col.PreExpr
			}
			cols[i] = fmt.Sprintf("%s AS %s", expr, pgx.Identifier{col.Name}.Sanitize())
		}
		query := fmt.Sprintf("SELECT %s FROM %s", strings.Join(cols, ", "), quoteRelation(rel))

		rows, err := conn.Query(ctx, query)
		if err != nil {
			return nil, fmt.Errorf("dump logical table %q (%s): %w", tbl.LogicalName, query, err)
		}
		fds := rows.FieldDescriptions()
		colNames := make([]string, len(fds))
		colOIDs := make([]uint32, len(fds))
		colTypeMods := make([]int32, len(fds))
		for i, fd := range fds {
			colNames[i] = fd.Name
			colOIDs[i] = fd.DataTypeOID
			colTypeMods[i] = fd.TypeModifier
		}

		var rawRows [][]any
		for rows.Next() {
			vals, vErr := rows.Values()
			if vErr != nil {
				rows.Close()
				return nil, fmt.Errorf("read row for %q: %w", tbl.LogicalName, vErr)
			}
			rowCopy := make([]any, len(vals))
			copy(rowCopy, vals)
			rawRows = append(rawRows, rowCopy)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return nil, fmt.Errorf("iterate rows for %q: %w", tbl.LogicalName, err)
		}
		rows.Close()

		out[tbl.LogicalName] = oracle.CanonicalizeTable(colNames, colOIDs, colTypeMods, rawRows)
	}
	return out, nil
}

func projectionSchemas(proj spec.Projection) []string {
	seen := make(map[string]bool)
	var schemas []string
	add := func(rel string) {
		schema := "public"
		if s, _, ok := strings.Cut(strings.TrimSpace(rel), "."); ok && s != "" {
			schema = strings.Trim(s, `"`)
		}
		if !seen[schema] {
			seen[schema] = true
			schemas = append(schemas, schema)
		}
	}
	for _, tbl := range proj.Tables {
		add(tbl.EffectivePreRelation())
		add(tbl.EffectivePostRelation())
	}
	slices.Sort(schemas)
	return schemas
}

func quoteRelation(rel string) string {
	parts := strings.Split(strings.TrimSpace(rel), ".")
	for i, p := range parts {
		parts[i] = pgx.Identifier{strings.Trim(p, `"`)}.Sanitize()
	}
	return strings.Join(parts, ".")
}
