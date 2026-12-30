package oracle

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"math/big"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
)

type CanonicalValue struct {
	Kind   string `json:"k"`
	Text   string `json:"v,omitempty"`
	Prec   int32  `json:"p,omitempty"`
	Scale  int32  `json:"s,omitempty"`
	IsNull bool   `json:"n,omitempty"`
}

type CanonicalRow []CanonicalValue

type CanonTable struct {
	ColNames    []string       `json:"col_names,omitempty"`
	ColOIDs     []uint32       `json:"col_oids,omitempty"`
	ColTypeMods []int32        `json:"col_type_mods,omitempty"`
	Rows        []CanonicalRow `json:"rows,omitempty"`
}

type SequenceState struct {
	Name        string
	LastValue   int64
	IsCalled    bool
	IncrementBy int64
	Cycle       bool
	MinID       int64
	MaxID       int64
	HasRows     bool
	HasDupes    bool
}

var mvccColumns = map[string]bool{
	"ctid":     true,
	"xmin":     true,
	"xmax":     true,
	"cmin":     true,
	"cmax":     true,
	"tableoid": true,
}

var pgTimestampLayouts = []string{
	time.RFC3339Nano,
	"2006-01-02 15:04:05.999999999Z07:00",
	"2006-01-02 15:04:05.999999999-07:00",
	"2006-01-02 15:04:05.999999999-07",
	"2006-01-02 15:04:05.999999999+00",
	"2006-01-02 15:04:05.999999999",
}

func CanonicalizeValue(v any, oid uint32, typeMod int32) CanonicalValue {
	if v == nil {
		return CanonicalValue{Kind: "null", IsNull: true}
	}

	switch val := v.(type) {
	case bool:
		return CanonicalValue{Kind: "bool", Text: strconv.FormatBool(val)}
	case int:
		return CanonicalValue{Kind: "int", Text: strconv.Itoa(val)}
	case int16:
		return CanonicalValue{Kind: "int", Text: strconv.FormatInt(int64(val), 10)}
	case int32:
		return CanonicalValue{Kind: "int", Text: strconv.FormatInt(int64(val), 10)}
	case int64:
		return CanonicalValue{Kind: "int", Text: strconv.FormatInt(val, 10)}
	case uint32:
		return CanonicalValue{Kind: "int", Text: strconv.FormatUint(uint64(val), 10)}
	case float32:
		return canonicalizeFloat(float64(val), 32)
	case float64:
		return canonicalizeFloat(val, 64)
	case pgtype.Numeric:
		return canonicalizeNumeric(val, typeMod)
	case *pgtype.Numeric:
		if val == nil {
			return CanonicalValue{Kind: "null", IsNull: true}
		}
		return canonicalizeNumeric(*val, typeMod)
	case pgtype.Timestamp:
		if !val.Valid {
			return CanonicalValue{Kind: "null", IsNull: true}
		}
		return CanonicalValue{Kind: "ts", Text: val.Time.UTC().Format(time.RFC3339Nano)}
	case pgtype.Timestamptz:
		if !val.Valid {
			return CanonicalValue{Kind: "null", IsNull: true}
		}
		return CanonicalValue{Kind: "ts", Text: val.Time.UTC().Format(time.RFC3339Nano)}
	case pgtype.Date:
		if !val.Valid {
			return CanonicalValue{Kind: "null", IsNull: true}
		}
		return CanonicalValue{Kind: "date", Text: val.Time.UTC().Format("2006-01-02")}
	case time.Time:
		if oid == pgtype.DateOID {
			return CanonicalValue{Kind: "date", Text: val.UTC().Format("2006-01-02")}
		}
		return CanonicalValue{Kind: "ts", Text: val.UTC().Format(time.RFC3339Nano)}
	case []byte:
		if oid == pgtype.JSONOID || oid == pgtype.JSONBOID {
			return canonicalizeJSON(string(val))
		}
		return CanonicalValue{Kind: "bytea", Text: `\x` + hex.EncodeToString(val)}
	case string:
		return canonicalizeText(val, oid, typeMod)
	default:
		if oid == pgtype.JSONOID || oid == pgtype.JSONBOID {
			if b, err := json.Marshal(val); err == nil {
				return canonicalizeJSON(string(b))
			}
		}
		return CanonicalValue{Kind: "other", Text: fmt.Sprint(val)}
	}
}

func canonicalizeText(s string, oid uint32, typeMod int32) CanonicalValue {
	switch oid {
	case pgtype.BoolOID:
		switch strings.ToLower(s) {
		case "t", "true":
			return CanonicalValue{Kind: "bool", Text: "true"}
		case "f", "false":
			return CanonicalValue{Kind: "bool", Text: "false"}
		}
	case pgtype.Int2OID, pgtype.Int4OID, pgtype.Int8OID, pgtype.OIDOID:
		return CanonicalValue{Kind: "int", Text: s}
	case pgtype.Float4OID:
		if f, err := strconv.ParseFloat(s, 32); err == nil {
			return canonicalizeFloat(f, 32)
		}
		return canonicalizeFloatText(s)
	case pgtype.Float8OID:
		if f, err := strconv.ParseFloat(s, 64); err == nil {
			return canonicalizeFloat(f, 64)
		}
		return canonicalizeFloatText(s)
	case pgtype.NumericOID:
		prec, scale := numericTypeMod(typeMod)
		return CanonicalValue{
			Kind:  "numeric",
			Text:  normalizeDecimalText(s),
			Prec:  prec,
			Scale: scale,
		}
	case pgtype.TimestampOID, pgtype.TimestamptzOID:
		for _, layout := range pgTimestampLayouts {
			if t, err := time.Parse(layout, s); err == nil {
				return CanonicalValue{Kind: "ts", Text: t.UTC().Format(time.RFC3339Nano)}
			}
		}
		return CanonicalValue{Kind: "ts", Text: s}
	case pgtype.DateOID:
		return CanonicalValue{Kind: "date", Text: s}
	case pgtype.ByteaOID:
		if strings.HasPrefix(s, `\x`) || strings.HasPrefix(s, `\X`) {
			return CanonicalValue{Kind: "bytea", Text: `\x` + strings.ToLower(s[2:])}
		}
		return CanonicalValue{Kind: "bytea", Text: s}
	case pgtype.JSONOID, pgtype.JSONBOID:
		return canonicalizeJSON(s)
	}
	return CanonicalValue{Kind: "text", Text: s}
}

func canonicalizeFloat(f float64, bitSize int) CanonicalValue {
	switch {
	case math.IsNaN(f):
		return CanonicalValue{Kind: "float", Text: "NaN"}
	case math.IsInf(f, 1):
		return CanonicalValue{Kind: "float", Text: "+Inf"}
	case math.IsInf(f, -1):
		return CanonicalValue{Kind: "float", Text: "-Inf"}
	case f == 0 && math.Signbit(f):
		return CanonicalValue{Kind: "float", Text: "-0.0"}
	case f == 0:
		return CanonicalValue{Kind: "float", Text: "0.0"}
	default:
		return CanonicalValue{Kind: "float", Text: strconv.FormatFloat(f, 'g', -1, bitSize)}
	}
}

func canonicalizeFloatText(s string) CanonicalValue {
	switch strings.ToLower(s) {
	case "nan":
		return CanonicalValue{Kind: "float", Text: "NaN"}
	case "infinity", "+infinity", "inf", "+inf":
		return CanonicalValue{Kind: "float", Text: "+Inf"}
	case "-infinity", "-inf":
		return CanonicalValue{Kind: "float", Text: "-Inf"}
	default:
		return CanonicalValue{Kind: "float", Text: s}
	}
}

func canonicalizeNumeric(n pgtype.Numeric, typeMod int32) CanonicalValue {
	if !n.Valid {
		return CanonicalValue{Kind: "null", IsNull: true}
	}
	prec, scale := numericTypeMod(typeMod)
	if n.NaN {
		return CanonicalValue{Kind: "numeric", Text: "NaN", Prec: prec, Scale: scale}
	}
	switch n.InfinityModifier {
	case pgtype.Infinity:
		return CanonicalValue{Kind: "numeric", Text: "+Inf", Prec: prec, Scale: scale}
	case pgtype.NegativeInfinity:
		return CanonicalValue{Kind: "numeric", Text: "-Inf", Prec: prec, Scale: scale}
	}
	if n.Int == nil {
		return CanonicalValue{Kind: "numeric", Text: "0", Prec: prec, Scale: scale}
	}
	return CanonicalValue{
		Kind:  "numeric",
		Text:  normalizeDecimalText(formatBigIntExp(n.Int, n.Exp)),
		Prec:  prec,
		Scale: scale,
	}
}

func numericTypeMod(typeMod int32) (int32, int32) {
	if typeMod < 4 {
		return 0, 0
	}
	tm := typeMod - 4
	prec := (tm >> 16) & 0xFFFF
	scale := tm & 0xFFFF
	return prec, scale
}

func formatBigIntExp(v *big.Int, exp int32) string {
	neg := v.Sign() < 0
	digits := new(big.Int).Abs(v).String()
	var out string
	if exp >= 0 {
		out = digits + strings.Repeat("0", int(exp))
	} else {
		fracLen := int(-exp)
		if len(digits) <= fracLen {
			out = "0." + strings.Repeat("0", fracLen-len(digits)) + digits
		} else {
			split := len(digits) - fracLen
			out = digits[:split] + "." + digits[split:]
		}
	}
	if neg {
		return "-" + out
	}
	return out
}

func normalizeDecimalText(s string) string {
	switch strings.ToLower(s) {
	case "nan":
		return "NaN"
	case "infinity", "+infinity", "inf", "+inf":
		return "+Inf"
	case "-infinity", "-inf":
		return "-Inf"
	}
	neg := false
	switch {
	case strings.HasPrefix(s, "-"):
		neg = true
		s = s[1:]
	case strings.HasPrefix(s, "+"):
		s = s[1:]
	}

	intPart, fracPart, hasDot := strings.Cut(s, ".")
	intPart = strings.TrimLeft(intPart, "0")
	if intPart == "" {
		intPart = "0"
	}
	if hasDot {
		fracPart = strings.TrimRight(fracPart, "0")
	}

	if intPart == "0" && fracPart == "" {
		return "0"
	}
	var out string
	if fracPart != "" {
		out = intPart + "." + fracPart
	} else {
		out = intPart
	}
	if neg {
		return "-" + out
	}
	return out
}

func canonicalizeJSON(s string) CanonicalValue {
	var parsed any
	if err := json.Unmarshal([]byte(s), &parsed); err != nil {
		return CanonicalValue{Kind: "json", Text: s}
	}
	b, err := json.Marshal(parsed)
	if err != nil {
		return CanonicalValue{Kind: "json", Text: s}
	}
	return CanonicalValue{Kind: "json", Text: string(b)}
}

func CanonicalizeRows(colNames []string, colOIDs []uint32, colTypeMods []int32, rows [][]any) []CanonicalRow {
	return CanonicalizeTable(colNames, colOIDs, colTypeMods, rows).Rows
}

func CanonicalizeTable(colNames []string, colOIDs []uint32, colTypeMods []int32, rows [][]any) CanonTable {
	keep := make([]int, 0, len(colNames))
	var outNames []string
	var outOIDs []uint32
	var outMods []int32

	for i, name := range colNames {
		if mvccColumns[strings.ToLower(name)] {
			continue
		}
		keep = append(keep, i)
		outNames = append(outNames, name)
		if i < len(colOIDs) {
			outOIDs = append(outOIDs, colOIDs[i])
		} else {
			outOIDs = append(outOIDs, 0)
		}
		if i < len(colTypeMods) {
			outMods = append(outMods, colTypeMods[i])
		} else {
			outMods = append(outMods, -1)
		}
	}

	outRows := make([]CanonicalRow, 0, len(rows))
	for _, row := range rows {
		if len(colNames) == 0 {
			crow := make(CanonicalRow, len(row))
			for i, v := range row {
				var oid uint32
				var mod int32 = -1
				if i < len(colOIDs) {
					oid = colOIDs[i]
				}
				if i < len(colTypeMods) {
					mod = colTypeMods[i]
				}
				crow[i] = CanonicalizeValue(v, oid, mod)
			}
			outRows = append(outRows, crow)
			continue
		}
		crow := make(CanonicalRow, len(keep))
		for outIdx, srcIdx := range keep {
			if srcIdx >= len(row) {
				crow[outIdx] = CanonicalValue{Kind: "null", IsNull: true}
				continue
			}
			crow[outIdx] = CanonicalizeValue(row[srcIdx], outOIDs[outIdx], outMods[outIdx])
		}
		outRows = append(outRows, crow)
	}

	return CanonTable{
		ColNames:    outNames,
		ColOIDs:     outOIDs,
		ColTypeMods: outMods,
		Rows:        outRows,
	}
}

func EqualRows(a, b []CanonicalRow, ordered bool) bool {
	if len(a) != len(b) {
		return false
	}
	if len(a) == 0 {
		return true
	}

	if ordered {
		for i := range a {
			if encodeRow(a[i]) != encodeRow(b[i]) {
				return false
			}
		}
		return true
	}

	counts := make(map[string]int, len(a))
	for _, row := range a {
		counts[encodeRow(row)]++
	}
	for _, row := range b {
		k := encodeRow(row)
		c := counts[k]
		if c == 0 {
			return false
		}
		if c == 1 {
			delete(counts, k)
		} else {
			counts[k] = c - 1
		}
	}
	return len(counts) == 0
}

func encodeRow(row CanonicalRow) string {
	b, _ := json.Marshal(row)
	return string(b)
}

func CheckSequence(s SequenceState) error {
	if s.HasDupes {
		return fmt.Errorf("sequence %q: duplicate id values detected", s.Name)
	}
	if !s.HasRows || s.Cycle {
		return nil
	}
	if s.IncrementBy == 0 {
		return fmt.Errorf("sequence %q: invalid zero increment_by", s.Name)
	}

	next := s.LastValue
	if s.IsCalled {
		if s.IncrementBy > 0 && s.LastValue > math.MaxInt64-s.IncrementBy {
			return nil
		}
		if s.IncrementBy < 0 && s.LastValue < math.MinInt64-s.IncrementBy {
			return nil
		}
		next = s.LastValue + s.IncrementBy
	}

	if s.IncrementBy > 0 && next <= s.MaxID {
		return fmt.Errorf("sequence %q regression: next value %d <= max id %d", s.Name, next, s.MaxID)
	}
	if s.IncrementBy < 0 && next >= s.MinID {
		return fmt.Errorf("sequence %q regression: next value %d >= min id %d", s.Name, next, s.MinID)
	}
	return nil
}
