package oracle

import (
	"math"
	"math/big"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
)

func TestNullDistinctFromEmptyString(t *testing.T) {
	nullVal := CanonicalizeValue(nil, pgtype.TextOID, -1)
	emptyVal := CanonicalizeValue("", pgtype.TextOID, -1)
	if nullVal == emptyVal {
		t.Fatalf("null and empty string must differ: %+v vs %+v", nullVal, emptyVal)
	}
	if !nullVal.IsNull || emptyVal.IsNull {
		t.Fatalf("unexpected null flags: null=%+v empty=%+v", nullVal, emptyVal)
	}
}

func TestFloatSpecialValues(t *testing.T) {
	negZero := math.Copysign(0, -1)
	cases := []struct {
		name string
		val  any
		oid  uint32
		want string
	}{
		{"float64 -0.0", negZero, pgtype.Float8OID, "-0.0"},
		{"float64 +0.0", 0.0, pgtype.Float8OID, "0.0"},
		{"float64 NaN", math.NaN(), pgtype.Float8OID, "NaN"},
		{"float64 +Inf", math.Inf(1), pgtype.Float8OID, "+Inf"},
		{"float64 -Inf", math.Inf(-1), pgtype.Float8OID, "-Inf"},
		{"text -0.0", "-0", pgtype.Float8OID, "-0.0"},
		{"text 0.0", "0", pgtype.Float8OID, "0.0"},
		{"text NaN", "NaN", pgtype.Float8OID, "NaN"},
		{"text +Infinity", "Infinity", pgtype.Float8OID, "+Inf"},
		{"text -Infinity", "-Infinity", pgtype.Float8OID, "-Inf"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := CanonicalizeValue(tc.val, tc.oid, -1)
			if got.Kind != "float" || got.Text != tc.want {
				t.Fatalf("got %+v, want float %q", got, tc.want)
			}
		})
	}
}

func TestNumericPrecisionAndScale(t *testing.T) {
	// Postgres encodes numeric(p,s) typmod as ((p << 16) | s) + 4.
	tm10_2 := int32((10<<16)|2) + 4
	tm10_4 := int32((10<<16)|4) + 4

	a := CanonicalizeValue("12.50", pgtype.NumericOID, tm10_2)
	b := CanonicalizeValue(pgtype.Numeric{Int: big.NewInt(1250), Exp: -2, Valid: true}, pgtype.NumericOID, tm10_2)
	c := CanonicalizeValue("12.5000", pgtype.NumericOID, tm10_4)
	if a != b {
		t.Fatalf("identical prec/scale should match: %+v vs %+v", a, b)
	}
	if a == c {
		t.Fatalf("different prec/scale must stay distinct: %+v vs %+v", a, c)
	}

	nanVal := CanonicalizeValue(pgtype.Numeric{NaN: true, Valid: true}, pgtype.NumericOID, -1)
	if nanVal.Text != "NaN" {
		t.Fatalf("expected NaN numeric, got %+v", nanVal)
	}
	posInf := CanonicalizeValue(pgtype.Numeric{InfinityModifier: pgtype.Infinity, Valid: true}, pgtype.NumericOID, -1)
	if posInf.Text != "+Inf" {
		t.Fatalf("expected +Inf numeric, got %+v", posInf)
	}
	negInf := CanonicalizeValue(pgtype.Numeric{InfinityModifier: pgtype.NegativeInfinity, Valid: true}, pgtype.NumericOID, -1)
	if negInf.Text != "-Inf" {
		t.Fatalf("expected -Inf numeric, got %+v", negInf)
	}
}

func TestTimestampUTCAndSimpleTextParity(t *testing.T) {
	loc := time.FixedZone("UTC+2", 2*3600)
	ts := time.Date(2026, 12, 21, 14, 30, 5, 123000000, loc)
	typed := CanonicalizeValue(ts, pgtype.TimestamptzOID, -1)
	text := CanonicalizeValue("2026-12-21 12:30:05.123+00", pgtype.TimestamptzOID, -1)
	if typed != text {
		t.Fatalf("typed and text timestamps differ: %+v vs %+v", typed, text)
	}
	if typed.Text != "2026-12-21T12:30:05.123Z" {
		t.Fatalf("unexpected UTC format: %s", typed.Text)
	}
}

func TestBoolByteaJSONParity(t *testing.T) {
	if CanonicalizeValue("t", pgtype.BoolOID, -1) != CanonicalizeValue(true, pgtype.BoolOID, -1) {
		t.Fatal("bool text 't' should match true")
	}
	if CanonicalizeValue("f", pgtype.BoolOID, -1) != CanonicalizeValue(false, pgtype.BoolOID, -1) {
		t.Fatal("bool text 'f' should match false")
	}
	if CanonicalizeValue(`\xDEADBEEF`, pgtype.ByteaOID, -1) != CanonicalizeValue([]byte{0xde, 0xad, 0xbe, 0xef}, pgtype.ByteaOID, -1) {
		t.Fatal("bytea text and bytes should match")
	}
	if CanonicalizeValue(`{"b":2,"a":1}`, pgtype.JSONBOID, -1) != CanonicalizeValue(`{"a": 1, "b": 2}`, pgtype.JSONBOID, -1) {
		t.Fatal("equivalent json objects should canonicalize equally")
	}
}

func TestCanonicalizeRowsStripsMVCCAndEqualRows(t *testing.T) {
	cols := []string{"ctid", "id", "xmin", "name", "xmax", "cmin", "cmax", "tableoid"}
	oids := []uint32{0, pgtype.Int8OID, 0, pgtype.TextOID, 0, 0, 0, 0}
	mods := []int32{-1, -1, -1, -1, -1, -1, -1, -1}

	rowsA := [][]any{
		{"(0,1)", int64(1), "100", "alice", "0", "0", "0", "16384"},
		{"(0,2)", int64(2), "101", "bob", "0", "0", "0", "16384"},
	}
	rowsB := [][]any{
		{"(1,5)", "2", "200", "bob", "0", "0", "0", "99999"},
		{"(1,6)", "1", "201", "alice", "0", "0", "0", "99999"},
	}

	tblA := CanonicalizeTable(cols, oids, mods, rowsA)
	tblB := CanonicalizeTable(cols, oids, mods, rowsB)

	if len(tblA.ColNames) != 2 || tblA.ColNames[0] != "id" || tblA.ColNames[1] != "name" {
		t.Fatalf("unexpected surviving columns: %v", tblA.ColNames)
	}
	if !EqualRows(tblA.Rows, tblB.Rows, false) {
		t.Fatalf("expected unordered equality:\nA=%+v\nB=%+v", tblA.Rows, tblB.Rows)
	}
	if EqualRows(tblA.Rows, tblB.Rows, true) {
		t.Fatal("expected ordered inequality")
	}
	if !EqualRows(nil, []CanonicalRow{}, false) {
		t.Fatal("nil and empty row slices must be equal")
	}
}

func TestCheckSequence(t *testing.T) {
	tests := []struct {
		name    string
		state   SequenceState
		wantErr bool
	}{
		{
			name:    "valid incrementing called",
			state:   SequenceState{Name: "s", LastValue: 10, IsCalled: true, IncrementBy: 1, MaxID: 10, HasRows: true},
			wantErr: false,
		},
		{
			name:    "regression incrementing called",
			state:   SequenceState{Name: "s", LastValue: 9, IsCalled: true, IncrementBy: 1, MaxID: 10, HasRows: true},
			wantErr: true,
		},
		{
			name:    "unused sequence at valid start",
			state:   SequenceState{Name: "s", LastValue: 11, IsCalled: false, IncrementBy: 1, MaxID: 10, HasRows: true},
			wantErr: false,
		},
		{
			name:    "unused sequence regression",
			state:   SequenceState{Name: "s", LastValue: 10, IsCalled: false, IncrementBy: 1, MaxID: 10, HasRows: true},
			wantErr: true,
		},
		{
			name:    "decrementing valid",
			state:   SequenceState{Name: "s", LastValue: 5, IsCalled: true, IncrementBy: -1, MinID: 5, HasRows: true},
			wantErr: false,
		},
		{
			name:    "decrementing regression",
			state:   SequenceState{Name: "s", LastValue: 6, IsCalled: true, IncrementBy: -1, MinID: 5, HasRows: true},
			wantErr: true,
		},
		{
			name:    "cycle skips monotonicity",
			state:   SequenceState{Name: "s", LastValue: 1, IsCalled: true, IncrementBy: 1, Cycle: true, MaxID: 100, HasRows: true},
			wantErr: false,
		},
		{
			name:    "cycle still rejects dupes",
			state:   SequenceState{Name: "s", Cycle: true, HasRows: true, HasDupes: true},
			wantErr: true,
		},
		{
			name:    "empty table passes",
			state:   SequenceState{Name: "s", LastValue: 1, IsCalled: false, IncrementBy: 1, HasRows: false},
			wantErr: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := CheckSequence(tc.state)
			if (err != nil) != tc.wantErr {
				t.Fatalf("CheckSequence() err = %v, wantErr %v", err, tc.wantErr)
			}
		})
	}
}
