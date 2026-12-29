package spec

import (
	"fmt"
	"strings"
)

type tokenKind uint8

const (
	tokIdent tokenKind = iota
	tokQuotedIdent
	tokLParen
	tokRParen
	tokSemi
)

type sqlToken struct {
	kind tokenKind
	text string // uppercased for tokIdent
}

type queryScope struct {
	hasLimit   bool
	hasOrderBy bool
}

var forbiddenAdvisoryLocks = map[string]bool{
	"PG_ADVISORY_LOCK":            true,
	"PG_ADVISORY_LOCK_SHARED":     true,
	"PG_TRY_ADVISORY_LOCK":        true,
	"PG_TRY_ADVISORY_LOCK_SHARED": true,
}

func checkTemplateSQL(src string, ordered bool, retried bool) error {
	toks, err := tokenizeSQL(src)
	if err != nil {
		return err
	}

	stack := []queryScope{{}}
	topLevelOrderBy := false

	checkScope := func(sc queryScope) error {
		if sc.hasLimit && !sc.hasOrderBy {
			return fmt.Errorf("LIMIT without ORDER BY is forbidden")
		}
		return nil
	}

	for i := 0; i < len(toks); i++ {
		tok := toks[i]
		switch tok.kind {
		case tokLParen:
			stack = append(stack, queryScope{})
		case tokRParen:
			if len(stack) > 1 {
				sc := stack[len(stack)-1]
				stack = stack[:len(stack)-1]
				if err := checkScope(sc); err != nil {
					return err
				}
			}
		case tokSemi:
			for len(stack) > 1 {
				sc := stack[len(stack)-1]
				stack = stack[:len(stack)-1]
				if err := checkScope(sc); err != nil {
					return err
				}
			}
			if err := checkScope(stack[0]); err != nil {
				return err
			}
			stack[0] = queryScope{}
		case tokIdent:
			top := &stack[len(stack)-1]
			switch tok.text {
			case "LIMIT":
				top.hasLimit = true
			case "ORDER":
				if i+1 < len(toks) && toks[i+1].kind == tokIdent && toks[i+1].text == "BY" {
					top.hasOrderBy = true
					if len(stack) == 1 {
						topLevelOrderBy = true
					}
				}
			}

			if retried {
				if tok.text == "NOTIFY" {
					return fmt.Errorf("NOTIFY is forbidden inside retried template")
				}
				if tok.text == "ALTER" && i+1 < len(toks) && toks[i+1].kind == tokIdent && toks[i+1].text == "SYSTEM" {
					return fmt.Errorf("ALTER SYSTEM is forbidden inside retried template")
				}
				if tok.text == "CREATE" && i+1 < len(toks) && toks[i+1].kind == tokIdent && toks[i+1].text == "ROLE" {
					return fmt.Errorf("CREATE ROLE is forbidden inside retried template")
				}
				if forbiddenAdvisoryLocks[tok.text] {
					return fmt.Errorf("%s is forbidden inside retried template", strings.ToLower(tok.text))
				}
			}
		}
	}

	for i := len(stack) - 1; i >= 0; i-- {
		if err := checkScope(stack[i]); err != nil {
			return err
		}
	}
	if ordered && !topLevelOrderBy {
		return fmt.Errorf("ordered=true requires a top-level ORDER BY")
	}
	return nil
}

func tokenizeSQL(src string) ([]sqlToken, error) {
	var toks []sqlToken
	n := len(src)

	for i := 0; i < n; {
		ch := src[i]

		// Line comment: -- to newline or EOF.
		if ch == '-' && i+1 < n && src[i+1] == '-' {
			i += 2
			for i < n && src[i] != '\n' {
				i++
			}
			continue
		}

		// Nested block comment: /* ... */.
		if ch == '/' && i+1 < n && src[i+1] == '*' {
			depth := 1
			i += 2
			for i < n && depth > 0 {
				if src[i] == '/' && i+1 < n && src[i+1] == '*' {
					depth++
					i += 2
					continue
				}
				if src[i] == '*' && i+1 < n && src[i+1] == '/' {
					depth--
					i += 2
					continue
				}
				i++
			}
			if depth != 0 {
				return nil, fmt.Errorf("unterminated block comment")
			}
			continue
		}

		// Escape string: E'...' or e'...' when not preceded by an identifier char.
		if (ch == 'E' || ch == 'e') && i+1 < n && src[i+1] == '\'' && (i == 0 || !isIdentChar(src[i-1])) {
			end, err := scanEscapeString(src, i+2)
			if err != nil {
				return nil, err
			}
			i = end
			continue
		}

		// Single-quoted string literal: '...' with '' escapes.
		if ch == '\'' {
			end, err := scanSingleQuotedString(src, i+1)
			if err != nil {
				return nil, err
			}
			i = end
			continue
		}

		// Dollar-quoted string literal: $$...$$ or $tag$...$tag$.
		if ch == '$' {
			if tag, ok := matchDollarTag(src[i:]); ok {
				rest := src[i+len(tag):]
				idx := strings.Index(rest, tag)
				if idx < 0 {
					return nil, fmt.Errorf("unterminated dollar-quoted string %s", tag)
				}
				i += len(tag) + idx + len(tag)
				continue
			}
		}

		// Double-quoted identifier: "..." with "" escapes.
		if ch == '"' {
			end, err := scanDoubleQuotedIdent(src, i+1)
			if err != nil {
				return nil, err
			}
			toks = append(toks, sqlToken{kind: tokQuotedIdent, text: src[i+1 : end-1]})
			i = end
			continue
		}

		switch ch {
		case '(':
			toks = append(toks, sqlToken{kind: tokLParen, text: "("})
			i++
		case ')':
			toks = append(toks, sqlToken{kind: tokRParen, text: ")"})
			i++
		case ';':
			toks = append(toks, sqlToken{kind: tokSemi, text: ";"})
			i++
		default:
			if isIdentStart(ch) {
				start := i
				i++
				for i < n && isIdentChar(src[i]) {
					i++
				}
				toks = append(toks, sqlToken{kind: tokIdent, text: strings.ToUpper(src[start:i])})
			} else {
				i++
			}
		}
	}
	return toks, nil
}

func scanSingleQuotedString(src string, i int) (int, error) {
	n := len(src)
	for i < n {
		if src[i] == '\'' {
			if i+1 < n && src[i+1] == '\'' {
				i += 2
				continue
			}
			return i + 1, nil
		}
		i++
	}
	return 0, fmt.Errorf("unterminated single-quoted string")
}

func scanEscapeString(src string, i int) (int, error) {
	n := len(src)
	for i < n {
		if src[i] == '\\' {
			i += 2
			continue
		}
		if src[i] == '\'' {
			if i+1 < n && src[i+1] == '\'' {
				i += 2
				continue
			}
			return i + 1, nil
		}
		i++
	}
	return 0, fmt.Errorf("unterminated escape string")
}

func scanDoubleQuotedIdent(src string, i int) (int, error) {
	n := len(src)
	for i < n {
		if src[i] == '"' {
			if i+1 < n && src[i+1] == '"' {
				i += 2
				continue
			}
			return i + 1, nil
		}
		i++
	}
	return 0, fmt.Errorf("unterminated quoted identifier")
}

func matchDollarTag(s string) (string, bool) {
	if len(s) < 2 || s[0] != '$' {
		return "", false
	}
	if s[1] == '$' {
		return "$$", true
	}
	if !isIdentStart(s[1]) {
		return "", false
	}
	for i := 2; i < len(s); i++ {
		if s[i] == '$' {
			return s[:i+1], true
		}
		if !isIdentChar(s[i]) {
			return "", false
		}
	}
	return "", false
}

func isIdentStart(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || b == '_'
}

func isIdentChar(b byte) bool {
	return isIdentStart(b) || (b >= '0' && b <= '9')
}
