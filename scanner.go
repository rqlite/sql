package sql

import (
	"bytes"
	"io"
	"unicode"
)

type Scanner struct {
	r          io.RuneReader
	buf        bytes.Buffer
	identQuote rune // opening delimiter of the most recently scanned quoted identifier

	ch   rune
	pos  Pos
	full bool
}

func NewScanner(r io.RuneReader) *Scanner {
	return &Scanner{
		r:   r,
		pos: Pos{Offset: -1, Line: 1},
	}
}

func (s *Scanner) Scan() (pos Pos, token Token, lit string) {
	for {
		if ch := s.peek(); ch == -1 {
			return s.pos, EOF, ""
		} else if unicode.IsSpace(ch) {
			s.read()
			continue
		} else if isDigit(ch) || ch == '.' {
			return s.scanNumber()
		} else if ch == 'x' || ch == 'X' {
			return s.scanBlob()
		} else if isAlpha(ch) || ch == '_' {
			return s.scanUnquotedIdent(s.pos, "")
		} else if ch == '"' || ch == '`' {
			return s.scanQuotedIdent()
		} else if ch == '[' {
			return s.scanBracketIdent()
		} else if ch == '\'' {
			return s.scanString()
		} else if ch == '?' || ch == ':' || ch == '@' || ch == '$' {
			return s.scanBind()
		}

		switch ch, pos := s.read(); ch {
		case ';':
			return pos, SEMI, ";"
		case '(':
			return pos, LP, "("
		case ')':
			return pos, RP, ")"
		case ',':
			return pos, COMMA, ","
		case '!':
			if s.peek() == '=' {
				s.read()
				return pos, NE, "!="
			}
			return pos, ILLEGAL, "!"
		case '=':
			if s.peek() == '=' {
				s.read()
				return pos, EQ, "=="
			}
			return pos, EQ, "="
		case '<':
			if s.peek() == '=' {
				s.read()
				return pos, LE, "<="
			} else if s.peek() == '<' {
				s.read()
				return pos, LSHIFT, "<<"
			} else if s.peek() == '>' {
				s.read()
				return pos, NE, "<>"
			}
			return pos, LT, "<"
		case '>':
			if s.peek() == '=' {
				s.read()
				return pos, GE, ">="
			} else if s.peek() == '>' {
				s.read()
				return pos, RSHIFT, ">>"
			}
			return pos, GT, ">"
		case '&':
			return pos, BITAND, "&"
		case '|':
			if s.peek() == '|' {
				s.read()
				return pos, CONCAT, "||"
			}
			return pos, BITOR, "|"
		case '+':
			return pos, PLUS, "+"
		case '-':
			if s.peek() == '>' {
				s.read()
				if s.peek() == '>' {
					s.read()
					return pos, JSON_EXTRACT_SQL, "->>"
				}
				return pos, JSON_EXTRACT_JSON, "->"
			} else if s.peek() == '-' {
				s.read()
				return pos, COMMENT, s.scanSingleLineComment()
			}
			return pos, MINUS, "-"
		case '*':
			return pos, STAR, "*"
		case '/':
			if s.peek() == '*' {
				s.read()
				return pos, COMMENT, s.scanMultiLineComment()
			}
			return pos, SLASH, "/"
		case '%':
			return pos, REM, "%"
		case '~':
			return pos, BITNOT, "~"
		default:
			return pos, ILLEGAL, string(ch)
		}
	}
}

func (s *Scanner) scanUnquotedIdent(pos Pos, prefix string) (Pos, Token, string) {
	assert(isUnquotedIdent(s.peek()))

	s.buf.Reset()
	s.buf.WriteString(prefix)
	for ch, _ := s.read(); isUnquotedIdent(ch); ch, _ = s.read() {
		s.buf.WriteRune(ch)
	}
	s.unread()

	lit := s.buf.String()
	tok := Lookup(lit)
	return pos, tok, lit
}

func (s *Scanner) scanQuotedIdent() (Pos, Token, string) {
	quote, pos := s.read()
	s.identQuote = quote
	assert(quote == '"' || quote == '`')

	// Only the opening delimiter terminates (or, when doubled, escapes) the
	// identifier; the other quote character is an ordinary name character.
	tok := QIDENT
	if quote == '`' {
		tok = BIDENT
	}

	s.buf.Reset()
	for {
		ch, _ := s.read()
		if ch == -1 {
			return pos, ILLEGAL, string(quote) + s.buf.String()
		} else if ch == quote {
			if s.peek() == quote { // escaped quote
				s.read()
				s.buf.WriteRune(quote)
				continue
			}
			return pos, tok, s.buf.String()
		}
		s.buf.WriteRune(ch)
	}
}

// scanBracketIdent scans a [bracketed] identifier, which SQLite accepts for
// compatibility with MS Access and SQL Server. There is no escape sequence;
// the identifier ends at the first closing bracket.
func (s *Scanner) scanBracketIdent() (Pos, Token, string) {
	ch, pos := s.read()
	assert(ch == '[')
	s.identQuote = ch

	s.buf.Reset()
	for {
		ch, _ := s.read()
		if ch == -1 {
			return pos, ILLEGAL, "[" + s.buf.String()
		} else if ch == ']' {
			return pos, QIDENT, s.buf.String()
		}
		s.buf.WriteRune(ch)
	}
}

func (s *Scanner) scanString() (Pos, Token, string) {
	ch, pos := s.read()
	assert(ch == '\'')

	s.buf.Reset()
	for {
		ch, _ := s.read()
		if ch == -1 {
			return pos, ILLEGAL, `'` + s.buf.String()
		} else if ch == '\'' {
			if s.peek() == '\'' { // escaped quote
				s.read()
				s.buf.WriteRune('\'')
				continue
			}
			return pos, STRING, s.buf.String()
		}
		s.buf.WriteRune(ch)
	}
}

func (s *Scanner) scanSingleLineComment() string {
	s.buf.Reset()
	s.buf.WriteString("--")

	for {
		ch, _ := s.read()
		switch ch {
		case -1, '\n':
			return s.buf.String()
		default:
			s.buf.WriteRune(ch)
		}
	}
}

func (s *Scanner) scanMultiLineComment() string {
	s.buf.Reset()
	s.buf.WriteString("/*")
	for {
		ch, _ := s.read()
		if ch == -1 {
			return s.buf.String()
		} else if ch == '*' && s.peek() == '/' {
			s.read()
			s.buf.WriteString("*/")
			return s.buf.String()
		}
		s.buf.WriteRune(ch)
	}
}

func (s *Scanner) scanBind() (Pos, Token, string) {
	start, pos := s.read()

	s.buf.Reset()
	s.buf.WriteRune(start)

	// Question mark starts a numeric bind.
	if start == '?' {
		for isDigit(s.peek()) {
			ch, _ := s.read()
			s.buf.WriteRune(ch)
		}
		return pos, BIND, s.buf.String()
	}

	// All other characters start a named bind, which requires a name.
	assert(start == ':' || start == '@' || start == '$')
	for isUnquotedIdent(s.peek()) {
		ch, _ := s.read()
		s.buf.WriteRune(ch)
	}
	if s.buf.Len() == 1 {
		return pos, ILLEGAL, s.buf.String()
	}

	// A "$" parameter follows TCL variable syntax: the name may contain "::"
	// separators and may end with a parenthesised suffix that contains no
	// whitespace.
	if start == '$' {
		for s.peek() == ':' {
			s.read()
			s.buf.WriteRune(':')
			if s.peek() != ':' {
				// A single ':' cannot belong to this token; sqlite3 rejects
				// the statement too ("$v:x" is two adjacent parameters).
				return pos, ILLEGAL, s.buf.String()
			}
			s.read()
			s.buf.WriteRune(':')
			for isUnquotedIdent(s.peek()) {
				ch, _ := s.read()
				s.buf.WriteRune(ch)
			}
		}
		if s.peek() == '(' {
			for {
				ch, _ := s.read()
				if ch == -1 || unicode.IsSpace(ch) {
					return pos, ILLEGAL, s.buf.String()
				}
				s.buf.WriteRune(ch)
				if ch == ')' {
					break
				}
			}
		}
	}
	return pos, BIND, s.buf.String()
}

func (s *Scanner) scanBlob() (Pos, Token, string) {
	start, pos := s.read()
	assert(start == 'x' || start == 'X')

	// If the next character is not a quote, it's an IDENT.
	if isUnquotedIdent(s.peek()) {
		return s.scanUnquotedIdent(pos, string(start))
	} else if s.peek() != '\'' {
		return pos, IDENT, string(start)
	}
	ch, _ := s.read()
	assert(ch == '\'')

	s.buf.Reset()
	for i := 0; ; i++ {
		ch, _ := s.read()
		if ch == '\'' {
			// Each byte is two hex digits, so an odd count is malformed.
			if s.buf.Len()%2 != 0 {
				return pos, ILLEGAL, string(start) + `'` + s.buf.String() + `'`
			}
			return pos, BLOB, s.buf.String()
		} else if ch == -1 {
			return pos, ILLEGAL, string(start) + `'` + s.buf.String()
		} else if !isHex(ch) {
			return pos, ILLEGAL, string(start) + `'` + s.buf.String() + string(ch)
		}
		s.buf.WriteRune(ch)
	}
}

// scanDigits reads digits and allows one underscore between adjacent digits.
// haveDigit is true when the caller already consumed the first digit.
func (s *Scanner) scanDigits(digit func(rune) bool, haveDigit bool) bool {
	for {
		ch := s.peek()
		if ch == '_' {
			s.read()
			s.buf.WriteRune(ch)
			if !haveDigit || !digit(s.peek()) {
				return false
			}
		} else if digit(ch) {
			s.read()
			s.buf.WriteRune(ch)
			haveDigit = true
		} else {
			return true
		}
	}
}

func (s *Scanner) scanNumber() (Pos, Token, string) {
	ch, pos := s.read()
	s.buf.Reset()
	s.buf.WriteRune(ch)
	tok := INTEGER

	if ch == '0' && (s.peek() == 'x' || s.peek() == 'X') {
		s.read()
		s.buf.WriteRune('x')
		if !isHex(s.peek()) || !s.scanDigits(isHex, false) {
			return pos, ILLEGAL, s.buf.String()
		}
		return pos, INTEGER, s.buf.String()
	}

	if ch == '.' {
		if !isDigit(s.peek()) {
			return pos, DOT, "."
		}
		tok = FLOAT
	} else {
		if !s.scanDigits(isDigit, true) {
			return pos, ILLEGAL, s.buf.String()
		}
		if s.peek() == '.' {
			s.read()
			s.buf.WriteRune('.')
			tok = FLOAT
		}
	}
	if tok == FLOAT && !s.scanDigits(isDigit, false) {
		return pos, ILLEGAL, s.buf.String()
	}

	if ch := s.peek(); ch == 'e' || ch == 'E' {
		s.read()
		s.buf.WriteRune(ch)
		if sign := s.peek(); sign == '+' || sign == '-' {
			s.read()
			s.buf.WriteRune(sign)
		}
		if !isDigit(s.peek()) || !s.scanDigits(isDigit, false) {
			return pos, ILLEGAL, s.buf.String()
		}
		tok = FLOAT
	}
	return pos, tok, s.buf.String()
}

func (s *Scanner) read() (rune, Pos) {
	if s.full {
		s.full = false
		return s.ch, s.pos
	}

	var err error
	s.ch, _, err = s.r.ReadRune()
	if err != nil {
		s.ch = -1
		return s.ch, s.pos
	}

	s.pos.Offset++
	if s.ch == '\n' {
		s.pos.Line++
		s.pos.Column = 0
	} else {
		s.pos.Column++
	}
	return s.ch, s.pos
}

func (s *Scanner) peek() rune {
	if !s.full {
		s.read()
		s.unread()
	}
	return s.ch
}

func (s *Scanner) unread() {
	assert(!s.full)
	s.full = true
}

func isDigit(ch rune) bool {
	return ch >= '0' && ch <= '9'
}

// isAlpha returns true if ch can begin an unquoted identifier. As in SQLite,
// every non-ASCII character counts as a letter.
func isAlpha(ch rune) bool {
	return (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || ch >= 0x80
}

func isHex(ch rune) bool {
	return isDigit(ch) || (ch >= 'a' && ch <= 'f') || (ch >= 'A' && ch <= 'F')
}

// isUnquotedIdent returns true if ch can continue an unquoted identifier. As
// in SQLite this includes '$', although '$' cannot begin one (it starts a
// bind parameter).
func isUnquotedIdent(ch rune) bool {
	return isAlpha(ch) || isDigit(ch) || ch == '_' || ch == '$'
}

// IsInteger returns true if s only contains digits.
func IsInteger(s string) bool {
	for _, ch := range s {
		if !isDigit(ch) {
			return false
		}
	}
	return s != ""
}
