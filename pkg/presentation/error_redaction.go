package presentation

import (
	"regexp"
	"strings"
	"unicode"

	"github.com/block/schemabot/pkg/engine"
)

// MaxErrorLen bounds an untrusted error a surface renders, so a pathological
// engine error cannot flood it. Genuine engine errors, such as a Spirit
// preflight check reason, are a few hundred characters and render intact;
// anything longer is clamped with a truncation marker.
const MaxErrorLen = 500

// MaxBlockedCauseLen bounds one cause of a refused change. A cause is the
// engine's own sentence, but it lists the catalog objects in the way and
// ends in the remedy, so it runs longer than an error and is bounded
// further out: a list of a few schema-qualified names must not push the
// remedy past the cut.
const MaxBlockedCauseLen = 1000

// InlineBlockedCause is one cause of a refused change made safe for a
// single line: InlineError at MaxBlockedCauseLen.
func InlineBlockedCause(cause string) string {
	return strings.Join(strings.Fields(RedactError(cause, MaxBlockedCauseLen)), " ")
}

// InlineBlockedCauses decodes a blocked verdict's reason into its causes,
// each with its headline and steps made safe for a single line by
// InlineBlockedCause. A cause whose headline is empty once sanitized is
// left out with its steps, so no surface renders a step under nothing.
func InlineBlockedCauses(reason string) []engine.BlockedCause {
	var causes []engine.BlockedCause
	for _, cause := range engine.BlockedCauses(reason) {
		decoded := engine.DecodeBlockedCause(cause)
		inline := engine.BlockedCause{Headline: InlineBlockedCause(decoded.Headline)}
		if inline.Headline == "" {
			continue
		}
		for _, step := range decoded.Steps {
			if step = InlineBlockedCause(step); step != "" {
				inline.Steps = append(inline.Steps, step)
			}
		}
		causes = append(causes, inline)
	}
	return causes
}

// InlineError is an untrusted error made safe for a single line: RedactError
// at MaxErrorLen plus collapsing whitespace runs, including line breaks. It is
// also the reason every surface groups failed members by, so the CLI and the
// PR comment put the same members together however their errors differ in
// redacted detail such as a host.
func InlineError(msg string) string {
	return strings.Join(strings.Fields(RedactError(msg, MaxErrorLen)), " ")
}

var (
	// dsnFragmentRe matches Go MySQL driver DSN fragments such as
	// user:pass@tcp(host:3306)/db, which leak credentials and endpoints.
	dsnFragmentRe = regexp.MustCompile(`\S*@tcp\([^)]*\)\S*`)
	// absolutePathRe deliberately matches only absolute paths with at least
	// two components. Relative paths and Go import paths remain useful in
	// errors and do not reveal host filesystem layout.
	absolutePathRe = regexp.MustCompile("(^|[[:space:]\\(\\\"'`=,:\\[])/[A-Za-z0-9._~+-]+(?:/[A-Za-z0-9._~+-]+)+")
	// lookupHostRe matches the hostname in net.DNSError text. The "on"
	// alternative is anchored on the resolver endpoint that follows the
	// hostname — an IP or host:port, which later passes redact — so prose
	// uses of "lookup … on …" are never matched.
	lookupHostRe = regexp.MustCompile(`\b(lookup[[:space:]]+)[A-Za-z0-9][A-Za-z0-9.-]*([[:space:]]+on[[:space:]]+(?:\d{1,3}(?:\.\d{1,3}){3}|[A-Za-z0-9][A-Za-z0-9.-]*):[0-9]{1,5}\b|:[[:space:]]+no such host)`)
	// libpqPasswordRe matches a password value in keyword/value connection
	// fragments. Unlike the other parameters, the value is bounded only by
	// whitespace (and a backtick, so backtick-quoted connection fragments
	// stay balanced): a secret may legally contain the delimiters the
	// parameter pattern stops at, and a credential must be over-redacted
	// rather than leave part of the secret behind.
	libpqPasswordRe = regexp.MustCompile("\\bpassword=[^[:space:]`]*")
	// libpqParameterRe matches identifying values in keyword/value connection
	// fragments while preserving the parameter name for diagnostic context.
	libpqParameterRe = regexp.MustCompile("\\b(user|database|dbname|host)=([^[:space:],;:`]+)(?::[0-9]+)?")
	// mysqlUserHostRe matches the MySQL account form 'user'@'host', which
	// names both a role and its origin host; the quoting is distinctive
	// enough to redact wherever it appears.
	mysqlUserHostRe = regexp.MustCompile(`'[^']*'@'[^']*'`)
	// mysqlErrorLineRe scopes quoted-identity redaction to MySQL server
	// error lines, mirroring the SQLSTATE scoping on the PostgreSQL side so
	// ordinary application errors can still quote a database name.
	mysqlErrorLineRe = regexp.MustCompile(`[^\n]*\bError [0-9]+ \([0-9A-Z]{5}\)[^\n]*`)
	mysqlIdentityRe  = regexp.MustCompile(`\b(database|user)[[:space:]]+'[^']*'`)
	// urlUserinfoRe matches credentials between a URL scheme and endpoint.
	urlUserinfoRe = regexp.MustCompile(`\b([A-Za-z][A-Za-z0-9+.-]*://)[^/@[:space:]]+@`)
	// postgresSQLSTATELineRe scopes quoted identity redaction to PostgreSQL
	// server errors, so ordinary application errors can still name a database.
	postgresSQLSTATELineRe = regexp.MustCompile(`[^\n]*\(SQLSTATE[[:space:]]+[0-9A-Z]{5}\)`)
	postgresIdentityRe     = regexp.MustCompile(`\b(user|database|dbname|host)[[:space:]]+"[^"]*"`)
	// hostPortRe matches hostnames carrying an explicit port: dotted names
	// such as db.internal.example.com:3306 and single-label service names
	// such as mysql-primary:3306, which are common in dial errors. Requiring
	// the port avoids matching schema-qualified identifiers like db.table;
	// the single-label form additionally requires a leading letter and a
	// multi-digit port so line:column references and similar numeric pairs
	// are not redacted.
	hostPortRe = regexp.MustCompile(`\b(?:(?:[A-Za-z0-9][A-Za-z0-9-]*\.)+[A-Za-z0-9][A-Za-z0-9-]*:\d{1,5}|[A-Za-z][A-Za-z0-9-]*:\d{2,5})\b`)
	// contextualHostnameRe matches any dotted hostname after connection words,
	// where the surrounding text disambiguates it from a Go symbol or prose.
	contextualHostnameRe = regexp.MustCompile(`\b((?:connect(?:ion)? to|dial(?: tcp)?)[[:space:]]+)(?:[A-Za-z0-9][A-Za-z0-9-]*\.)+[A-Za-z0-9][A-Za-z0-9-]*\b`)
	// infrastructureHostnameRe matches port-less names carrying suffixes used
	// by private DNS and managed database endpoints. Restricting the suffixes
	// avoids treating ordinary dotted words and Go symbols as hostnames.
	infrastructureHostnameRe = regexp.MustCompile(`\b(?:[A-Za-z0-9][A-Za-z0-9-]*\.)+(?:internal|rds\.amazonaws\.com)\b`)
	// ipEndpointRe matches IPv4 addresses with an optional port.
	ipEndpointRe = regexp.MustCompile(`\b\d{1,3}(?:\.\d{1,3}){3}(?::\d+)?\b`)
	// ansiEscapeRe matches ANSI terminal escape sequences (colors, cursor
	// movement) that some tools embed in their error output.
	ansiEscapeRe = regexp.MustCompile(`\x1b\[[0-9;]*[A-Za-z]`)
)

// grpcStatusPrefixRe matches the "rpc error: code = X desc = " text a gRPC
// status adds to an error from a remote data plane. The code is transport
// detail for operators, not something a PR author acts on, and the message
// after it is the engine's own.
var grpcStatusPrefixRe = regexp.MustCompile(`rpc error: code = [A-Za-z]+ desc = `)

// RedactError makes an untrusted engine or task error safe to show on any
// operator surface: it normalizes line endings, strips control and format
// characters (including bidi overrides usable for visual spoofing), drops gRPC
// status prefixes, redacts row values the error quotes and connection details
// that leak credentials, identifiers, or internal infrastructure, trims
// surrounding whitespace, and clamps the length to limit runes. The raw error remains available
// server-side in the apply logs, so nothing is lost for triage.
func RedactError(msg string, limit int) string {
	msg = strings.ReplaceAll(msg, "\r\n", "\n")
	msg = strings.ReplaceAll(msg, "\r", "\n")
	msg = StripControlText(msg)
	msg = grpcStatusPrefixRe.ReplaceAllString(msg, "")
	msg = RedactRowValues(msg)
	msg = RedactConnectionDetails(msg)
	msg = strings.TrimSpace(msg)
	if runes := []rune(msg); len(runes) > limit {
		msg = TrimPartialRedactionMarker(string(runes[:limit-1])) + "…"
	}
	return msg
}

// RedactionMarker is the placeholder every redaction pass substitutes for
// sensitive text.
const RedactionMarker = "[endpoint redacted]"

// RowValueMarker is the placeholder RedactRowValues substitutes for a row
// value an error or log line quotes.
const RowValueMarker = "[value redacted]"

// TrimPartialRedactionMarker removes an incomplete redaction marker left
// dangling at the end of a clamped message, so truncation can never turn a
// redaction back into text that looks like a partially leaked value.
func TrimPartialRedactionMarker(msg string) string {
	i := strings.LastIndexByte(msg, '[')
	if i < 0 {
		return msg
	}
	tail := msg[i:]
	for _, marker := range []string{RedactionMarker, RowValueMarker} {
		if len(tail) < len(marker) && strings.HasPrefix(marker, tail) {
			return msg[:i]
		}
	}
	return msg
}

// sqlLiteral matches one SQL literal as an engine writes a row value into a
// condition: a quoted string, a string or hex literal behind a character set
// introducer such as _binary, a bare hex literal, or a number. A quoted
// string with no closing quote runs to the end of the text, so a value cut
// off by truncation is still redacted.
const sqlLiteral = `"(?:[^"\\]|\\[\s\S])*(?:"|\\?\z)` +
	`|'(?:[^'\\]|\\[\s\S])*(?:'|\\?\z)` +
	`|_[A-Za-z0-9]+[[:space:]]*(?:0x[0-9A-Fa-f]*|[xX]'[0-9A-Fa-f]*'?|'(?:[^'\\]|\\[\s\S])*(?:'|\\?\z))` +
	`|0x[0-9A-Fa-f]+` +
	`|[-+]?[0-9]+(?:\.[0-9]+)?(?:[eE][-+]?[0-9]+)?`

var (
	// keyComparisonRe matches a backtick-quoted column compared with a
	// literal, the form an engine uses to name a key range it was working on
	// (`id` >= 1000, `email` < "a@example.com"). The literal is a row's key.
	keyComparisonRe = regexp.MustCompile("(`(?:[^`]|``)+`[[:space:]]*(?:<=>|>=|<=|<>|!=|=|>|<)[[:space:]]*)(?:" + sqlLiteral + ")")
	// integerChunkRe matches an integer key range written as an interval,
	// chunk [lower, upper], the form a PostgreSQL engine names a chunk by.
	// The bounds are row keys, so the whole interval is replaced, including
	// one that truncation cut short.
	integerChunkRe = regexp.MustCompile(`(\bchunks? )\[[-+]?[0-9]+(?:, ?[-+]?[0-9]*)?\]?`)
	// integerKeyMentionRe matches the single row key a PostgreSQL engine
	// names beside a chunk: the boundary it cut a chunk from or found NULL,
	// or the lowest key still pending after its retries.
	integerKeyMentionRe = regexp.MustCompile(`(\bchunk boundary on [^\s:]+ from |\bpending keys after [0-9]+ attempts, the lowest )[-+]?[0-9]+`)
)

// quotedValue describes an error shape that quotes a row value between fixed
// text: open ends where the value starts, and the value ends where one of
// closers begins. The value is untrusted, so it can contain the closing text
// itself, a newline, or nothing that closes it at all when truncation cut the
// message short. redactQuotedValue therefore ends the value at the closer
// that ends last in the rest of the text, and when none is left it redacts to
// the end. Both choices can hide more of the sentence than the value, never
// less: a later sentence on the same line, a SQLSTATE after the value, or the
// key name of an earlier error when two errors share a line. That loss is the
// price of never showing a value whose text imitates a closer, so do not
// narrow the search to the first closer.
type quotedValue struct {
	open *regexp.Regexp
	// closers are the texts that can end the value. The match that ends
	// last in the rest of the text wins; between two that end at the same
	// place, the one that starts first wins, so a closer that carries more
	// of the sentence (a column name) is kept.
	closers []*regexp.Regexp
}

var quotedValues = []quotedValue{
	{
		// The MySQL duplicate-key error quotes the colliding row's key.
		open:    regexp.MustCompile(`Duplicate entry '`),
		closers: []*regexp.Regexp{regexp.MustCompile(`' for key\b`)},
	},
	{
		// The PostgreSQL detail of an exclusion constraint violation names a
		// second row after the first: the existing row the new one conflicts
		// with, and its key values. It runs before the Key shape so that
		// whichever row's value imitates the text between them, both values
		// are redacted.
		open:    regexp.MustCompile(`(?s)\bconflicts with existing key \(.*?\)=\(`),
		closers: []*regexp.Regexp{regexp.MustCompile(`\)`)},
	},
	{
		// The PostgreSQL detail of a unique or foreign key violation quotes
		// the row's key columns, which can be expressions, and their values.
		open:    regexp.MustCompile(`(?s)\bKey \(.*?\)=\(`),
		closers: []*regexp.Regexp{regexp.MustCompile(`\) (?:already exists|is duplicated|is not present in table|is still referenced from table|conflicts with existing key)`)},
	},
	{
		// The PostgreSQL detail of a NOT NULL or CHECK violation quotes
		// every column of the offending row.
		open:    regexp.MustCompile(`Failing row contains \(`),
		closers: []*regexp.Regexp{regexp.MustCompile(`\)`)},
	},
	{
		// The PostgreSQL detail of a row no partition accepts quotes the
		// row's partition key values.
		open:    regexp.MustCompile(`(?s)\bPartition key of the failing row contains \(.*?\) = \(`),
		closers: []*regexp.Regexp{regexp.MustCompile(`\)`)},
	},
	{
		// The MySQL conversion errors quote the value that failed to convert
		// (Incorrect integer value: 'x' for column ..., Truncated incorrect
		// DOUBLE value: 'x').
		open: regexp.MustCompile(`\b(?:Incorrect|Truncated incorrect) [A-Za-z0-9 ]+ value: '`),
		closers: []*regexp.Regexp{
			regexp.MustCompile(`' for column '[^']*'(?: at row [0-9]+)?`),
			regexp.MustCompile(`'`),
		},
	},
	{
		// The PostgreSQL conversion errors quote the value that failed to
		// parse (invalid input syntax for type integer: "x", invalid input
		// value for enum mood: "x").
		open:    regexp.MustCompile(`(?s)\binvalid input (?:syntax|value) for .*?: "`),
		closers: []*regexp.Regexp{regexp.MustCompile(`"`)},
	},
}

// redactQuotedValue replaces every value msg quotes in the shape q describes.
func redactQuotedValue(msg string, q quotedValue) string {
	var b strings.Builder
	rest := msg
	for {
		open := q.open.FindStringIndex(rest)
		if open == nil {
			b.WriteString(rest)
			return b.String()
		}
		b.WriteString(rest[:open[1]])
		b.WriteString(RowValueMarker)
		value := rest[open[1]:]
		closer := lastCloser(value, q.closers)
		if closer == nil {
			return b.String()
		}
		b.WriteString(value[closer[0]:closer[1]])
		rest = value[closer[1]:]
	}
}

// lastCloser returns the span of the closer match that ends last in text,
// preferring the one that starts first when two end at the same place, or nil
// when no closer is found.
func lastCloser(text string, closers []*regexp.Regexp) []int {
	var best []int
	for _, closer := range closers {
		all := closer.FindAllStringIndex(text, -1)
		if len(all) == 0 {
			continue
		}
		last := all[len(all)-1]
		if best == nil || last[1] > best[1] || (last[1] == best[1] && last[0] < best[0]) {
			best = last
		}
	}
	return best
}

// RedactRowValues replaces the row values an engine quotes in an error or log
// line with RowValueMarker: the bounds of a key range, the key of a duplicate
// or missing row, the columns of a row that broke a constraint, and a value
// that failed to convert. Error text reaches PR comments, Check Run
// summaries, and alerting outside the database's access controls, so it
// carries the shape of what failed and never the data. The raw text stays in
// the server log for triage.
func RedactRowValues(msg string) string {
	msg = keyComparisonRe.ReplaceAllString(msg, "${1}"+RowValueMarker)
	msg = integerChunkRe.ReplaceAllString(msg, "${1}"+RowValueMarker)
	msg = integerKeyMentionRe.ReplaceAllString(msg, "${1}"+RowValueMarker)
	for _, q := range quotedValues {
		msg = redactQuotedValue(msg, q)
	}
	return msg
}

func RedactConnectionDetails(msg string) string {
	msg = dsnFragmentRe.ReplaceAllString(msg, "[endpoint redacted]")
	msg = urlUserinfoRe.ReplaceAllString(msg, "${1}[endpoint redacted]@")
	msg = absolutePathRe.ReplaceAllString(msg, "${1}[endpoint redacted]")
	msg = lookupHostRe.ReplaceAllString(msg, "${1}[endpoint redacted]${2}")
	msg = libpqPasswordRe.ReplaceAllString(msg, "password=[endpoint redacted]")
	msg = libpqParameterRe.ReplaceAllString(msg, "${1}=[endpoint redacted]")
	msg = postgresSQLSTATELineRe.ReplaceAllStringFunc(msg, func(line string) string {
		return postgresIdentityRe.ReplaceAllString(line, `${1} "[endpoint redacted]"`)
	})
	msg = mysqlUserHostRe.ReplaceAllString(msg, "[endpoint redacted]")
	msg = mysqlErrorLineRe.ReplaceAllStringFunc(msg, func(line string) string {
		return mysqlIdentityRe.ReplaceAllString(line, "${1} '[endpoint redacted]'")
	})
	msg = hostPortRe.ReplaceAllString(msg, "[endpoint redacted]")
	msg = contextualHostnameRe.ReplaceAllString(msg, "${1}[endpoint redacted]")
	msg = infrastructureHostnameRe.ReplaceAllString(msg, "[endpoint redacted]")
	msg = ipEndpointRe.ReplaceAllString(msg, "[endpoint redacted]")
	return msg
}

// StripControlText removes ANSI escape sequences and control and format
// characters (including bidi overrides usable for visual spoofing) from
// untrusted text, keeping newlines and tabs.
func StripControlText(msg string) string {
	msg = ansiEscapeRe.ReplaceAllString(msg, "")
	return strings.Map(func(r rune) rune {
		if r == '\n' || r == '\t' {
			return r
		}
		if unicode.IsControl(r) || unicode.Is(unicode.Cf, r) {
			return -1
		}
		return r
	}, msg)
}
