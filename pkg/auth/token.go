package auth

import (
	"crypto/sha256"
	"crypto/subtle"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"unicode"
)

// TokenSubjectPrefix marks a caller identified by a named API token. The
// subject is the prefix followed by the token's configured name, so an audit
// record says which token acted, never the token itself.
const TokenSubjectPrefix = "token:"

// minAPITokenLength is the shortest token value the authenticator accepts.
// A token is a shared secret with no second factor, so it must be long enough
// that guessing it is not a practical attack.
const minAPITokenLength = 32

// NamedToken is one bearer token the token authenticator accepts.
type NamedToken struct {
	// Name identifies the token in logs and in the caller's subject.
	Name string
	// Value is the resolved secret. It is hashed on construction and never
	// retained.
	Value string
	// ReadOnly limits the token to the read tier.
	ReadOnly bool
}

type tokenEntry struct {
	name     string
	digest   [sha256.Size]byte
	readOnly bool
}

// TokenAuthorizer authenticates API callers by a bearer token matching one of
// a fixed set of named tokens. It identifies the credential, not a person:
// everyone holding a token acts as that token. Paths that authenticate
// themselves (webhooks, verified by their HMAC signature) and infrastructure
// probes bypass it, as with OIDC.
type TokenAuthorizer struct {
	tokens []tokenEntry
	logger *slog.Logger
}

// NewTokenAuthorizer builds the authenticator from resolved tokens. It refuses
// an empty set, an empty or duplicate name, a value shorter than
// minAPITokenLength or containing whitespace, and two names sharing one value,
// since a shared value would make the caller's identity ambiguous.
func NewTokenAuthorizer(tokens []NamedToken, logger *slog.Logger) (*TokenAuthorizer, error) {
	if len(tokens) == 0 {
		return nil, fmt.Errorf("token authentication needs at least one token")
	}
	if logger == nil {
		logger = slog.Default()
	}
	entries := make([]tokenEntry, 0, len(tokens))
	names := make(map[string]bool, len(tokens))
	owners := make(map[[sha256.Size]byte]string, len(tokens))
	for _, token := range tokens {
		if token.Name == "" {
			return nil, fmt.Errorf("every API token needs a name")
		}
		if names[token.Name] {
			return nil, fmt.Errorf("API token name %q is used more than once", token.Name)
		}
		names[token.Name] = true
		if len(token.Value) < minAPITokenLength {
			return nil, fmt.Errorf("API token %q resolved to %d characters, but it needs at least %d", token.Name, len(token.Value), minAPITokenLength)
		}
		if strings.ContainsFunc(token.Value, unicode.IsSpace) {
			return nil, fmt.Errorf("API token %q contains whitespace", token.Name)
		}
		digest := sha256.Sum256([]byte(token.Value))
		if other, ok := owners[digest]; ok {
			return nil, fmt.Errorf("API tokens %q and %q have the same value. Give each name its own token", other, token.Name)
		}
		owners[digest] = token.Name
		entries = append(entries, tokenEntry{name: token.Name, digest: digest, readOnly: token.ReadOnly})
	}
	return &TokenAuthorizer{tokens: entries, logger: logger}, nil
}

// match returns the configured token whose value is supplied. It compares
// digests in constant time and checks every entry, so the response time does
// not depend on which token, if any, matched.
func (a *TokenAuthorizer) match(supplied string) (tokenEntry, bool) {
	digest := sha256.Sum256([]byte(supplied))
	var found tokenEntry
	matched := false
	for _, entry := range a.tokens {
		if subtle.ConstantTimeCompare(digest[:], entry.digest[:]) == 1 {
			found = entry
			matched = true
		}
	}
	return found, matched
}

// bearerToken returns the credential from an Authorization header using the
// Bearer scheme. The scheme name is case-insensitive (RFC 9110); the token is
// returned exactly as sent.
func bearerToken(header string) (string, bool) {
	scheme, token, found := strings.Cut(header, " ")
	if !found || !strings.EqualFold(scheme, "Bearer") || token == "" {
		return "", false
	}
	return token, true
}

// Middleware admits an API request only with a bearer token matching a
// configured one. A read-only token is refused the write tier, which includes
// planning. The admitted caller is the verified subject "token:<name>".
func (a *TokenAuthorizer) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if skipAuth(r.URL.Path) {
			next.ServeHTTP(w, r)
			return
		}

		tier := TierForRequest(r.Method, r.URL.Path)
		supplied, hasBearer := bearerToken(r.Header.Get("Authorization"))
		if !hasBearer {
			a.logger.Warn("API request refused: no bearer token",
				"method", r.Method, "path", r.URL.Path, "remote_addr", r.RemoteAddr)
			authDecision(r, tier, "deny", "unauthenticated")
			writeAuthError(w, http.StatusUnauthorized, "missing API token")
			return
		}

		entry, ok := a.match(supplied)
		if !ok {
			a.logger.Warn("API request refused: bearer token matches no configured API token",
				"method", r.Method, "path", r.URL.Path, "remote_addr", r.RemoteAddr)
			authDecision(r, tier, "deny", "unauthenticated")
			writeAuthError(w, http.StatusUnauthorized, "invalid API token")
			return
		}

		if tier.Mutates() && entry.readOnly {
			a.logger.Warn("API write refused: the token is read-only",
				"method", r.Method, "path", r.URL.Path, "token", entry.name)
			authDecision(r, tier, "deny", "read_only_token")
			writeAuthError(w, http.StatusForbidden, fmt.Sprintf("API token %q is read-only, and this operation needs a token with write access", entry.name))
			return
		}

		authDecision(r, tier, "allow", "")
		if tier.Mutates() {
			a.logger.Info("API write authorized by token",
				"method", r.Method, "path", r.URL.Path, "token", entry.name)
		}
		user := &User{Subject: TokenSubjectPrefix + entry.name}
		next.ServeHTTP(w, r.WithContext(WithVerifiedUser(r.Context(), user)))
	})
}
