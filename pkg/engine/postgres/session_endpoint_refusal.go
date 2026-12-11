package postgres

import (
	"errors"

	"github.com/block/pg-sprite/pkg/dbconn"

	"github.com/block/schemabot/pkg/engine"
)

// pooledTargetRefusal is what an owner reads when the target's connection
// does not keep one PostgreSQL session. It names the endpoint to use instead,
// and nothing from the connection error, which can name the host.
const pooledTargetRefusal = "the connection to the target does not keep one PostgreSQL session, which is how a transaction-mode or statement-mode connection pooler behaves " +
	"(PgBouncer in transaction mode, or a hosted platform's pooled endpoint). SchemaBot keeps its lock and statement timeouts on that session, so it does not run through one. " +
	"Point the target's DSN at the direct endpoint or a session-mode endpoint (on hosted PostgreSQL usually the same host on a different port), then try again"

// refusedStartupParameterRefusal is what an owner reads when a pooler in front
// of the target refuses a setting SchemaBot sends only at login. pg-sprite
// retries a login refused over its session timeouts or output format without
// them, since it sets each again once connected, so a session-mode PgBouncer
// needs no ignore_startup_parameters entries and this refusal is left for a
// pooler that refuses something else. The direct endpoint is the fix that
// holds for every pooler.
const refusedStartupParameterRefusal = "the connection pooler in front of the target refused a setting SchemaBot sends when it connects. " +
	"Point the target's DSN at the direct endpoint or a session-mode endpoint, then try again"

// sessionEndpointRefusal turns pg-sprite's refusal of a connection that does
// not keep one session into a refusal the owner reads, and returns nil for
// any other error. Both of pg-sprite's verdicts mean the same thing here: the
// endpoint is a transaction-mode or statement-mode pooler, and every retry
// meets the same endpoint, so the answer is the owner's to act on rather than
// a server fault to retry.
//
// A pooler that refuses a startup parameter pg-sprite does not retry without
// is a different fault, so it gets its own text.
func sessionEndpointRefusal(err error) error {
	switch {
	case errors.Is(err, dbconn.ErrStartupParameterRefused):
		return &engine.PlanRefusedError{Err: engine.OperatorErrorf(err, "%s", refusedStartupParameterRefusal)}
	case IsPooledTargetRefusal(err):
		return &engine.PlanRefusedError{Err: engine.OperatorErrorf(err, "%s", pooledTargetRefusal)}
	default:
		return nil
	}
}

// IsPooledTargetRefusal reports whether err carries the finding that the
// target's connection does not keep one PostgreSQL session: either a lock or
// a session setting did not survive from one statement to the next. pg-sprite
// returns the finding from a call, and an apply that failed on it reaches its
// caller as a progress result marked NoSessionAffinity, which the caller wraps
// as engine.ErrNoSessionAffinity; this recognizes all three.
func IsPooledTargetRefusal(err error) bool {
	return errors.Is(err, dbconn.ErrNoSessionAffinity) ||
		errors.Is(err, dbconn.ErrSessionSettingsDiscarded) ||
		errors.Is(err, engine.ErrNoSessionAffinity)
}
