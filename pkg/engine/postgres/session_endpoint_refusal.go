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
	"Point the target's DSN at the direct endpoint or a session-mode endpoint (on hosted PostgreSQL usually the same host on a different port; " +
	"a PgBouncer in session mode also needs lock_timeout, statement_timeout and extra_float_digits in its ignore_startup_parameters, " +
	"and IntervalStyle too before PgBouncer 1.20), then try again"

// refusedStartupParameterRefusal is what an owner reads when a pooler in front
// of the target refuses a setting SchemaBot sends at login. PgBouncer does
// this in every pool mode unless its ignore_startup_parameters lists the
// setting, and the login fails before SchemaBot can tell which mode the
// pooler runs in. So the refusal names the list a session-mode pooler needs,
// and says that a transaction-mode or statement-mode pooler needs a different
// endpoint instead, so an owner behind one is not sent to edit the list only
// to meet the next refusal. SchemaBot sets each setting again once
// connected, so ignoring them at login loses nothing.
const refusedStartupParameterRefusal = "the connection pooler in front of the target refused a setting SchemaBot sends when it connects. " +
	"On a session-mode pooler, add lock_timeout, statement_timeout and extra_float_digits to its ignore_startup_parameters " +
	"(and IntervalStyle too on PgBouncer older than 1.20). " +
	"A transaction-mode or statement-mode pooler is not supported either way: point the target's DSN at the direct endpoint or a session-mode endpoint. " +
	"Then try again"

// sessionEndpointRefusal turns pg-sprite's refusal of a connection that does
// not keep one session into a refusal the owner reads, and returns nil for
// any other error. Both of pg-sprite's verdicts mean the same thing here: the
// endpoint is a transaction-mode or statement-mode pooler, and every retry
// meets the same endpoint, so the answer is the owner's to act on rather than
// a server fault to retry.
//
// A pooler that refuses a startup parameter is a different fault with a
// different fix, the pooler's ignore_startup_parameters, so it gets its own
// text.
func sessionEndpointRefusal(err error) error {
	switch {
	case errors.Is(err, dbconn.ErrStartupParameterRefused):
		return &engine.PlanRefusedError{Err: engine.OperatorErrorf(err, "%s", refusedStartupParameterRefusal)}
	case errors.Is(err, dbconn.ErrNoSessionAffinity), errors.Is(err, dbconn.ErrSessionSettingsDiscarded):
		return &engine.PlanRefusedError{Err: engine.OperatorErrorf(err, "%s", pooledTargetRefusal)}
	default:
		return nil
	}
}
