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
	"a PgBouncer in session mode also needs lock_timeout, statement_timeout and extra_float_digits in its ignore_startup_parameters), then try again"

// sessionEndpointRefusal turns pg-sprite's refusal of a connection that does
// not keep one session into a refusal the owner reads, and returns nil for
// any other error. Both of pg-sprite's verdicts mean the same thing here: the
// endpoint is a transaction-mode or statement-mode pooler, and every retry
// meets the same endpoint, so the answer is the owner's to act on rather than
// a server fault to retry.
func sessionEndpointRefusal(err error) error {
	if !errors.Is(err, dbconn.ErrNoSessionAffinity) && !errors.Is(err, dbconn.ErrSessionSettingsDiscarded) {
		return nil
	}
	return &engine.PlanRefusedError{Err: engine.OperatorErrorf(err, "%s", pooledTargetRefusal)}
}
