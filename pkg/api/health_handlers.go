package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/storage"
)

// handleHealth reports whether this instance can serve requests right now: it
// pings the storage database and returns 503 when storage is unreachable. It
// backs the readiness probe, which routes traffic away from the instance until
// storage recovers. It must not back a liveness probe — a restart cannot fix an
// unreachable database, and killing the process would abort in-flight drives
// whose target-database work is unaffected by a storage outage. Liveness uses
// handleLivez.
func (s *Service) handleHealth(w http.ResponseWriter, r *http.Request) {
	if err := s.storage.Ping(r.Context()); err != nil {
		s.logger.Error("health check failed", "error", err)
		s.writeError(w, http.StatusServiceUnavailable, "database unavailable")
		return
	}
	s.writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

// handleLivez reports whether the process itself is alive and able to answer
// HTTP. It deliberately checks no dependencies: liveness failure causes a
// restart, and a restart only fixes process-level faults (a wedged runtime, a
// deadlocked listener). Dependency health — the storage database — is readiness
// (handleHealth), where the correct reaction is to stop routing traffic and
// wait, not to kill the process.
func (s *Service) handleLivez(w http.ResponseWriter, _ *http.Request) {
	s.writeJSON(w, http.StatusOK, map[string]string{"status": "alive"})
}

// ternHealthUnavailableMessage is what /tern-health answers when the client for
// a configured deployment cannot be built. The route needs no authentication,
// and the cause can name secret locations, credentials, and database hosts, so
// it goes to the server log and never to the caller.
const ternHealthUnavailableMessage = "SchemaBot could not build a client for this deployment's schema change engine. " +
	"Whoever runs SchemaBot can find the cause in the server log."

func (s *Service) handleTernHealth(w http.ResponseWriter, r *http.Request) {
	deployment := storage.CanonicalKey(r.PathValue("deployment"))
	environment := storage.CanonicalKey(r.PathValue("environment"))

	client, err := s.TernClient(deployment, environment)
	if err != nil {
		s.writeTernHealthClientFailure(w, deployment, environment, err)
		return
	}

	if err := client.Health(r.Context()); err != nil {
		s.logger.Error("tern health check failed", "deployment", deployment, "environment", environment, "endpoint", client.Endpoint(), "error", err)
		s.writeError(w, http.StatusServiceUnavailable, "tern unavailable")
		return
	}

	s.writeJSON(w, http.StatusOK, map[string]string{
		"status":      "ok",
		"deployment":  deployment,
		"environment": environment,
	})
}

// writeTernHealthClientFailure answers a /tern-health request whose Tern client
// could not be obtained. Only a deployment or environment absent from the
// server configuration is a 404. Any other failure, such as a DSN or token that
// cannot be read right now, is a 503 with the engine-unavailable code, so a
// probe does not read a configured deployment as missing. Neither answer
// carries the failure's text.
func (s *Service) writeTernHealthClientFailure(w http.ResponseWriter, deployment, environment string, err error) {
	if errors.Is(err, errTernDeploymentNotConfigured) {
		s.logger.Debug("tern health requested for a deployment that is not in the server configuration",
			"deployment", deployment, "environment", environment, "error", err)
		s.writeErrorCode(w, http.StatusNotFound, apitypes.ErrCodeDeploymentNotFound,
			fmt.Sprintf("no tern client configured for deployment %q, environment %q", deployment, environment))
		return
	}
	s.logger.Error("tern health check could not build the tern client, so it answers 503 engine unavailable",
		"deployment", deployment, "environment", environment, "error", err)
	s.writeErrorCode(w, http.StatusServiceUnavailable, apitypes.ErrCodeEngineUnavailable, ternHealthUnavailableMessage)
}

// writeJSON writes a JSON response with the given status code.
func (s *Service) writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		s.logger.Error("failed to write JSON response", "error", err)
	}
}

// writeError writes a JSON error response without an error code.
func (s *Service) writeError(w http.ResponseWriter, status int, message string) {
	s.writeJSON(w, status, apitypes.ErrorResponse{Error: message})
}

// extendOperatorWriteDeadline lifts the server-wide write timeout for one
// operator request and returns a context bounded to the same budget, so work
// that legitimately outlives the default timeout gets its answer back without
// running unbounded.
//
// A route that needs this and does not have it fails in a way that looks like
// nothing: the work runs to completion server-side while the connection is
// closed under it at the server-wide deadline, so the operator sees a truncated
// response or a hang and has no way to tell whether anything happened.
//
// The write deadline outlasts the work's budget by operatorResponseMargin, so
// work stopped at its budget can still deliver the answer that says so.
func (s *Service) extendOperatorWriteDeadline(w http.ResponseWriter, r *http.Request, budget time.Duration) (context.Context, context.CancelFunc) {
	if err := http.NewResponseController(w).SetWriteDeadline(time.Now().Add(budget + operatorResponseMargin)); err != nil {
		s.logger.Warn("failed to extend the operator write deadline; the server-wide write timeout still applies",
			"path", r.URL.Path, "budget", budget, "error", err)
	}
	return context.WithTimeout(r.Context(), budget)
}

// operatorResponseMargin is how long an operator request may keep writing its
// answer after its work's budget ends.
const operatorResponseMargin = 30 * time.Second

// writeErrorCode writes a JSON error response with an error code.
// Clients should match on error_code rather than parsing the error message.
func (s *Service) writeErrorCode(w http.ResponseWriter, status int, code, message string) {
	s.writeJSON(w, status, apitypes.ErrorResponse{Error: message, ErrorCode: code})
}

// errRequestBodyHasTrailingData is the decode failure for a request body that
// carries anything but white space after its JSON value.
var errRequestBodyHasTrailingData = errors.New("the body must hold one JSON value, but more data follows it")

// decodeStrictJSONBody decodes r's body into dest and refuses a body the
// handler could not act on exactly as sent: one with a field dest does not
// declare, or with anything but white space after its JSON value. Either
// would otherwise be dropped without a word, and the request would do
// something other than what the caller sent. The error is one
// writeBodyDecodeError answers.
func decodeStrictJSONBody(r *http.Request, dest any) error {
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(dest); err != nil {
		return err
	}

	var trailing json.RawMessage
	err := decoder.Decode(&trailing)
	if errors.Is(err, io.EOF) {
		return nil
	}
	if err == nil || errors.Is(err, io.ErrUnexpectedEOF) {
		return errRequestBodyHasTrailingData
	}
	if _, malformed := errors.AsType[*json.SyntaxError](err); malformed {
		return errRequestBodyHasTrailingData
	}
	// Reading the rest of the body failed, for example at the request body
	// limit. The failure keeps its own type so it gets its own answer.
	return fmt.Errorf("read the request body after its JSON value: %w", err)
}

// writeBodyDecodeError maps a request-body decode failure to the right client
// error. Bodies that exceed the enforced request body limit get a 413 that
// tells the caller the limit so they can shrink the payload; every other
// decode failure gets a 400 with invalid_request and the decoder's error.
func (s *Service) writeBodyDecodeError(w http.ResponseWriter, err error) {
	var maxBytesErr *http.MaxBytesError
	if errors.As(err, &maxBytesErr) {
		s.writeError(w, http.StatusRequestEntityTooLarge,
			fmt.Sprintf("request body exceeds the %d MiB limit; reduce the payload size", maxBytesErr.Limit>>20))
		return
	}
	s.writeErrorCode(w, http.StatusBadRequest, apitypes.ErrCodeInvalidRequest, "invalid request body: "+err.Error())
}
