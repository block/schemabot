package commands

import (
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/cmd/client"
	"github.com/block/schemabot/pkg/cmd/internal/templates"
)

// reportChangeGate renders the server's change gate answers to an apply, start
// or cutover and passes every other error through. A freeze refusal is printed
// once as the refusal template, and the error it returns is silent so main does
// not print a second line. A refusal is a failure, not a retry: the same
// request is refused again until the freeze ends or an approver acts.
//
// quiet keeps stdout to one document for a caller parsing it (-o json): the
// refusal then travels in the error, which main writes to stdout as the JSON
// error with the server's code.
func reportChangeGate(err error, environment, operation string, overrideAsked, quiet bool) error {
	apiErr, ok := errors.AsType[*client.APIError](err)
	if !ok {
		return err
	}
	switch {
	case apiErr.Status == http.StatusConflict && apiErr.ErrorCode == apitypes.ErrCodeChangeGateRefused:
		data := templates.ChangeGateRefusedData{
			Environment:     environment,
			Operation:       operation,
			Blockers:        apiErr.Blockers,
			OverrideRequest: apiErr.OverrideRequest,
			OverrideAsked:   overrideAsked,
			Message:         apiErr.Message,
		}
		if quiet {
			return &refusalError{text: strings.Join(templates.ChangeGateRefusedText(data), " "), cause: err}
		}
		templates.WriteChangeGateRefused(data)
		return fmt.Errorf("%w: %w", ErrSilent, err)
	case apiErr.ErrorCode == apitypes.ErrCodeChangeGateUnavailable:
		return fmt.Errorf("SchemaBot could not check the freezes, so nothing started; try again in a moment: %w", err)
	}
	return err
}

// refusalError is a server refusal the CLI words itself. Its text is the
// CLI's, which keeps server strings terminal-safe and names commands with the
// route this CLI was invoked with. The API error stays reachable through
// Unwrap, so lock cleanup still sees it and a --json failure still carries the
// server's error code, but its message is never printed.
type refusalError struct {
	text  string
	cause error
}

func (e *refusalError) Error() string { return e.text }
func (e *refusalError) Unwrap() error { return e.cause }
