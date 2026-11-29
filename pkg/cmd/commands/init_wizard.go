package commands

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/block/schemabot/pkg/ui"
)

type initInputError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func (cmd *InitCmd) missingInputs() []string {
	var missing []string
	for _, field := range []struct{ name, value string }{
		{"database", cmd.Database}, {"environment", cmd.Environment}, {"type", cmd.Type}, {"dsn", cmd.DSN},
	} {
		if strings.TrimSpace(field.value) == "" {
			missing = append(missing, field.name)
		}
	}
	if cmd.StorageDSN == "" && !cmd.Integrated {
		missing = append(missing, "storage-dsn")
	}
	if len(cmd.Namespaces) == 0 {
		missing = append(missing, "namespace")
	}
	return missing
}

// missingInputsError names each missing flag and the ways forward. Storage
// has two answers, so --integrated is named beside --storage-dsn. When no
// flag set would also be accepted by --sample, a sample is offered too, since
// that needs no database of the caller's own.
func (cmd *InitCmd) missingInputsError(missing []string) error {
	flags := make([]string, 0, len(missing))
	for _, name := range missing {
		if name == "storage-dsn" {
			flags = append(flags, "--storage-dsn (or --integrated)")
			continue
		}
		flags = append(flags, "--"+name)
	}
	message := fmt.Sprintf("initialization needs %s; provide them, or run init with terminal input and output to be asked", strings.Join(flags, ", "))
	if cmd.sampleAccepts() {
		message += "; to try SchemaBot on a disposable local database instead, run init --sample"
	}
	return errors.New(message)
}

// sampleAccepts reports whether adding --sample to the flags already given
// would be accepted, so the hint never sends the caller into one of the
// sample setup's own refusals.
func (cmd *InitCmd) sampleAccepts() bool {
	if cmd.setsOwnSetup() {
		return false
	}
	if cmd.Environment != "" && cmd.Environment != "development" {
		return false
	}
	switch cmd.Type {
	case "", "mysql", "postgres", "vitess":
		return true
	default:
		return false
	}
}

// setsOwnSetup reports whether the caller named a database, connection,
// storage, or namespace of their own, which a sample setup replaces with its
// own and therefore refuses.
func (cmd *InitCmd) setsOwnSetup() bool {
	return cmd.DSN != "" || cmd.StorageDSN != "" || cmd.Integrated || cmd.Database != "" || len(cmd.Namespaces) > 0
}

// engineSupported reports whether init can register this target. A Vitess
// target is reached through a PlanetScale-compatible API, and the organization
// and service token that go with it come from sample setup, so it is offered
// as a sample rather than as connections to name by hand.
func (cmd *InitCmd) engineSupported() bool {
	switch cmd.Type {
	case "mysql", "postgres":
		return true
	case "vitess":
		return cmd.Sample
	}
	return false
}

func (cmd *InitCmd) collectInputs(ctx context.Context, g *Globals) error {
	return cmd.collectInputsWithTerminalState(ctx, g, ui.IsTerminal(os.Stdin), ui.IsTerminal(os.Stdout))
}

func (cmd *InitCmd) collectInputsWithTerminalState(ctx context.Context, g *Globals, stdinTerminal, stdoutTerminal bool) error {
	cmd.interactive = !cmd.NonInteractive && !cmd.JSON && stdinTerminal && stdoutTerminal
	if cmd.Type != "" && !cmd.engineSupported() {
		if cmd.Type == "vitess" {
			return fmt.Errorf("a Vitess target is set up as a sample; run init --sample --type vitess")
		}
		return fmt.Errorf("database engine must be mysql or postgres")
	}
	missing := cmd.missingInputs()
	if len(missing) == 0 {
		return nil
	}
	if !cmd.interactive {
		if cmd.JSON {
			if err := json.NewEncoder(os.Stdout).Encode(map[string]any{
				"error":   initInputError{Code: "missing_inputs", Message: "Provide the missing flags or run init interactively."},
				"missing": missing,
			}); err != nil {
				return err
			}
			return ErrSilent
		}
		return cmd.missingInputsError(missing)
	}
	if err := cmd.promptInputs(ctx, os.Stdin, os.Stdout, g); err != nil {
		return err
	}
	return nil
}
