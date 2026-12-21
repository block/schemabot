package commands

import (
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"reflect"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/cmd/client"
	"github.com/block/schemabot/pkg/cmd/internal/templates"
	"github.com/block/schemabot/pkg/cmd/internal/usermsg"
	"github.com/block/schemabot/pkg/engine"
)

// userMessageRegistry lists every error type under pkg/cmd that implements
// usermsg.Messager, each with a message as the CLI would print it. The main
// printer shows such a message alone, with every wrap prefix above it dropped,
// so each is held to the shape UX-4 asks for: sentences, not a "prefix: detail"
// chain, ending in punctuation, and opening with what happened rather than
// with a flag or an internal verb. Adding an implementer without listing it
// here fails TestEveryUserMessagerIsRegistered.
func userMessageRegistry() []usermsg.Messager {
	return []usermsg.Messager{
		&client.APIError{Status: 409, ErrorCode: "active_apply_exists", Message: "apply-7 is stopped on orders in production. Start or cancel it, then apply again.", Authored: true},
		&NotFoundError{Message: `no schema change found for apply "apply-1" on this server. Check the ID against the applies schemabot status lists`},
		&PlanBlockedError{Summary: "nothing was applied, because the engine refuses to execute 1 change (listed above). Make the fix its reason names, then plan again."},
		unlistedBlockedPlanSample(),
		&UnsafeChangesBlockedError{Summary: "apply blocked by 1 unsafe change(s) (legacy: drops a table). To proceed with these destructive changes, rerun with `schemabot apply -s schema -e staging --allow-unsafe`."},
		&refusalError{text: strings.Join(templates.ChangeGateRefusedText(templates.ChangeGateRefusedData{
			Environment: "production", Operation: "apply",
			Blockers: []apitypes.ChangeGateBlocker{{Gate: "freeze", ID: "frz-1", Reason: "SEV-1234"}},
		}), " ")},
		&refusalError{text: stopRefusalText(apitypes.ErrCodeStopUnsupportedFinishes)},
		&refusalError{text: "the lock on orders (mysql) is held by cli:alice@laptop, so it was not released. Only its owner can release it, unless you pass --force"},
		failedCutoverRequestSample(),
		&authoredError{text: "stopped following logs after 10 consecutive failed polls. Following logs does not affect the apply. Run the same logs command again to keep following", cause: assert.AnError},
		&usageError{message: "an apply ID is required. Find it with `schemabot status -d <database>`."},
		&usageError{message: "an environment is required. Rerun with -e <environment>."},
		&environmentRequiredError{message: "apply apply-1 ran in staging. Rerun with -e staging."},
		&environmentRequiredError{message: "pass -e <environment>. Run `schemabot status apply-1` to see which environment apply apply-1 ran in."},
	}
}

// stopRefusalText is the refusal a stop of an apply that cannot be paused
// prints, as the stop command words it.
func stopRefusalText(code string) string {
	text, _ := stopUnsupportedRefusal(&client.APIError{ErrorCode: code}, "apply-1", "staging")
	return text
}

// failedCutoverRequestSample is the error a cutover watch returns when the
// apply refuses the cutover, with the reason worded as the server words it.
func failedCutoverRequestSample() usermsg.Messager {
	authored, _ := errors.AsType[*authoredError](failedCutoverRequest("the cutover was refused: a replica is lagging.", "schemabot cutover apply-1 -e staging"))
	return authored
}

var (
	// quotedSpan matches text inside quotes, parentheses, or backticks, where a
	// colon belongs to a value or a finding and is not a wrap-prefix separator.
	quotedSpan = regexp.MustCompile("\"[^\"]*\"|'[^']*'|\\([^)]*\\)|`[^`]*`")
	// internalOpening matches messages that open with the verb of the step that
	// failed, which is how a wrap prefix reads, or with a flag name.
	internalOpening = regexp.MustCompile(`^(--?[a-z]|(get|fetch|resolve|parse|read|load|decode|build|create|list|rollback plan rejected)\b)`)
)

// firstSentence returns message up to the end of its first sentence, with
// quoted values, parenthesized findings, and code spans removed.
func firstSentence(message string) string {
	message = quotedSpan.ReplaceAllString(message, "")
	sentence, _, _ := strings.Cut(message, ". ")
	return sentence
}

func TestEveryUserMessageIsASentenceThatEndsInTheNextAction(t *testing.T) {
	for _, registered := range userMessageRegistry() {
		name := reflect.TypeOf(registered).String()
		t.Run(name, func(t *testing.T) {
			message := registered.UserMessage()
			require.NotEmpty(t, message, "%s declines to say anything for its sample", name)
			assert.NotContains(t, firstSentence(message), ": ", "%s has a colon before its first sentence ends, which reads as a wrap-prefix chain", name)
			assert.NotRegexp(t, internalOpening, message, "%s opens with a flag or an internal verb", name)
			assert.Contains(t, ".!?", message[len(message)-1:], "%s does not end in punctuation", name)
		})
	}
}

// A type that implements usermsg.Messager and is missing from the registry
// escapes the shape check above, so the set of implementers declared anywhere
// under pkg/cmd must equal the registered set.
func TestEveryUserMessagerIsRegistered(t *testing.T) {
	registered := map[string]bool{}
	for _, m := range userMessageRegistry() {
		typ := reflect.TypeOf(m)
		for typ.Kind() == reflect.Pointer {
			typ = typ.Elem()
		}
		registered[filepath.Base(typ.PkgPath())+"."+typ.Name()] = true
	}

	declared := map[string]bool{}
	require.NoError(t, filepath.WalkDir("..", func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		file, err := parser.ParseFile(token.NewFileSet(), path, nil, 0)
		if err != nil {
			return err
		}
		for _, decl := range file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Recv == nil || fn.Name.Name != "UserMessage" || len(fn.Recv.List) != 1 {
				continue
			}
			recv := fn.Recv.List[0].Type
			if star, ok := recv.(*ast.StarExpr); ok {
				recv = star.X
			}
			if ident, ok := recv.(*ast.Ident); ok {
				declared[file.Name.Name+"."+ident.Name] = true
			}
		}
		return nil
	}))

	assert.Equal(t, declared, registered, "list every type with a UserMessage method in userMessageRegistry, and only those")
}

// unlistedBlockedPlanSample is the refusal JSON output gets for a blocked
// plan, which carries the refused change and its engine's reason because the
// plan itself is not printed.
func unlistedBlockedPlanSample() usermsg.Messager {
	plan := planWithTablesAndEngine("mysql", &apitypes.TableChangeResponse{
		TableName: "orders", DDL: "ALTER TABLE `orders` DROP PRIMARY KEY", ChangeType: "alter",
		ExecutionMode: engine.ExecutionModeBlocked, ModeReason: "dropping primary key is not supported. Direct execution is on, but SchemaBot could not read the table's size.",
	})
	return func() *PlanBlockedError {
		target := &PlanBlockedError{}
		_ = errors.As(blockedPlanError("apply", plan, false), &target)
		return target
	}()
}
