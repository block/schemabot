package commands

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	tea "charm.land/bubbletea/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/checkstate"
	"github.com/block/schemabot/pkg/cmd/client"
	"github.com/block/schemabot/pkg/cmd/internal/templates"
	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/state"
)

// hostileServerText is text a server, or whatever wrote the value the server
// echoes back, could put in any field of a response: it plants a hyperlink,
// clears the screen, returns to the start of the line, starts a line of its
// own, opens a control sequence with a C1 rune and reverses the text after it.
const hostileServerText = "x\x1b]8;;evil\x07\x1b[2J\r\n\u009b\u202ey"

// cliColorPattern matches the color codes the CLI writes itself.
var cliColorPattern = regexp.MustCompile("\x1b\\[[0-9;]*m")

// fillHostile sets every string the value holds, at any depth, to
// hostileServerText: struct fields, the elements of slices, and the keys and
// values of maps. Pointers are allocated and slices get two elements, so a
// field added to a response later is filled without this test changing.
func fillHostile(v reflect.Value) {
	switch v.Kind() {
	case reflect.String:
		v.SetString(hostileServerText)
	case reflect.Pointer:
		if v.IsNil() {
			v.Set(reflect.New(v.Type().Elem()))
		}
		fillHostile(v.Elem())
	case reflect.Struct:
		for i := 0; i < v.NumField(); i++ {
			if v.Type().Field(i).IsExported() {
				fillHostile(v.Field(i))
			}
		}
	case reflect.Slice:
		s := reflect.MakeSlice(v.Type(), 2, 2)
		for i := 0; i < s.Len(); i++ {
			fillHostile(s.Index(i))
		}
		v.Set(s)
	case reflect.Map:
		m := reflect.MakeMap(v.Type())
		key := reflect.New(v.Type().Key()).Elem()
		fillHostile(key)
		value := reflect.New(v.Type().Elem()).Elem()
		fillHostile(value)
		m.SetMapIndex(key, value)
		v.Set(m)
	default:
		// Numbers and booleans carry no text; each case sets the ones that
		// pick a rendering branch.
	}
}

// hostile returns a T with every string in it set to hostileServerText.
func hostile[T any]() *T {
	v := new(T)
	fillHostile(reflect.ValueOf(v))
	return v
}

// setEveryField sets each field called name, in every struct v holds at any
// depth, to value. A case uses it to print a field across lines on purpose
// (hostileMultilineText), or to set the flag or the value that picks a
// rendering branch, wherever in the response the field sits.
func setEveryField(v reflect.Value, name string, value any) {
	switch v.Kind() {
	case reflect.Pointer, reflect.Interface:
		if !v.IsNil() {
			setEveryField(v.Elem(), name, value)
		}
	case reflect.Struct:
		for i := 0; i < v.NumField(); i++ {
			if !v.Type().Field(i).IsExported() {
				continue
			}
			if v.Type().Field(i).Name == name {
				v.Field(i).Set(reflect.ValueOf(value))
				continue
			}
			setEveryField(v.Field(i), name, value)
		}
	case reflect.Slice:
		for i := 0; i < v.Len(); i++ {
			setEveryField(v.Index(i), name, value)
		}
	default:
		// Maps hold no struct a renderer reads a field of by name.
	}
}

// hostileMultilineText is hostileServerText for a field a renderer prints
// across lines on purpose, such as a statement, a diff or an error message,
// where the line break is kept. It clears with "[3J" where
// hostileServerText clears with "[2J", so a kept break here is told apart from
// one leaked out of a value that belongs on one line.
const hostileMultilineText = "x\x1b]8;;evil\x07\x1b[3J\r\n\u009b\u202ey"

// leakedLineEnd is how a line ends when a line break in hostileServerText
// reached the output: the value did not stay on the line it was printed on.
const leakedLineEnd = "[2J"

// cliEscapePattern matches the escapes the CLI writes itself: its colors and
// its OSC 8 hyperlinks, which end in ST. The hostile text ends its hyperlink
// in BEL, so it is never mistaken for one of the CLI's.
var cliEscapePattern = regexp.MustCompile("\x1b\\[[0-9;]*m|\x1b\\]8;;[^\x1b\x07]*\x1b\\\\")

// assertTerminalSafe checks that the hostile text reached the output, so the
// check is not passing on output that never showed it, and reached it
// cleaned: no control rune outside the CLI's own escapes, and no line break
// left by a value that belongs on one line. Only a field set to
// hostileMultilineText may keep its break. It reports each line that fails, so
// a failure names the output that needs a cleaner.
func assertTerminalSafe(t *testing.T, output string) {
	t.Helper()
	plain := cliEscapePattern.ReplaceAllString(output, "")
	assert.Contains(t, plain, "]8;;evil", "the rendering showed none of the server's text")
	var unsafe []string
	for line := range strings.SplitSeq(plain, "\n") {
		if strings.ContainsAny(line, "\x1b\x07\r\u009b\u202e") || strings.HasSuffix(line, leakedLineEnd) {
			unsafe = append(unsafe, strconv.Quote(line))
		}
	}
	assert.Empty(t, unsafe, "these lines hold a control rune, or end where a value that belongs on one line broke")
}

// hostileProgressMetadata is progress display metadata with hostile text
// under every key a renderer reads, so the rendering prints each of them: the
// status detail, the deploy request URL, the existing branch, the revert
// expiry, the statement in flight, and the VSchema changes, whose JSON
// escapes decode to the hostile text. A key that is itself hostile text
// covers metadata printed by key.
func hostileProgressMetadata(t *testing.T) map[string]string {
	t.Helper()
	vschema, err := apitypes.EncodeVSchemaChanges([]apitypes.VSchemaChange{{
		Namespace: hostileServerText,
		Status:    hostileServerText,
		Diff:      hostileMultilineText,
	}})
	require.NoError(t, err)
	return map[string]string{
		"status_detail":                        hostileServerText,
		"deploy_request_url":                   hostileServerText,
		"existing_branch":                      hostileServerText,
		"revert_expires_at":                    hostileServerText,
		apitypes.ProgressStepMetadataKey:       "1",
		apitypes.ProgressStepsTotalMetadataKey: "2",
		apitypes.ProgressStatementMetadataKey:  hostileServerText,
		apitypes.VSchemaChangesMetadataKey:     vschema,
		hostileServerText:                      hostileServerText,
	}
}

// hostileProgress is a progress response with every string hostile, its
// metadata under the keys the renderers read, in the apply state given, with
// that state on each operation, table and shard, so the rendering takes that
// state's branch.
func hostileProgress(t *testing.T, applyState string, sharded bool, operations int) *apitypes.ProgressResponse {
	t.Helper()
	result := hostile[apitypes.ProgressResponse]()
	result.Metadata = hostileProgressMetadata(t)
	result.Metadata[apitypes.ProgressStatementMetadataKey] = hostileMultilineText
	setEveryField(reflect.ValueOf(result), "DDL", hostileMultilineText)
	setEveryField(reflect.ValueOf(result), "ErrorMessage", hostileMultilineText)
	result.Sharded = sharded
	result.Operations = result.Operations[:operations]
	if applyState == "" {
		return result
	}
	result.State = applyState
	for _, op := range result.Operations {
		op.State = applyState
	}
	for _, tbl := range result.Tables {
		tbl.Status = applyState
		for _, sh := range tbl.Shards {
			sh.Status = applyState
		}
	}
	return result
}

// Every identifier and message the server sends back for a human to read,
// such as a table, a database, a deployment, a shard or an apply ID, reaches
// the operator's terminal without its control runes, whichever field it is
// in: the only escapes left in the output are the CLI's own, and only a
// statement, a diff or a message keeps its line breaks. The
// responses are filled field by field by reflection, so a field added later is
// checked without this test changing; the engine metadata progress prints, such
// as the deploy request URL, is filled key by key. It covers progress (the
// progress command, status of one apply, and the watch view, which an apply or
// rollback starts with the server's apply ID already set), the status list in
// each of its views, a database's history, the databases list, the refusal of
// an apply while another is active, a stored plan's header, `checks show`, a
// storage schema plan and convergence, and the source labels and warnings of
// data-plane logs. Hyperlinks are on, so a server URL that would break out of
// one is shown as plain text instead.
func TestHumanOutputDropsTerminalEscapesFromServerText(t *testing.T) {
	setHyperlinks(t, true)
	applyStates := []string{
		"", // every string hostile, the state included
		state.Apply.PreparingBranch,
		state.Apply.ApplyingBranchChanges,
		state.Apply.CreatingDeployRequest,
		state.Apply.WaitingForDeploy,
		state.Apply.Running,
		state.Apply.WaitingForCutover,
		state.Apply.Failed,
		state.Apply.Stopped,
		state.Apply.Completed,
		state.Apply.RevertWindow,
	}
	for _, applyState := range applyStates {
		for _, sharded := range []bool{false, true} {
			for _, operations := range []int{1, 2} {
				name := "progress " + applyState
				if sharded {
					name += " sharded"
				}
				if operations > 1 {
					name += " rollout"
				}
				t.Run(name, func(t *testing.T) {
					result := hostileProgress(t, applyState, sharded, operations)
					output := captureOutput(t, func() {
						templates.WriteProgress(templates.ParseProgressResponse(result))
					})
					assertTerminalSafe(t, output)
				})
				t.Run("watch "+name, func(t *testing.T) {
					result := hostileProgress(t, applyState, sharded, operations)
					m, _ := NewWatchModel("http://localhost:8080", "", "", false).Update(parseProgressResult(result))
					assertTerminalSafe(t, m.View().Content)
				})
				t.Run("watch with its apply ID "+name, func(t *testing.T) {
					result := hostileProgress(t, applyState, sharded, operations)
					model := NewWatchModel("http://localhost:8080", "", hostileServerText, false)
					model.applyID = hostileServerText
					m, _ := model.Update(parseProgressResult(result))
					assertTerminalSafe(t, m.View().Content)
				})
			}
		}
	}

	statusViews := map[string]func(cmd *StatusCmd, result *apitypes.StatusResponse) templates.StatusListData{
		"list": func(cmd *StatusCmd, result *apitypes.StatusResponse) templates.StatusListData {
			return cmd.statusListData(result)
		},
		"failures": func(cmd *StatusCmd, result *apitypes.StatusResponse) templates.StatusListData {
			result.FailuresOnly = true
			return cmd.statusListData(result)
		},
		"sectioned": func(cmd *StatusCmd, result *apitypes.StatusResponse) templates.StatusListData {
			data := cmd.statusListData(result)
			data.Sectioned = true
			data.Active = activeApplyDataFromResponses(result.Applies)
			return data
		},
	}
	statusCmds := map[string]*StatusCmd{
		"":                            {},
		" external id":                {ExternalID: true},
		" external id and deployment": {ExternalID: true, Deployment: "eu"},
	}
	for name, view := range statusViews {
		for variant, cmd := range statusCmds {
			t.Run("status "+name+variant, func(t *testing.T) {
				result := hostile[apitypes.StatusResponse]()
				result.ActiveCount = len(result.Applies)
				result.Limit = len(result.Applies)
				result.HasMore = true
				output := captureOutput(t, func() {
					templates.WriteStatusList(view(cmd, result))
				})
				assertTerminalSafe(t, output)
			})
		}
	}

	t.Run("history", func(t *testing.T) {
		result := hostile[apitypes.DatabaseHistoryResponse]()
		output := captureOutput(t, func() {
			applies := make([]templates.ApplyHistoryData, 0, len(result.Applies))
			for _, a := range result.Applies {
				applies = append(applies, applyHistoryDataFromResponse(a))
			}
			templates.WriteDatabaseHistory(templates.DatabaseHistoryData{Database: "orders", Applies: applies})
		})
		assertTerminalSafe(t, output)
	})

	t.Run("databases", func(t *testing.T) {
		result := hostile[apitypes.DatabaseListResponse]()
		var output bytes.Buffer
		require.NoError(t, writeDatabaseList(&output, result, ""))
		assertTerminalSafe(t, output.String())
	})

	for _, activeState := range []string{"", state.Apply.WaitingForCutover} {
		t.Run("active schema change "+activeState, func(t *testing.T) {
			active := hostile[client.ActiveSchemaChange]()
			if activeState != "" {
				active.State = activeState
			}
			output := captureOutput(t, func() {
				err := refuseActiveSchemaChange("orders", "staging", OutputFormatInteractive, func() (*client.ActiveSchemaChange, error) {
					return active, nil
				})
				require.Error(t, err)
			})
			assertTerminalSafe(t, output)
		})
	}

	t.Run("running apply notice", func(t *testing.T) {
		output := captureOutput(t, func() {
			templates.WriteRunningApplyNotice(hostile[apitypes.RunningApplyResponse](), hostileServerText, true)
		})
		assertTerminalSafe(t, output)
	})

	t.Run("stored plan header", func(t *testing.T) {
		result := hostile[apitypes.StoredPlanResponse]()
		result.PullRequest = 0
		output := captureOutput(t, func() {
			writeStoredPlanHeader(result)
		})
		require.NotEmpty(t, output)
		assertTerminalSafe(t, output)
	})

	checksViews := map[string]func(response *apitypes.ChecksInspectResponse){
		"blocking rows": func(response *apitypes.ChecksInspectResponse) {
			response.ChecksEnabled = true
			response.Rows[0].Blocking, response.Rows[0].SelfConverging = true, true
			response.Rows[1].Blocking = true
		},
		"coverage unknown": func(response *apitypes.ChecksInspectResponse) {
			response.ChecksEnabled = true
		},
		"missing check run": func(response *apitypes.ChecksInspectResponse) {
			response.ChecksEnabled = true
			response.CoverageError = ""
		},
		"another app answers": func(response *apitypes.ChecksInspectResponse) {
			response.ChecksEnabled = true
			response.CoverageError = ""
			response.MissingCheckRunNames = nil
		},
		"check run holds the gate": func(response *apitypes.ChecksInspectResponse) {
			response.ChecksEnabled = true
			response.CoverageError = ""
			response.MissingCheckRunNames, response.UntrustedConflictNames = nil, nil
		},
		"nothing in the environment holds the gate": func(response *apitypes.ChecksInspectResponse) {
			response.ChecksEnabled = true
			response.CoverageError = ""
			response.CheckRunsOnHead = nil
			response.MissingCheckRunNames, response.UntrustedConflictNames, response.UnreadableCheckRunNames = nil, nil, nil
		},
		"checks disabled": func(*apitypes.ChecksInspectResponse) {},
		"no rows": func(response *apitypes.ChecksInspectResponse) {
			response.Rows = nil
		},
	}
	for name, view := range checksViews {
		t.Run("checks show "+name, func(t *testing.T) {
			response := hostile[apitypes.ChecksInspectResponse]()
			view(response)
			var output bytes.Buffer
			require.NoError(t, renderChecksInspection(&output, response))
			assertTerminalSafe(t, output.String())
		})
	}

	hostileStorageReport := func() *apitypes.StorageSchemaReport {
		report := hostile[apitypes.StorageSchemaReport]()
		setEveryField(reflect.ValueOf(report), "DDL", hostileMultilineText)
		report.Dialect = string(schema.DialectMySQL)
		for _, statements := range [][]apitypes.StorageSchemaStatement{report.Outstanding, report.Destructive, report.Manual} {
			for i := range statements {
				statements[i].Operation = "alter_table"
			}
		}
		return report
	}
	storageViews := map[string]func() error{
		"plan": func() error {
			report := hostileStorageReport()
			report.ConvergenceInFlight = true
			return outputStorageSchemaPlan(report, false, nil, storageSchemaPlanHints(report))
		},
		"apply refused": func() error {
			report := hostileStorageReport()
			report.Manual = nil
			return outputStorageSchemaPlan(report, true, []string{"storage", "apply", "--allow-unsafe"}, nil)
		},
		"apply allowed": func() error {
			report := hostileStorageReport()
			report.Manual = nil
			report.DestructiveAllowed = true
			return outputStorageSchemaPlan(report, true, nil, nil)
		},
		"convergence": func() error {
			return outputStorageSchemaConvergence(hostileStorageReport(), hostileStorageReport(), false, nil)
		},
		"convergence with its plan": func() error {
			return outputStorageSchemaConvergence(hostileStorageReport(), hostileStorageReport(), true, nil)
		},
	}
	for name, view := range storageViews {
		t.Run("storage schema "+name, func(t *testing.T) {
			var err error
			output := captureOutput(t, func() {
				err = view()
			})
			require.NoError(t, err)
			assertTerminalSafe(t, output)
		})
	}

	t.Run("data-plane logs", func(t *testing.T) {
		response := hostile[apitypes.DeploymentLogsResponse]()
		for _, source := range response.Sources {
			for _, entry := range source.Logs {
				// Metadata is raw JSON, which the filler cannot make valid.
				entry.Metadata = nil
			}
		}
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			assert.NoError(t, json.NewEncoder(w).Encode(response))
		}))
		t.Cleanup(server.Close)
		var err error
		output := captureOutput(t, func() {
			err = showDeploymentLogs(t.Context(), server.URL, "apply-a", "region-a", client.LogScope{}, 10, false)
		})
		require.NoError(t, err)
		assertTerminalSafe(t, output)
	})
}

// The statement in flight keeps its line breaks but not a bidirectional
// override, which would reverse the text after it on the progress line.
func TestProgressStatementDropsBidiControls(t *testing.T) {
	data := templates.ParseProgressResponse(&apitypes.ProgressResponse{
		State: state.Apply.Running,
		Metadata: map[string]string{
			apitypes.ProgressStepMetadataKey:       "1",
			apitypes.ProgressStepsTotalMetadataKey: "2",
			apitypes.ProgressStatementMetadataKey:  "ALTER TABLE t\u202e\nADD c INT",
		},
	})
	assert.Equal(t, "ALTER TABLE t\nADD c INT", data.Statement)
}

// A log-mode line is one line per event: the message the engine wrote and a
// value with no space or quote in it, such as a table name, reach the
// terminal without the runes it would act on.
func TestLogfmtLineDropsControlRunesFromMessageAndUnquotedValues(t *testing.T) {
	line := logfmtLine(time.Unix(0, 0).UTC(), false,
		"msg", "building\x1b[2J\nnext",
		"table", "t\u009b2J",
		"target", "a\u202eb")
	assert.Equal(t, `00:00:00 building[2J next table="t2J" target="ab"`, line)
}

// `checks show` decides what holds the gate from the values as sent, and
// only cleans them where it prints them. A status that differs from
// "completed" only by a control rune is not a completed run, and a missing
// name that differs from a contested one only by a tab is not the same name.
func TestChecksShowDecidesOnTheValuesAsSent(t *testing.T) {
	response := func() *apitypes.ChecksInspectResponse {
		return &apitypes.ChecksInspectResponse{
			Repo: "octo/repo", PullRequest: 7, HeadSHA: "43da12bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", PRState: "open",
			ChecksEnabled: true,
			Rows: []apitypes.InspectedCheck{{
				Environment: "staging", Database: "widgets", RecordedSHA: "43da12bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", CoversHead: true,
				Status: checkstate.StatusCompleted, Conclusion: checkstate.ConclusionSuccess,
			}},
		}
	}
	render := func(response *apitypes.ChecksInspectResponse) string {
		var out bytes.Buffer
		require.NoError(t, renderChecksInspection(&out, response))
		return out.String()
	}

	t.Run("a status that only looks completed holds the gate", func(t *testing.T) {
		r := response()
		r.CheckRunsOnHead = []apitypes.InspectedCheckRun{{Name: "SchemaBot", Status: checkstate.StatusCompleted + "\u202e", Conclusion: checkstate.ConclusionSuccess}}
		rendered := render(r)
		assert.Contains(t, rendered, "branch protection is, on 43da12bb")
		assert.NotContains(t, rendered, "Nothing is holding the merge gate open.")
		assert.NotContains(t, rendered, "\u202e")
	})
	t.Run("a contested name is not the missing name it looks like", func(t *testing.T) {
		r := response()
		r.CheckRunsOnHead = []apitypes.InspectedCheckRun{{Name: "gate", Status: checkstate.StatusCompleted, Conclusion: checkstate.ConclusionSuccess}}
		r.MissingCheckRunNames = []string{"gate\t"}
		r.UntrustedConflictNames = []string{"gate"}
		rendered := render(r)
		assert.Contains(t, rendered, "Answered by another app too on 43da12bb: gate.")
		assert.NotContains(t, rendered, "Held by another app")
	})
}

// A storage schema plan groups and combines its statements by table before
// it prints them, so two tables whose names differ only by a control rune
// stay two tables: two ALTERs and a summary that counts both.
func TestStorageSchemaPlanKeepsTablesThatDifferOnlyByAControlRune(t *testing.T) {
	report := &apitypes.StorageSchemaReport{
		Dialect:  string(schema.DialectMySQL),
		Database: "schemabot",
		Outstanding: []apitypes.StorageSchemaStatement{
			{Table: "orders", Operation: "alter_table", DDL: "ALTER TABLE `orders` ADD COLUMN `a` int"},
			{Table: "ord\u202eers", Operation: "alter_table", DDL: "ALTER TABLE `ord\u202eers` ADD COLUMN `b` int"},
		},
	}
	var err error
	output := captureOutput(t, func() {
		err = outputStorageSchemaPlan(report, false, nil, nil)
	})
	require.NoError(t, err)
	plain := cliColorPattern.ReplaceAllString(output, "")
	assert.Equal(t, 2, strings.Count(plain, "ALTER TABLE `orders`"), "each table keeps its own ALTER")
	assert.Contains(t, plain, "📋 Plan: 2 tables to alter")
	assert.NotContains(t, plain, "\u202e")
}

// The lines a watch prints as it ends name the apply, its deploy request and
// the command that watches it again, each of which can come from the server,
// so they reach the terminal without control runes.
func TestWatchEndLinesDropTerminalEscapesFromServerText(t *testing.T) {
	for name, output := range map[string]string{
		"exit context":     formatExitContext(hostileServerText, hostileServerText, hostileServerText),
		"give up":          progressGiveUpMessage(hostileServerText, hostileServerText, maxConsecutiveProgressFailures),
		"stopped watching": progressStoppedMessage(hostileServerText, hostileServerText),
		"no active change": noActiveChangeError(hostileServerText, hostileServerText).Error(),
	} {
		t.Run(name, func(t *testing.T) {
			assertTerminalSafe(t, output)
		})
	}
}

// The formatter decodes a literal's escapes into the characters themselves,
// so a statement that holds only printable text as written, such as
// PostgreSQL's E'\x1b[2J' or MySQL's '\b', would otherwise reach the progress
// view holding the control rune it decodes to.
func TestProgressDDLDropsControlsDecodedFromSQLEscapes(t *testing.T) {
	cases := map[string]struct {
		databaseType string
		ddl          string
		decoded      string
	}{
		"a PostgreSQL escape string": {
			databaseType: "postgres",
			ddl:          `ALTER TABLE orders ADD COLUMN note text DEFAULT E'a\x1b[2Jb'`,
			decoded:      "\x1b",
		},
		"a MySQL backslash escape": {
			databaseType: "mysql",
			ddl:          "ALTER TABLE `orders` ADD COLUMN `note` varchar(8) DEFAULT 'a\\bb'",
			decoded:      "\b",
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			result := &apitypes.ProgressResponse{
				ApplyID:      "apply-1",
				Database:     "orders",
				DatabaseType: tc.databaseType,
				Environment:  "staging",
				State:        state.Apply.Running,
				Tables: []*apitypes.TableProgressResponse{{
					TableName:  "orders",
					ChangeType: "ALTER",
					Status:     state.Apply.Running,
					DDL:        tc.ddl,
				}},
			}
			output := captureOutput(t, func() {
				templates.WriteProgress(templates.ParseProgressResponse(result))
			})
			plain := cliColorPattern.ReplaceAllString(output, "")
			assert.Contains(t, plain, "note", "the statement is shown")
			assert.NotContains(t, plain, tc.decoded)
		})
	}
}

// serveHostileJSON serves body as JSON at path, and fails the test on any
// other request.
func serveHostileJSON(t *testing.T, path string, body any) string {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != path {
			http.Error(w, "unexpected request", http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		assert.NoError(t, json.NewEncoder(w).Encode(body))
	}))
	t.Cleanup(server.Close)
	return server.URL
}

// hostilePlan is a plan response with every string hostile and its
// statements, notes and lint advice multi-line, so each part of the plan output is reached:
// errors when withErrors is set, otherwise its changes, and a rollout's
// groups when rollout is set. Each of fields is set wherever it appears, to pick
// a branch such as an unsafe or a refused change.
func hostilePlan(engine string, withErrors, rollout bool, fields map[string]any) *apitypes.PlanResponse {
	result := hostile[apitypes.PlanResponse]()
	result.Engine = engine
	result.NarrowedTo = ""
	if !rollout {
		result.Rollout = nil
	}
	result.Errors = nil
	if withErrors {
		result.Errors = []string{hostileMultilineText, hostileMultilineText}
	}
	setEveryField(reflect.ValueOf(result), "DDL", hostileMultilineText)
	setEveryField(reflect.ValueOf(result), "Suggestion", hostileMultilineText)
	// A note's line breaks list its steps.
	setEveryField(reflect.ValueOf(result), "Notes", []string{hostileMultilineText, hostileMultilineText})
	for name, value := range fields {
		setEveryField(reflect.ValueOf(result), name, value)
	}
	return result
}

// numberTableChanges gives each planned change of the plan a statement of its
// own, and a reason of its own when reasons is set, so a refused table lists
// its statements: several under the one reason they share, or one under each
// reason.
func numberTableChanges(result *apitypes.PlanResponse, reasons bool) *apitypes.PlanResponse {
	var changes []*apitypes.TableChangeResponse
	for _, sc := range result.Changes {
		changes = append(changes, sc.TableChanges...)
	}
	for _, sp := range result.Shards {
		changes = append(changes, sp.Changes...)
	}
	for i, t := range changes {
		t.DDL = fmt.Sprintf("%s %d", hostileMultilineText, i)
		if reasons {
			t.ModeReason = fmt.Sprintf("%s %d", hostileServerText, i)
		}
	}
	return result
}

// Every human-readable surface the CLI prints a plan, an apply's control
// results, locks, stored plans or logs on reaches the terminal without the
// control runes of the text the server sent: schema text from the PR (table
// names, statements, lint findings, plan errors), the server's own messages,
// and the identifiers it echoes back. Each response is filled field by field
// by reflection, so a field added to it later is checked without this test
// changing. A surface added to the CLI gets an entry here, rendered from a
// response built with hostile; a field printed across lines on purpose is set
// to hostileMultilineText, and every other value must stay on its line.
func TestTerminalOutputDropsControlRunesFromServerText(t *testing.T) {
	setHyperlinks(t, true)
	renderers := map[string]func(t *testing.T) string{}

	for _, engine := range []string{"spirit", "planetscale"} {
		for _, isApply := range []bool{false, true} {
			unsafe := map[string]any{"IsUnsafe": true, "ChangeType": "drop_table"}
			// An unsafe change with no reason is named by its change type.
			unsafeWithoutReason := map[string]any{"IsUnsafe": true, "UnsafeReason": ""}
			refused := map[string]any{"ExecutionMode": "blocked"}
			direct := map[string]any{"ExecutionMode": "direct"}
			// shows is a line the case's branch prints, so the case fails if
			// the plan stops reaching that branch.
			for name, variant := range map[string]struct {
				plan  func() *apitypes.PlanResponse
				shows string
			}{
				"errors":                          {func() *apitypes.PlanResponse { return hostilePlan(engine, true, false, nil) }, "Errors:"},
				"changes":                         {func() *apitypes.PlanResponse { return hostilePlan(engine, false, false, nil) }, "📋 Plan:"},
				"unsafe changes":                  {func() *apitypes.PlanResponse { return hostilePlan(engine, false, false, unsafe) }, "Unsafe Changes Detected"},
				"unsafe changes without a reason": {func() *apitypes.PlanResponse { return hostilePlan(engine, false, false, unsafeWithoutReason) }, "Unsafe Changes Detected"},
				"refused changes":                 {func() *apitypes.PlanResponse { return hostilePlan(engine, false, false, refused) }, "the engine refuses to execute"},
				"refused statements": {func() *apitypes.PlanResponse {
					return numberTableChanges(hostilePlan(engine, false, false, refused), false)
				}, "the engine refuses to execute"},
				"refused statements with a reason each": {func() *apitypes.PlanResponse {
					return numberTableChanges(hostilePlan(engine, false, false, refused), true)
				}, "the engine refuses to execute"},
				"direct changes": {func() *apitypes.PlanResponse { return hostilePlan(engine, false, false, direct) }, "Direct execution:"},
				// Sizes from two namespaces name each table with its namespace.
				"rollout": {func() *apitypes.PlanResponse {
					result := hostilePlan(engine, false, true, nil)
					result.Rollout.TableSizes[1].Namespace = hostileServerText + "b"
					return result
				}, "📊 Table sizes:"},
				"rollout unsafe": {func() *apitypes.PlanResponse { return hostilePlan(engine, false, true, unsafe) }, "Unsafe Changes Detected"},
				"rollout errors": {func() *apitypes.PlanResponse { return hostilePlan(engine, true, true, nil) }, "need attention"},
			} {
				if isApply && strings.Contains(variant.shows, "Unsafe") {
					// An apply prints its own consent prompt for unsafe changes.
					variant.shows = "📋 Plan:"
				}
				label := fmt.Sprintf("plan %s %s apply=%t", name, engine, isApply)
				renderers[label] = func(t *testing.T) string {
					output := captureOutput(t, func() {
						OutputPlanResult(variant.plan(), "orders", "staging", "schema", isApply)
					})
					require.Contains(t, output, variant.shows)
					return output
				}
			}
		}
		renderers["apply refused for unsafe changes "+engine] = func(t *testing.T) string {
			plan := hostilePlan(engine, false, false, map[string]any{"IsUnsafe": true, "ChangeType": "drop_table"})
			return captureOutput(t, func() {
				err := blockUnsafeApply(plan, "orders", "staging", "schema", "", "", OutputFormatInteractive)
				require.ErrorIs(t, err, ErrSilent)
			})
		}
	}

	// One refused member's change its engine refuses, and one a narrowed
	// apply would run. Its target carries control runes, so no rerun names
	// it: the members and their details are what print the server's text.
	renderers["apply refused for a rollout's members"] = func(t *testing.T) string {
		plan := hostilePlan("spirit", false, true, nil)
		plan.Rollout.Refused[0].Reason = apitypes.PlanMemberBlocked
		plan.Rollout.Refused[1].Reason = apitypes.PlanMemberNeedsTarget
		output := captureOutput(t, func() {
			require.ErrorIs(t, blockRolloutApplyRefused(plan, plan.Rollout, "orders", "staging", "schema"), ErrSilent)
		})
		require.NotContains(t, output, "--target")
		return output
	}

	// A failed request prints the error code as the server sent it, and a
	// plan's failure names an environment the server listed. The database
	// and the operation are the CLI's own, and the client cleans the message
	// when it reads the answer.
	renderers["plan request failure"] = func(t *testing.T) string {
		apiErr := &client.APIError{Status: http.StatusConflict, ErrorCode: hostileServerText, Message: "refused"}
		return captureOutput(t, func() {
			require.True(t, outputPlanRequestError("orders", hostileServerText, apiErr))
		})
	}
	renderers["schema pull failure"] = func(t *testing.T) string {
		return captureOutput(t, func() {
			templates.WriteSchemaPullFailure(templates.SchemaPullFailure{
				Operation: "Pull", Database: "orders", Environment: "staging",
				Status: http.StatusTooManyRequests, ErrorCode: hostileServerText, Message: "rate limited",
			})
		})
	}

	// Environments the server lists head their plans: one section each when
	// the plans differ, and one combined heading when they match.
	renderers["environments with different plans"] = func(t *testing.T) string {
		return captureOutput(t, func() {
			outputMultiEnvPlanResult(map[string]*apitypes.PlanResponse{
				"staging":         hostilePlan("spirit", false, false, nil),
				hostileServerText: hostilePlan("spirit", true, false, nil),
			}, "orders", "schema")
		})
	}
	renderers["environments with the same plan"] = func(t *testing.T) string {
		plan := hostilePlan("spirit", false, false, nil)
		return captureOutput(t, func() {
			outputMultiEnvPlanResult(map[string]*apitypes.PlanResponse{
				"staging": plan, "production": plan, hostileServerText: plan,
			}, "orders", "schema")
		})
	}

	// The excluded namespaces include the live ones the plan reports.
	renderers["ignored namespaces"] = func(t *testing.T) string {
		return captureOutput(t, func() {
			templates.WriteIgnoredNamespaces([]string{hostileServerText, hostileServerText}, nil)
		})
	}

	renderers["lint"] = func(t *testing.T) string {
		warnings := *hostile[[]apitypes.LintViolationResponse]()
		for i := range warnings {
			warnings[i].Suggestion = hostileMultilineText
		}
		return captureOutput(t, func() { templates.WriteLintViolations(warnings, presentation.NamespaceScope{}) })
	}

	renderers["apply and rollback plan errors"] = func(t *testing.T) string {
		return captureOutput(t, func() {
			err := planErrorsRefusal("plan", []string{hostileMultilineText, hostileMultilineText}, OutputFormatInteractive)
			require.Error(t, err)
		})
	}

	renderers["cutover on a complete schema change"] = func(t *testing.T) string {
		tables := *hostile[[]*apitypes.TableProgressResponse]()
		for _, table := range tables {
			table.DDL = hostileMultilineText
		}
		server, _ := serveControlTestStub(t, controlTestStub{
			applyState:  state.Apply.Completed,
			controlPath: "/api/cutover",
			tables:      tables,
		})
		cmd := CutoverCmd{ControlFlags: controlTestFlags()}
		return captureOutput(t, func() {
			require.NoError(t, cmd.Run(t.Context(), &Globals{Endpoint: server.URL}))
		})
	}

	controlResults := map[string]func(err error) tea.Msg{
		"start":       func(err error) tea.Msg { return deployResultMsg{err: err} },
		"cutover":     func(err error) tea.Msg { return cutoverResultMsg{err: err} },
		"stop":        func(err error) tea.Msg { return stopResultMsg{err: err} },
		"skip-revert": func(err error) tea.Msg { return stopResultMsg{err: err} },
	}
	controlErrors := map[string]func() error{
		"error": func() error { return errors.New(hostileServerText) },
		"refusal": func() error {
			return &client.APIError{Status: http.StatusConflict, ErrorCode: apitypes.ErrCodeAlreadyFinished, Message: hostileServerText}
		},
		"change gate refusal": func() error {
			apiErr := hostile[client.APIError]()
			apiErr.Status = http.StatusConflict
			apiErr.ErrorCode = apitypes.ErrCodeChangeGateRefused
			return apiErr
		},
	}
	for operation, result := range controlResults {
		for kind, controlErr := range controlErrors {
			renderers["watch "+operation+" "+kind] = func(t *testing.T) string {
				// The watch shows a result under the schema change it follows,
				// so it has read the change's progress first; a stopped
				// change's view prints the error it holds.
				model := NewWatchModel("http://localhost:8080", "orders", "staging", true)
				m, _ := model.Update(parseProgressResult(&apitypes.ProgressResponse{
					ApplyID: "apply-1", Database: "orders", Environment: "staging", State: state.Apply.Stopped,
				}))
				m, _ = m.Update(result(controlErr()))
				return m.View().Content
			}
		}
	}

	renderers["progress retry warning"] = func(t *testing.T) string {
		return captureStderr(t, func() {
			printProgressRetry(progressRetry{err: errors.New(hostileServerText), attempt: 1, wait: time.Second, cappedFrom: time.Hour})
		})
	}

	renderers["locks"] = func(t *testing.T) string {
		endpoint := serveHostileJSON(t, "/api/locks", hostile[struct {
			Locks []*client.LockInfo `json:"locks"`
		}]())
		return captureOutput(t, func() {
			require.NoError(t, (&LocksCmd{}).Run(&Globals{Endpoint: endpoint}))
		})
	}

	for name, hasMore := range map[string]bool{"plans": false, "plans truncated": true} {
		renderers[name] = func(t *testing.T) string {
			response := hostile[apitypes.PlansResponse]()
			response.StartingAfter = ""
			response.HasMore = hasMore
			// A count above zero prints its change operation.
			for _, plan := range response.Plans {
				for op := range plan.ChangeCounts {
					plan.ChangeCounts[op] = 2
				}
			}
			endpoint := serveHostileJSON(t, "/api/plans", response)
			return captureOutput(t, func() {
				require.NoError(t, (&PlansCmd{}).Run(&Globals{Endpoint: endpoint}))
			})
		}
	}

	renderers["logs"] = func(t *testing.T) string {
		entries := *hostile[[]*client.LogEntry]()
		return captureOutput(t, func() { printLogs(entries) })
	}

	for name, render := range renderers {
		t.Run(name, func(t *testing.T) {
			assertTerminalSafe(t, render(t))
		})
	}
}
