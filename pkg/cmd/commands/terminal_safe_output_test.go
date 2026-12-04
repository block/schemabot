package commands

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"regexp"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/cmd/client"
	"github.com/block/schemabot/pkg/cmd/internal/templates"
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

// assertNoServerControlRunes checks that the only escapes in output are the
// CLI's own colors, and that the hostile text reached the output, cleaned, so
// the check is not passing on output that never showed it.
func assertNoServerControlRunes(t *testing.T, output string) {
	t.Helper()
	plain := cliColorPattern.ReplaceAllString(output, "")
	assert.Contains(t, plain, "]8;;evil", "the rendering showed none of the server's text")
	for _, control := range []string{"\x1b", "\x07", "\r", "\u009b", "\u202e"} {
		assert.NotContains(t, plain, control)
	}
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
		Diff:      hostileServerText,
	}})
	require.NoError(t, err)
	return map[string]string{
		"status_detail":                        hostileServerText,
		"deploy_request_url":                   hostileServerText,
		"existing_branch":                      hostileServerText,
		"revert_expires_at":                    hostileServerText,
		apitypes.ProgressStepMetadataKey:       "1",
		apitypes.ProgressStepsTotalMetadataKey: "1",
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
// in: the only escapes left in the output are the CLI's own colors. The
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
					assertNoServerControlRunes(t, output)
				})
				t.Run("watch "+name, func(t *testing.T) {
					result := hostileProgress(t, applyState, sharded, operations)
					m, _ := NewWatchModel("http://localhost:8080", "", "", false).Update(parseProgressResult(result))
					assertNoServerControlRunes(t, m.View())
				})
				t.Run("watch with its apply ID "+name, func(t *testing.T) {
					result := hostileProgress(t, applyState, sharded, operations)
					model := NewWatchModel("http://localhost:8080", "", hostileServerText, false)
					model.applyID = hostileServerText
					m, _ := model.Update(parseProgressResult(result))
					assertNoServerControlRunes(t, m.View())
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
				assertNoServerControlRunes(t, output)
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
		assertNoServerControlRunes(t, output)
	})

	t.Run("databases", func(t *testing.T) {
		result := hostile[apitypes.DatabaseListResponse]()
		var output bytes.Buffer
		require.NoError(t, writeDatabaseList(&output, result, ""))
		assertNoServerControlRunes(t, output.String())
	})

	for _, activeState := range []string{"", state.Apply.WaitingForCutover} {
		t.Run("active schema change "+activeState, func(t *testing.T) {
			active := hostile[client.ActiveSchemaChange]()
			if activeState != "" {
				active.State = activeState
			}
			output := captureOutput(t, func() {
				err := refuseActiveSchemaChange("orders", "staging", false, func() (*client.ActiveSchemaChange, error) {
					return active, nil
				})
				require.Error(t, err)
			})
			assertNoServerControlRunes(t, output)
		})
	}

	t.Run("stored plan header", func(t *testing.T) {
		result := hostile[apitypes.StoredPlanResponse]()
		result.PullRequest = 0
		output := captureOutput(t, func() {
			writeStoredPlanHeader(result)
		})
		require.NotEmpty(t, output)
		assertNoServerControlRunes(t, output)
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
			assertNoServerControlRunes(t, output.String())
		})
	}

	hostileStorageReport := func() *apitypes.StorageSchemaReport {
		report := hostile[apitypes.StorageSchemaReport]()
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
			assertNoServerControlRunes(t, output)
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
		assertNoServerControlRunes(t, output)
	})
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
			assertNoServerControlRunes(t, output)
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
