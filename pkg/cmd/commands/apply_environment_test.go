package commands

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/cmd/client"
	"github.com/block/schemabot/pkg/cmd/cliname"
	"github.com/block/schemabot/pkg/cmd/internal/templates"
	"github.com/block/schemabot/pkg/state"
)

// routeEnvironment records the routing flags of a CLI that picks its server by
// environment: the run was routed to env, as a wrapper records it.
func routeEnvironment(t *testing.T, spelling, env string) {
	t.Helper()
	cliname.SetRoute(cliname.Flag{Name: spelling, Value: env})
	t.Cleanup(func() { cliname.SetRoute() })
}

// unknownApplyServer answers every request the way a server with no record of
// the apply does.
func unknownApplyServer(t *testing.T) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		_, err := w.Write([]byte(`{"error":"apply not found","error_code":"not_found"}`))
		assert.NoError(t, err)
	}))
	t.Cleanup(server.Close)
	return server
}

// An operator whose CLI routed this run to staging asks for an apply that ran
// in development. Status, logs, and progress each say the apply isn't in
// staging and how to reach another environment, instead of a bare absence.
func TestApplyReadsNameTheEnvironmentTheyCheckedWhenTheApplyIsNotThere(t *testing.T) {
	routeEnvironment(t, "-e", "staging")
	server := unknownApplyServer(t)
	g := &Globals{Endpoint: server.URL}

	runs := map[string]func() error{
		"status": func() error { return (&StatusCmd{ApplyIDArg: controlTestApplyID, JSON: true}).Run(g) },
		"logs": func() error {
			return (&LogsCmd{ApplyIDArg: controlTestApplyID, Limit: 10, JSON: true}).Run(t.Context(), g)
		},
		"progress": func() error {
			return (&ProgressCmd{ControlFlags: ControlFlags{ApplyID: controlTestApplyID}, Watch: true}).Run(t.Context(), g)
		},
	}
	for name, run := range runs {
		t.Run(name, func(t *testing.T) {
			err := run()

			var notFound *NotFoundError
			require.ErrorAs(t, err, &notFound)
			assert.Equal(t, "apply "+controlTestApplyID+" isn't in staging; it may have run in another environment. "+
				"Rerun with -e <environment>.", err.Error())
			assert.Equal(t, 1, ExitCodeFor(err))
		})
	}
}

// The example in the rerun hint is an environment the CLI is configured for
// other than the one already checked, since repeating the checked one would
// repeat the lookup that just failed. With no other to offer, the hint gives
// the flag alone.
func TestApplyNotFoundExampleDiffersFromTheCheckedEnvironment(t *testing.T) {
	checkedPrefix := "apply " + controlTestApplyID + " isn't in development; it may have run in another environment. "
	for name, tc := range map[string]struct {
		configured []string
		want       string
	}{
		"skips the checked environment": {
			configured: []string{"development", "staging"},
			want:       "Rerun with -e <environment>, for example schemabot status " + controlTestApplyID + " -e staging",
		},
		"skips it in any case": {
			configured: []string{"Development", "production"},
			want:       "Rerun with -e <environment>, for example schemabot status " + controlTestApplyID + " -e production",
		},
		"only the checked environment is known": {configured: []string{"development"}, want: "Rerun with -e <environment>."},
		"no environments are known":             {want: "Rerun with -e <environment>."},
	} {
		t.Run(name, func(t *testing.T) {
			routeEnvironment(t, "-e", "development")
			cliname.SetEnvironments(tc.configured...)
			t.Cleanup(func() { cliname.SetEnvironments() })

			err := applyNotFound(controlTestApplyID)

			var notFound *NotFoundError
			require.ErrorAs(t, err, &notFound)
			assert.Equal(t, checkedPrefix+tc.want, err.Error())
		})
	}
}

// A CLI with no environment routing has one server per run, so -e would not
// change where the apply is looked up. The absence says so, and sends the
// operator to the applies the server lists, rather than naming an environment
// nothing checked.
func TestApplyReadsDoNotNameAnEnvironmentTheCLIDidNotRouteOn(t *testing.T) {
	server := unknownApplyServer(t)

	err := (&LogsCmd{ApplyIDArg: controlTestApplyID, Environment: "staging", Limit: 10}).Run(t.Context(), &Globals{Endpoint: server.URL})

	var notFound *NotFoundError
	require.ErrorAs(t, err, &notFound)
	assert.Equal(t, `no schema change found for apply "`+controlTestApplyID+`" on this server; check the ID against the applies schemabot status lists`, err.Error())
}

// An operator runs progress for a development apply without -e. The watcher
// opens on the environment the server reports for the apply, so its control
// keys and the resume hint name development, and the command never errors for
// the missing flag. An explicit -e stays as typed.
func TestProgressWithoutAnEnvironmentWatchesInTheEnvironmentTheApplyRanIn(t *testing.T) {
	watches := stubControlWatch(t)
	server, _ := serveControlTestStub(t, controlTestStub{applyState: state.Apply.Running, environment: "development"})

	cmd := ProgressCmd{ControlFlags: ControlFlags{ApplyID: controlTestApplyID}, Watch: true}
	_, err := runControlCmd(server.URL, withCommandContext(t, cmd.Run))
	require.NoError(t, err)
	assert.Equal(t, []controlWatch{{server.URL, controlTestApplyID, "development", true}}, *watches)

	*watches = nil
	cmd = ProgressCmd{ControlFlags: ControlFlags{ApplyID: controlTestApplyID, Environment: "staging"}, Watch: true}
	_, err = runControlCmd(server.URL, withCommandContext(t, cmd.Run))
	require.NoError(t, err)
	assert.Equal(t, []controlWatch{{server.URL, controlTestApplyID, "staging", true}}, *watches)
}

// An operator runs each control command with an apply ID and no -e. The
// command changes the apply, so it still refuses to guess, and the refusal
// names the environment the apply ran in and the flag to add. Nothing is sent
// to the control endpoint.
func TestControlCommandsWithoutAnEnvironmentNameTheEnvironmentTheApplyRanIn(t *testing.T) {
	flags := ControlFlags{ApplyID: controlTestApplyID}
	commands := map[string]struct {
		path string
		run  func(*Globals) error
	}{
		"stop":        {"/api/stop", (&StopCmd{ControlFlags: flags}).Run},
		"cancel":      {"/api/cancel", (&CancelCmd{ControlFlags: flags, AutoApprove: true}).Run},
		"start":       {"/api/start", withCommandContext(t, (&StartCmd{ControlFlags: flags}).Run)},
		"release":     {"/api/release", withCommandContext(t, (&ReleaseCmd{ControlFlags: flags}).Run)},
		"cutover":     {"/api/cutover", withCommandContext(t, (&CutoverCmd{ControlFlags: flags}).Run)},
		"revert":      {"/api/revert", (&RevertCmd{ControlFlags: flags}).Run},
		"skip-revert": {"/api/skip-revert", (&SkipRevertCmd{ControlFlags: flags}).Run},
		"rollback":    {"/api/rollback", withCommandContext(t, (&RollbackCmd{ApplyID: controlTestApplyID}).Run)},
	}
	for name, tc := range commands {
		t.Run(name, func(t *testing.T) {
			server, requests := serveControlTestStub(t, controlTestStub{
				applyState: state.Apply.Running, controlPath: tc.path, environment: "development",
			})

			_, err := runControlCmd(server.URL, tc.run)

			require.Error(t, err)
			assert.Equal(t, "--environment is required: apply "+controlTestApplyID+" ran in development. Rerun with -e development", err.Error())
			assert.Empty(t, *requests)
		})
	}
}

// When the apply can't be read, the refusal still names the flag and where to
// find the environment. When the server has no such apply it says so, rather
// than asking for an environment that would not help.
func TestControlEnvironmentRequiredWhenTheApplyCannotBeRead(t *testing.T) {
	t.Run("server error", func(t *testing.T) {
		server, _ := serveControlTestStub(t, controlTestStub{applyState: state.Apply.Running, progressStatus: http.StatusBadGateway})

		_, err := resolveControlFlags(server.URL, "", controlTestApplyID, "")

		require.Error(t, err)
		assert.Equal(t, "--environment is required. Rerun with -e set to the environment apply "+controlTestApplyID+" ran in; schemabot status "+controlTestApplyID+" shows it", err.Error())
	})

	t.Run("no such apply", func(t *testing.T) {
		server := unknownApplyServer(t)

		_, err := resolveControlFlags(server.URL, "", controlTestApplyID, "")

		var notFound *NotFoundError
		require.ErrorAs(t, err, &notFound)
	})

	t.Run("apply with no environment on record", func(t *testing.T) {
		server, _ := serveControlTestStub(t, controlTestStub{applyState: state.Apply.Running})

		_, err := resolveControlFlags(server.URL, "", controlTestApplyID, "")

		require.Error(t, err)
		assert.Contains(t, err.Error(), "--environment is required. Rerun with -e set to the environment")
	})
}

var environmentFlag = regexp.MustCompile(`(^|\s)(-e|--environment)(\s|=)`)

// A CLI that routes on -e records the environment of the run, and every hint
// that names an environment of its own must not name it a second time, in
// either spelling the CLI accepts.
func TestHintsNameTheEnvironmentOnce(t *testing.T) {
	for _, spelling := range []string{"-e", "--environment"} {
		t.Run(spelling, func(t *testing.T) {
			routeEnvironment(t, spelling, "development")
			model := NewWatchModel("http://schemabot.test", "orders", "development", true)
			model.applyID = "apply-7c2e"
			stopped := captureStdout(func() {
				templates.WriteStopSuccess(templates.StopData{Database: "orders", Environment: "development", ApplyID: "apply-7c2e"})
			})
			started := captureStdout(func() { templates.WriteStartNoWatch("apply-7c2e", "orders", "development") })
			refusal, ok := stopUnsupportedRefusal(&client.APIError{ErrorCode: apitypes.ErrCodeStopUnsupportedCancel}, "apply-7c2e", "development")
			require.True(t, ok)

			hints := map[string]string{
				"progress command":   templates.ProgressCommand("apply-7c2e", "development"),
				"control command":    templates.ControlCommand("start", "apply-7c2e", "development"),
				"resume hint":        resumeWatchHint("apply-7c2e", "development"),
				"stopped notice":     progressStoppedMessage("apply-7c2e", "development"),
				"exit context":       formatExitContext("apply-7c2e", "", "development"),
				"ended exit context": formatEndedExitContext("apply-7c2e", "", "development"),
				"status command":     model.statusCommand(),
				"detached view":      model.detachedView(),
				"stop success":       stopped,
				"start no watch":     started,
				"stop refusal":       refusal,
			}
			for name, hint := range hints {
				commands := 0
				for line := range strings.SplitSeq(hint, "\n") {
					found := len(environmentFlag.FindAllString(line, -1))
					assert.LessOrEqual(t, found, 1, "%s names the environment once per command: %q", name, line)
					commands += found
				}
				assert.Positive(t, commands, "%s names the environment: %q", name, hint)
			}
		})
	}
}

// environmentServer serves one apply that ran in development: its progress,
// and its logs, which name no environment.
func environmentServer(t *testing.T) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		var body any
		switch r.URL.Path {
		case "/api/progress/apply/" + controlTestApplyID:
			body = apitypes.ProgressResponse{
				State: state.Apply.Completed, Database: "orders", ApplyID: controlTestApplyID, Environment: "development",
			}
		case "/api/logs":
			body = apitypes.LogsResponse{ApplyID: controlTestApplyID, Logs: []*apitypes.LogEntry{}}
		default:
			w.WriteHeader(http.StatusNotFound)
			body = apitypes.ErrorResponse{Error: "unexpected request"}
		}
		assert.NoError(t, json.NewEncoder(w).Encode(body))
	}))
	t.Cleanup(server.Close)
	return server
}

// An operator names -e staging for an apply that ran in development, on a
// server that holds every environment. Status, logs, and progress still show
// the apply, and one line on stderr says it ran elsewhere. A matching -e, in
// any case, and no -e add nothing. The JSON that carries the environment adds
// no line.
func TestApplyReadsSayWhenTheNamedEnvironmentIsNotTheOneTheApplyRanIn(t *testing.T) {
	server := environmentServer(t)
	g := &Globals{Endpoint: server.URL}
	mismatch := controlTestApplyID + " ran in development, not staging; showing it anyway.\n"

	reads := map[string]func(environment string, json bool) error{
		"status": func(environment string, json bool) error {
			return (&StatusCmd{ApplyIDArg: controlTestApplyID, Environment: environment, JSON: json}).Run(g)
		},
		"logs": func(environment string, json bool) error {
			return (&LogsCmd{ApplyIDArg: controlTestApplyID, Environment: environment, Limit: 10, JSON: json}).Run(t.Context(), g)
		},
		"progress": func(environment string, json bool) error {
			stubNoTerminal(t)
			stubControlWatch(t)
			return (&ProgressCmd{ControlFlags: ControlFlags{ApplyID: controlTestApplyID, Environment: environment}, Watch: !json, JSON: json}).Run(t.Context(), g)
		},
	}
	for name, read := range reads {
		stderrOf := func(environment string, json bool) string {
			var err error
			noted := captureStderr(t, func() {
				captureStdout(func() { err = read(environment, json) })
			})
			require.NoError(t, err)
			return noted
		}
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, mismatch, stderrOf("staging", false), "a different environment is named")
			assert.Equal(t, strings.Replace(mismatch, "not staging", "not Staging", 1), stderrOf("Staging", false), "the line repeats the name as typed")
			assert.Empty(t, stderrOf("development", false), "the environment matches")
			assert.Empty(t, stderrOf("Development", false), "the environment matches in any case")
			assert.Empty(t, stderrOf("", false), "no environment is named")
		})
	}

	t.Run("json that names the environment adds no line", func(t *testing.T) {
		for _, name := range []string{"status", "progress"} {
			noted := captureStderr(t, func() {
				captureStdout(func() { require.NoError(t, reads[name]("staging", true)) })
			})
			assert.Empty(t, noted, name)
		}
	})
}

// An operator watches an apply and the first progress read fails transiently.
// The read goes through the progress poller, so it is retried instead of
// ending the command, and the watcher opens on the environment the retried
// read reports. A snapshot, which does not watch, makes one request and
// reports the failure.
func TestProgressRetriesATransientFirstReadWhenWatching(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if requests.Add(1) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		assert.NoError(t, json.NewEncoder(w).Encode(apitypes.ProgressResponse{
			State: state.Apply.Running, Database: "orders", ApplyID: controlTestApplyID, Environment: "development",
		}))
	}))
	t.Cleanup(server.Close)
	previous := newWatchPoller
	newWatchPoller = func(ctx context.Context, endpoint, applyID, environment string) *progressPoller {
		poller := previous(ctx, endpoint, applyID, environment)
		poller.sleep = func(time.Duration) {}
		return poller
	}
	t.Cleanup(func() { newWatchPoller = previous })
	watches := stubControlWatch(t)

	t.Run("watch", func(t *testing.T) {
		cmd := ProgressCmd{ControlFlags: ControlFlags{ApplyID: controlTestApplyID}, Watch: true}
		var err error
		retried := captureStderr(t, func() {
			captureStdout(func() { err = cmd.Run(t.Context(), &Globals{Endpoint: server.URL}) })
		})

		require.NoError(t, err)
		assert.Equal(t, int32(2), requests.Load())
		assert.Contains(t, retried, "Progress unavailable (attempt 1/")
		assert.Equal(t, []controlWatch{{server.URL, controlTestApplyID, "development", true}}, *watches)
	})

	t.Run("snapshot", func(t *testing.T) {
		requests.Store(0)
		cmd := ProgressCmd{ControlFlags: ControlFlags{ApplyID: controlTestApplyID}, Watch: false}
		var err error
		captureStdout(func() { err = cmd.Run(t.Context(), &Globals{Endpoint: server.URL}) })

		require.Error(t, err)
		assert.Equal(t, int32(1), requests.Load())
	})
}

// An operator runs each control command with -e for an apply ID the server has
// no record of, with and without -o json. Every command answers as status
// does, with the clean not-found line and the not_found code, instead of the
// wrapped read failure that repeats the ID.
func TestControlCommandsSayAnUnknownApplyIsNotFound(t *testing.T) {
	server := unknownApplyServer(t)
	flags := ControlFlags{ApplyID: controlTestApplyID, Environment: "staging"}
	commands := map[string]func(*Globals) error{
		"stop":        (&StopCmd{ControlFlags: flags}).Run,
		"stop json":   (&StopCmd{ControlFlags: flags, JSON: true}).Run,
		"cancel":      (&CancelCmd{ControlFlags: flags, AutoApprove: true}).Run,
		"cancel json": (&CancelCmd{ControlFlags: flags, AutoApprove: true, JSON: true}).Run,
		"start":       withCommandContext(t, (&StartCmd{ControlFlags: flags}).Run),
		"release":     withCommandContext(t, (&ReleaseCmd{ControlFlags: flags}).Run),
		"cutover":     withCommandContext(t, (&CutoverCmd{ControlFlags: flags}).Run),
		"revert":      (&RevertCmd{ControlFlags: flags}).Run,
		"skip-revert": (&SkipRevertCmd{ControlFlags: flags}).Run,
		"rollback":    withCommandContext(t, (&RollbackCmd{ApplyID: controlTestApplyID, Environment: "staging"}).Run),
	}
	want := `no schema change found for apply "` + controlTestApplyID + `" on this server; check the ID against the applies schemabot status lists`
	for name, run := range commands {
		t.Run(name, func(t *testing.T) {
			_, err := runControlCmd(server.URL, run)

			var notFound *NotFoundError
			require.ErrorAs(t, err, &notFound)
			assert.Equal(t, want, err.Error())
			assert.Equal(t, apitypes.ErrCodeNotFound, notFound.ErrorCode())
		})
	}
}

// An operator rolls back an apply that exists, and the server answers the plan
// request with a not_found about something other than the apply. The command
// reports the server's answer as it came, not that the apply is unknown.
func TestRollbackReportsANotFoundThatIsNotTheApply(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/progress/apply/" + controlTestApplyID:
			assert.NoError(t, json.NewEncoder(w).Encode(apitypes.ProgressResponse{
				State: state.Apply.Completed, Database: "orders", ApplyID: controlTestApplyID, Environment: "staging",
			}))
		case "/api/rollback/plan":
			w.WriteHeader(http.StatusNotFound)
			assert.NoError(t, json.NewEncoder(w).Encode(apitypes.ErrorResponse{Error: "database orders not found", ErrorCode: apitypes.ErrCodeNotFound}))
		default:
			w.WriteHeader(http.StatusInternalServerError)
		}
	}))
	t.Cleanup(server.Close)

	run := withCommandContext(t, (&RollbackCmd{ApplyID: controlTestApplyID, Environment: "staging"}).Run)
	_, err := runControlCmd(server.URL, run)

	require.Error(t, err)
	var notFound *NotFoundError
	assert.False(t, errors.As(err, &notFound), "the apply exists, so its absence is not reported")
	assert.Contains(t, err.Error(), "database orders not found")
}

// A server that predates the not_found answer rejects a rollback plan for an
// unknown apply with a plain 400 and no code. The CLI reads the apply, finds it
// missing, and still prints the clean not-found line with the not_found code.
func TestRollbackSaysAnUnknownApplyIsNotFoundWhenTheServerRejectsItWithoutACode(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/progress/apply/" + controlTestApplyID:
			w.WriteHeader(http.StatusNotFound)
			assert.NoError(t, json.NewEncoder(w).Encode(apitypes.ErrorResponse{Error: "apply not found", ErrorCode: apitypes.ErrCodeNotFound}))
		case "/api/rollback/plan":
			w.WriteHeader(http.StatusBadRequest)
			assert.NoError(t, json.NewEncoder(w).Encode(apitypes.ErrorResponse{Error: "rollback plan rejected: apply not found: " + controlTestApplyID}))
		default:
			w.WriteHeader(http.StatusInternalServerError)
		}
	}))
	t.Cleanup(server.Close)

	run := withCommandContext(t, (&RollbackCmd{ApplyID: controlTestApplyID, Environment: "staging"}).Run)
	_, err := runControlCmd(server.URL, run)

	var notFound *NotFoundError
	require.ErrorAs(t, err, &notFound)
	assert.Equal(t, `no schema change found for apply "`+controlTestApplyID+`" on this server; check the ID against the applies schemabot status lists`, err.Error())
	assert.Equal(t, apitypes.ErrCodeNotFound, notFound.ErrorCode())
}
