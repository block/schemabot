//go:build darwin || linux

package localruntime

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const testDeadline = 10 * time.Second

// TestMain hosts an actual detached child to exercise inherited leases and
// control transport independently of database bootstrap. Real engines are
// covered in integration/localruntime.
func TestMain(m *testing.M) {
	if len(os.Args) == 7 && os.Args[1] == "local" && os.Args[2] == "managed" {
		err := Run(context.Background(), os.Args[4], os.Args[6], func(ctx context.Context, config, token string, ready func(string, PrepareConfig) error) error {
			data, err := ReadPrivate(config)
			if err != nil {
				return err
			}
			if string(data) == "relative" {
				marker, err := os.ReadFile("proof")
				if err != nil {
					return err
				}
				if string(marker) != "runtime" {
					return fmt.Errorf("unexpected runtime directory")
				}
			}
			if strings.HasPrefix(string(data), "fail:") {
				fmt.Fprintln(os.Stderr, "loading configuration")
				return fmt.Errorf("parse config file: %s", strings.TrimPrefix(string(data), "fail:"))
			}
			if string(data) == "starting" {
				<-ctx.Done()
				return nil
			}
			var lc net.ListenConfig
			listener, err := lc.Listen(ctx, "tcp", "127.0.0.1:0")
			if err != nil {
				return err
			}
			var healthCalls atomic.Int32
			// An "idle" file in the runtime directory makes an "idle-exit"
			// runtime stop the way one does for being idle: it refuses the
			// next request, then exits cleanly. The file is consumed, so the
			// runtime that replaces it stays up.
			idleExit := make(chan struct{})
			var idleOnce sync.Once
			server := &http.Server{ReadHeaderTimeout: time.Second, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Authorization") != "Bearer "+token {
					w.WriteHeader(http.StatusUnauthorized)
					return
				}
				if string(data) == "idle-exit" {
					if err := os.Remove("idle"); err == nil {
						idleOnce.Do(func() { close(idleExit) })
						w.WriteHeader(http.StatusServiceUnavailable)
						return
					}
				}
				if string(data) == "degraded" || (string(data) == "warming" && healthCalls.Add(1) < 3) {
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}
				w.WriteHeader(http.StatusOK)
			})}
			go func() {
				if err := server.Serve(listener); err != nil && err != http.ErrServerClosed {
					fmt.Fprintln(os.Stderr, err)
				}
			}()
			if err := ready("http://"+listener.Addr().String(), func(data []byte, _ map[string]map[string]string) (func(), error) {
				if string(data) == "reject" {
					return nil, fmt.Errorf("invalid config")
				}
				return func() {}, nil
			}); err != nil {
				return err
			}
			select {
			case <-ctx.Done():
			case <-idleExit:
			}
			return server.Close()
		})
		if err != nil {
			// Like the CLI's main, report the error in color after Run returns,
			// which is after the lease is released.
			fmt.Fprintln(os.Stderr, "\x1b[31mError: "+err.Error()+"\x1b[0m")
			os.Exit(1)
		}
		os.Exit(0)
	}
	os.Exit(m.Run())
}

func testManager(t *testing.T, config string) Manager {
	t.Helper()
	dir := t.TempDir()
	require.NoError(t, os.Chmod(dir, 0700))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "runtime.yaml"), []byte(config), 0600))
	binary, err := os.Executable()
	require.NoError(t, err)
	manager := Manager{Dir: dir, Binary: binary, Version: "test"}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), testDeadline)
		defer cancel()
		require.NoError(t, manager.Stop(ctx))
	})
	return manager
}

// Concurrent callers share a detached process and its verified identity. An
// explicit stop releases ownership; inspection alone never restarts the child.
func TestConcurrentReuse(t *testing.T) {
	manager := testManager(t, "ready")
	ctx, cancel := context.WithTimeout(t.Context(), testDeadline)
	defer cancel()
	type outcome struct {
		connection Connection
		err        error
	}
	results := make(chan outcome, 8)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() { c, err := manager.Ensure(ctx); results <- outcome{c, err} })
	}
	wg.Wait()
	close(results)
	generation := ""
	pid := 0
	for result := range results {
		require.NoError(t, result.err)
		assert.Equal(t, "ready", result.connection.State)
		if generation == "" {
			generation = result.connection.Generation
			pid = result.connection.PID
		}
		assert.Equal(t, generation, result.connection.Generation)
		assert.Equal(t, pid, result.connection.PID)
	}
	require.NoError(t, manager.Stop(ctx))
	r, err := manager.Status(ctx)
	require.NoError(t, err)
	assert.Equal(t, "stopped", r.State)
	next, err := manager.Ensure(ctx)
	require.NoError(t, err)
	assert.NotEqual(t, generation, next.Generation)
}

// Dependency failure and configuration changes must not replace a live child.
func TestRefusesMismatchAndDegraded(t *testing.T) {
	for _, config := range []string{"ready", "degraded"} {
		t.Run(config, func(t *testing.T) {
			manager := testManager(t, config)
			ctx, cancel := context.WithTimeout(t.Context(), testDeadline)
			defer cancel()
			_, err := manager.Ensure(ctx)
			if config == "degraded" {
				require.ErrorContains(t, err, "degraded")
			} else {
				require.NoError(t, err)
			}
			inspectCtx, cancelInspect := context.WithTimeout(t.Context(), testDeadline)
			defer cancelInspect()
			original, err := manager.Status(inspectCtx)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(filepath.Join(manager.Dir, "runtime.yaml"), []byte("changed"), 0600))
			_, err = manager.Ensure(inspectCtx)
			require.ErrorContains(t, err, "configuration differs")
			require.NoError(t, inspectCtx.Err(), "persistent drift must fail before the caller deadline")
			statusCtx, cancelStatus := context.WithTimeout(t.Context(), testDeadline)
			defer cancelStatus()
			after, err := manager.Status(statusCtx)
			require.NoError(t, err)
			assert.Equal(t, original.Generation, after.Generation)
			assert.Equal(t, config, after.State)
		})
	}
}

// A caller timing out during bootstrap leaves a tracked child whose control
// endpoint can still report starting and accept a graceful stop.
func TestStartupDeadlinePreservesChild(t *testing.T) {
	manager := testManager(t, "starting")
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	_, err := manager.Ensure(ctx)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	inspectCtx, cancelInspect := context.WithTimeout(t.Context(), testDeadline)
	defer cancelInspect()
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		r, err := manager.Status(inspectCtx)
		if assert.NoError(c, err) {
			assert.Equal(c, "starting", r.State)
			assert.NotEmpty(c, r.Control)
		}
	}, testDeadline, pollInterval)
	require.NoError(t, manager.Stop(inspectCtx))
}

// The child rejects unauthenticated control and stale process generations.
// A crash releases the lifetime lock and permits a fresh, separately identified
// process. Changing the selected binary never restarts a live one: a caller
// that needs its own build is refused with the runtime's name, and an API
// caller connects to the other build's runtime and is told so.
func TestIdentityAndCrashRecovery(t *testing.T) {
	manager := testManager(t, "ready")
	ctx, cancel := context.WithTimeout(t.Context(), testDeadline)
	defer cancel()
	connection, err := manager.Ensure(ctx)
	require.NoError(t, err)
	for _, token := range []string{"", "wrong"} {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, connection.Control+"/stop", nil)
		require.NoError(t, err)
		req.Header.Set("Authorization", "Bearer "+token)
		resp, err := controlClient.Do(req)
		require.NoError(t, err)
		assert.Equal(t, http.StatusUnauthorized, resp.StatusCode)
		require.NoError(t, resp.Body.Close())
	}
	stale := connection.Record
	stale.Generation = "old-generation"
	require.ErrorContains(t, manager.call(ctx, stale, connection.Token, http.MethodPost, "/stop", nil), "409")
	changedBinary := filepath.Join(t.TempDir(), "other-binary")
	require.NoError(t, os.WriteFile(changedBinary, []byte("different"), 0600))
	changed := manager
	changed.Binary = changedBinary
	_, err = changed.Ensure(ctx)
	other, ok := errors.AsType[*OtherBuildError](err)
	require.True(t, ok, "a caller that needs its own build is refused: %v", err)
	assert.Equal(t, filepath.Base(manager.Dir), other.ID)
	assert.Equal(t, "test", other.RuntimeVersion)
	assert.Equal(t, "test", other.Version)
	assert.Equal(t, "schemabot local stop "+other.ID, StopCommand("schemabot", other.ID))
	_, err = changed.UpdateConfig(func(data []byte) ([]byte, error) { return append(data, []byte("-added")...), nil }, map[string]map[string]string{})
	refused, ok := errors.AsType[*OtherBuildError](err)
	require.True(t, ok, "a configuration change from another build is refused with the runtime's name: %v", err)
	assert.Equal(t, other.ID, refused.ID)
	changed.AcceptOtherBuild = true
	reused, err := changed.Ensure(ctx)
	require.NoError(t, err)
	assert.True(t, reused.OtherBuild, "the connection says the runtime runs another build")
	assert.Equal(t, connection.Generation, reused.Generation, "the other build's runtime is reused, not restarted")
	assert.Equal(t, connection.Endpoint, reused.Endpoint)
	current, err := manager.Ensure(ctx)
	require.NoError(t, err)
	assert.False(t, current.OtherBuild)
	same, err := manager.Status(ctx)
	require.NoError(t, err)
	assert.Equal(t, connection.Generation, same.Generation)
	child, err := os.FindProcess(connection.PID)
	require.NoError(t, err)
	require.NoError(t, child.Kill())
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		r, err := manager.Status(ctx)
		if assert.NoError(c, err) {
			assert.Equal(c, "stopped", r.State)
		}
	}, testDeadline, pollInterval)
	replacement, err := manager.Ensure(ctx)
	require.NoError(t, err)
	assert.NotEqual(t, connection.Generation, replacement.Generation)
}

// A different process on a stale control port cannot see the token or prove
// identity by copying public manifest fields into an unsigned response.
func TestStaleControlListenerCannotCaptureCredential(t *testing.T) {
	token := "private-runtime-credential"
	var sawToken atomic.Bool
	fake := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sawToken.Store(strings.Contains(fmt.Sprint(r.Header), token))
		w.Header().Set("Content-Type", "application/json")
		_, err := fmt.Fprint(w, `{"id":"sample","generation":"stale","binary":"binary","config":"config","state":"ready"}`)
		assert.NoError(t, err)
	}))
	defer fake.Close()
	var result Record
	err := (Manager{}).call(t.Context(), Record{ID: "sample", Generation: "stale", Binary: "binary", Config: "config", Control: fake.URL}, token, http.MethodGet, "/identity", &result)
	require.ErrorContains(t, err, "identity could not be verified")
	assert.False(t, sawToken.Load())
}

// Project working directories do not change how runtime-relative paths resolve.
func TestRuntimeUsesOwnDirectory(t *testing.T) {
	manager := testManager(t, "relative")
	require.NoError(t, os.WriteFile(filepath.Join(manager.Dir, "proof"), []byte("runtime"), 0600))
	ctx, cancel := context.WithTimeout(t.Context(), testDeadline)
	defer cancel()
	connection, err := manager.Ensure(ctx)
	require.NoError(t, err)
	assert.Equal(t, "ready", connection.State)
}

func TestEnsureWaitsForTransientDegradation(t *testing.T) {
	manager := testManager(t, "warming")
	ctx, cancel := context.WithTimeout(t.Context(), testDeadline)
	defer cancel()
	connection, err := manager.Ensure(ctx)
	require.NoError(t, err)
	require.Equal(t, "ready", connection.State)
	status, err := manager.Status(ctx)
	require.NoError(t, err)
	require.Equal(t, connection.Generation, status.Generation)
}

// A command that finds a running runtime as it stops for being idle starts a
// new one rather than report the clean exit as a failed start, so the command
// runs as if the runtime had stopped a moment sooner.
func TestEnsureReplacesARuntimeThatStopsWhileItChecks(t *testing.T) {
	manager := testManager(t, "idle-exit")
	ctx, cancel := context.WithTimeout(t.Context(), testDeadline)
	defer cancel()
	first, err := manager.Ensure(ctx)
	require.NoError(t, err)
	require.Equal(t, "ready", first.State)

	require.NoError(t, os.WriteFile(filepath.Join(manager.Dir, "idle"), nil, 0600))
	second, err := manager.Ensure(ctx)
	require.NoError(t, err)
	assert.Equal(t, "ready", second.State)
	assert.NotEqual(t, first.Generation, second.Generation, "the stopped runtime is replaced by a new start")
	assert.NoFileExists(t, filepath.Join(manager.Dir, "idle"), "the first runtime saw the request it refused")
}

// A child that exits before it is ready, such as on a configuration file it
// cannot parse, is reported with the reason it gave, so the reader does not
// have to open the runtime log to learn it. The child records the reason
// before it releases its lease, so the report is complete even though the
// colored line the CLI prints lands in the log afterwards, and each start
// reports only its own reason.
func TestEnsureReportsWhyTheRuntimeExitedDuringStartup(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.Chmod(dir, 0700))
	binary, err := os.Executable()
	require.NoError(t, err)
	manager := Manager{Dir: dir, Binary: binary, Version: "test"}
	ctx, cancel := context.WithTimeout(t.Context(), testDeadline)
	defer cancel()

	for _, field := range []string{"first_field", "validate_max_duration"} {
		require.NoError(t, os.WriteFile(filepath.Join(dir, "runtime.yaml"), []byte("fail:field "+field+" not found"), 0600))
		_, err = manager.Ensure(ctx)
		require.Error(t, err)
		assert.Equal(t, "local runtime exited during startup: parse config file: field "+field+" not found (full log: "+filepath.Join(dir, "runtime.log")+")", err.Error())
	}
}

// A start that a later start has already replaced reports no reason, since
// the reason in the manifest belongs to the other start, and points at the
// log instead.
func TestExitedDuringStartupIgnoresAnotherStartsFailure(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.Chmod(dir, 0700))
	manager := Manager{Dir: dir}
	require.NoError(t, writeJSON(filepath.Join(dir, "manifest.json"), Record{ID: filepath.Base(dir), Generation: "later", State: "failed", Failure: "parse config file: field later not found"}))

	err := manager.exitedDuringStartup("earlier")
	assert.Equal(t, "local runtime exited during startup; inspect "+filepath.Join(dir, "runtime.log"), err.Error())

	err = manager.exitedDuringStartup("later")
	assert.Equal(t, "local runtime exited during startup: parse config file: field later not found (full log: "+filepath.Join(dir, "runtime.log")+")", err.Error())
}

// A runtime that exited with an error reports that error in status once its
// lease is free, so an operator who missed the start's output still learns
// why it stopped. A clean exit, or a manifest that cannot be read, reports the
// state alone.
func TestStatusReportsWhyAStoppedRuntimeExited(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.Chmod(dir, 0700))
	manager := Manager{Dir: dir}
	id := filepath.Base(dir)

	require.NoError(t, writeJSON(filepath.Join(dir, "manifest.json"), Record{ID: id, Generation: "g", State: "failed", Failure: "parse config file: field later not found"}))
	r, err := manager.Status(t.Context())
	require.NoError(t, err)
	assert.Equal(t, Record{ID: id, Generation: "g", State: "stopped", Failure: "parse config file: field later not found"}, r)

	require.NoError(t, writeJSON(filepath.Join(dir, "manifest.json"), Record{ID: id, Generation: "g", State: "ready"}))
	r, err = manager.Status(t.Context())
	require.NoError(t, err)
	assert.Equal(t, Record{ID: id, State: "stopped"}, r)

	require.NoError(t, os.WriteFile(filepath.Join(dir, "manifest.json"), []byte("{"), 0600))
	r, err = manager.Status(t.Context())
	require.NoError(t, err)
	assert.Equal(t, Record{ID: id, State: "stopped"}, r)
}

// Run joins the errors that end it, such as a failed start and a failed
// shutdown, one per line. The recorded reason is one line that keeps the
// break between them.
func TestRecordFailureKeepsEachJoinedErrorApart(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.Chmod(dir, 0700))
	manager := Manager{Dir: dir}
	require.NoError(t, writeJSON(filepath.Join(dir, "manifest.json"), Record{ID: filepath.Base(dir), Generation: "g", State: "starting"}))

	manager.recordFailure("g", errors.Join(errors.New("ensure storage schema: refused"), errors.New("close control listener: closed")))

	r, err := manager.record()
	require.NoError(t, err)
	assert.Equal(t, "failed", r.State)
	assert.Equal(t, "ensure storage schema: refused; close control listener: closed", r.Failure)
}

// The runtime's binary is compared by digest, which says the builds differ but
// not which is newer. The refusal and the warning name both versions when they
// tell the builds apart, and otherwise say only that the runtime runs another
// build, and the warning names the command that moves it to the caller's.
func TestOtherBuildNamesVersionsOnlyWhenTheyDiffer(t *testing.T) {
	for _, tc := range []struct {
		name           string
		runtimeVersion string
		version        string
		build          string
	}{
		{name: "versions differ", runtimeVersion: "v0.1.90", version: "v0.1.88", build: "SchemaBot v0.1.90, and this is v0.1.88"},
		{name: "same version", runtimeVersion: "v0.1.90", version: "v0.1.90", build: "another SchemaBot build"},
		{name: "runtime version unknown", version: "v0.1.90", build: "another SchemaBot build"},
		{name: "caller version unknown", runtimeVersion: "v0.1.90", build: "another SchemaBot build"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			refusal := &OtherBuildError{ID: "orders-dev", RuntimeVersion: tc.runtimeVersion, Version: tc.version}
			assert.EqualError(t, refusal, "local runtime orders-dev is running "+tc.build)
			connection := Connection{Record: Record{ID: "orders-dev", Version: tc.runtimeVersion}, OtherBuild: true}
			assert.Equal(t, "local runtime orders-dev is running "+tc.build+". Once no apply is running on it, run `schemabot local stop orders-dev`; the next command starts this build",
				OtherBuildWarning("schemabot", connection, tc.version))
		})
	}
}
