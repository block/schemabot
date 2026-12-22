package localruntime

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"time"

	"github.com/block/spirit/pkg/utils"
)

const pollInterval = 100 * time.Millisecond

// Allow an in-flight registration to finish publishing without hiding persistent drift.
const configMismatchGrace = time.Second

// Record contains process identity, not database apply state. A recorded PID is
// diagnostic only; ownership is proven by the lifetime lock and control endpoint.
type Record struct {
	ID         string `json:"id"`
	Generation string `json:"generation"`
	Binary     string `json:"binary"`
	Config     string `json:"config"`
	Version    string `json:"version"`
	PID        int    `json:"pid"`
	State      string `json:"state"`
	Control    string `json:"control,omitempty"`
	Endpoint   string `json:"endpoint,omitempty"`
	// Failure is the error that ended this generation, recorded by the child
	// before it releases its lease so a waiting caller can report it.
	Failure string `json:"failure,omitempty"`
}

// Connection is returned only after the runtime proves its identity and readiness.
type Connection struct {
	Record
	Token string `json:"-"`
	// OtherBuild reports that the runtime is running a binary other than the
	// caller's, which a Manager accepts only with AcceptOtherBuild.
	OtherBuild bool `json:"-"`
}

// Manager uses a private runtime directory provisioned by shared setup. It never
// provisions databases or infers local mode from an unavailable remote endpoint.
type Manager struct {
	Dir     string
	Binary  string
	Version string
	// AcceptOtherBuild connects to a ready runtime that a different binary
	// started, as a client reaches a server of another version, instead of
	// refusing with an OtherBuildError. The runtime is never restarted
	// either way: stopping it could end an apply it is driving, so only the
	// operator stops it.
	AcceptOtherBuild bool
}

// OtherBuildError refuses a caller whose binary differs from the one the
// running runtime started with, when the caller needs its own build. The
// binaries are compared by digest, which says only that they differ, not
// which is newer, so the versions are named only when both are known and
// differ.
type OtherBuildError struct {
	ID string
	// RuntimeVersion is the version the runtime recorded when it started.
	RuntimeVersion string
	// Version is the caller's version.
	Version string
}

// StopCommand is the command an operator runs to stop the runtime id, which
// the next command then starts again on the operator's current build. It
// names the runtime, so it stops the same one whichever profile is selected.
func StopCommand(cli, id string) string {
	return cli + " local stop " + id
}

func (e *OtherBuildError) Error() string {
	return fmt.Sprintf("local runtime %s is running %s", e.ID, otherBuild(e.RuntimeVersion, e.Version))
}

// OtherBuildWarning is the warning for a command that connected to runtime c,
// which runs a build other than the caller's version. It names the command
// that moves the runtime to the caller's build.
func OtherBuildWarning(cli string, c Connection, version string) string {
	return fmt.Sprintf("local runtime %s is running %s. Once no apply is running on it, run `%s`. The next command starts this build",
		c.ID, otherBuild(c.Version, version), StopCommand(cli, c.ID))
}

// otherBuild names the runtime's build against the caller's. Two binaries of
// the same version can differ, as two local builds of one commit do, so the
// versions are named only when they tell the builds apart.
func otherBuild(runtimeVersion, version string) string {
	if runtimeVersion != "" && version != "" && runtimeVersion != version {
		return fmt.Sprintf("SchemaBot %s, and this is %s", runtimeVersion, version)
	}
	return "another SchemaBot build"
}

func (m Manager) record() (Record, error) {
	var r Record
	data, err := ReadPrivate(filepath.Join(m.Dir, "manifest.json"))
	if err != nil {
		return r, fmt.Errorf("read runtime manifest: %w", err)
	}
	if err := json.Unmarshal(data, &r); err != nil {
		return r, fmt.Errorf("invalid runtime manifest: %w", err)
	}
	if r.ID != filepath.Base(m.Dir) || r.Generation == "" {
		return r, fmt.Errorf("runtime manifest identity mismatch")
	}
	return r, nil
}

// Ensure reconnects or starts exactly one child. A CLI deadline does not cancel
// the child; its manifest and inherited lock account for unfinished startup.
func (m Manager) Ensure(ctx context.Context) (Connection, error) {
	if err := ctx.Err(); err != nil {
		return Connection{}, err
	}
	if err := privateDirectory(m.Dir); err != nil {
		return Connection{}, err
	}
	_, err := ReadPrivate(filepath.Join(m.Dir, "runtime.yaml"))
	if err != nil {
		return Connection{}, fmt.Errorf("read runtime configuration: %w", err)
	}
	binary, err := binaryDigest(m.Binary)
	if err != nil {
		return Connection{}, err
	}
	lease, available, err := lock(m.Dir)
	if err != nil {
		return Connection{}, err
	}
	// watched is the generation this call reports on if the child exits: the
	// one it started, or else the first one it observes.
	watched := ""
	// started is whether this call started the runtime it watches. One it only
	// found can exit while this call checks on it, as one stopping for being
	// idle does, and is then replaced rather than reported.
	started := available
	if available {
		// Setup may have published a registration after the initial read. The
		// startup lease prevents registration from superseding this snapshot
		// before the child takes ownership.
		config, err := ReadPrivate(filepath.Join(m.Dir, "runtime.yaml"))
		if err != nil {
			utils.CloseAndLog(lease)
			return Connection{}, fmt.Errorf("read runtime configuration: %w", err)
		}
		watched, err = m.start(ctx, lease, config, binary)
		utils.CloseAndLog(lease)
		if err != nil {
			return Connection{}, err
		}
	}
	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()
	lastState := "starting"
	var mismatchSince time.Time
	for {
		observedMismatch := false
		r, err := m.record()
		if err == nil {
			if watched == "" {
				watched = r.Generation
			}
			otherBuild := r.Binary != binary
			if otherBuild && !m.AcceptOtherBuild {
				return Connection{}, &OtherBuildError{ID: r.ID, RuntimeVersion: r.Version, Version: m.Version}
			}
			if r.Control != "" {
				token, readErr := ReadPrivate(filepath.Join(m.Dir, "token"))
				if readErr != nil {
					return Connection{}, readErr
				}
				var live Record
				if err = m.call(ctx, r, string(token), http.MethodGet, "/identity", &live); err == nil {
					current, readErr := ReadPrivate(filepath.Join(m.Dir, "runtime.yaml"))
					if readErr != nil {
						return Connection{}, readErr
					}
					if live.Config != digest(current) {
						// A registration can publish between identity and file reads.
						// Wait for a matching snapshot, never restart the live host.
						live.State = "configuration_mismatch"
						observedMismatch = true
						if mismatchSince.IsZero() {
							mismatchSince = time.Now()
						} else if time.Since(mismatchSince) >= configMismatchGrace {
							return Connection{}, fmt.Errorf("local runtime %s configuration differs from its saved registration. Restore runtime.yaml or finish active work and stop the runtime before restarting", r.ID)
						}
					} else {
						mismatchSince = time.Time{}
					}
					lastState = live.State
					if live.State == "ready" {
						// The caller reports another build to the operator.
						return Connection{Record: live, Token: string(token), OtherBuild: otherBuild}, nil
					}
					if live.State == "stopping" {
						return Connection{}, fmt.Errorf("local runtime %s is %s. Inspect its status and dependencies before retrying", r.ID, live.State)
					}
				}
			}
		}
		if !observedMismatch {
			mismatchSince = time.Time{}
		}
		// A released lease proves the child exited. An unhealthy process holding it
		// is never replaced, even when its control listener is unreachable.
		probe, free, lockErr := lock(m.Dir)
		if lockErr != nil {
			return Connection{}, lockErr
		}
		if free {
			if started {
				utils.CloseAndLog(probe)
				return Connection{}, m.exitedDuringStartup(watched)
			}
			m.logFoundRuntimeExited(watched)
			config, err := ReadPrivate(filepath.Join(m.Dir, "runtime.yaml"))
			if err != nil {
				utils.CloseAndLog(probe)
				return Connection{}, fmt.Errorf("read runtime configuration: %w", err)
			}
			watched, err = m.start(ctx, probe, config, binary)
			utils.CloseAndLog(probe)
			if err != nil {
				return Connection{}, err
			}
			started = true
			lastState = "starting"
			continue
		}
		select {
		case <-ctx.Done():
			return Connection{}, fmt.Errorf("the local runtime was still %s when the wait ended (%w). Its startup is still recorded, so check its status before you retry", lastState, ctx.Err())
		case <-ticker.C:
		}
	}
}

func (m Manager) start(ctx context.Context, lease *os.File, config []byte, binary string) (string, error) {
	generation, err := randomID()
	if err != nil {
		return "", err
	}
	token, err := randomID()
	if err != nil {
		return "", err
	}
	r := Record{ID: filepath.Base(m.Dir), Generation: generation, Binary: binary, Config: digest(config), Version: m.Version, State: "starting"}
	if err := writeAtomic(filepath.Join(m.Dir, "token"), []byte(token)); err != nil {
		return "", err
	}
	if err := writeAtomic(filepath.Join(m.Dir, "active.yaml"), config); err != nil {
		return "", err
	}
	if err := writeJSON(filepath.Join(m.Dir, "manifest.json"), r); err != nil {
		return "", err
	}
	log, err := os.OpenFile(filepath.Join(m.Dir, "runtime.log"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0600)
	if err != nil {
		return "", err
	}
	defer utils.CloseAndLog(log)
	info, err := log.Stat()
	if err != nil {
		return "", fmt.Errorf("stat runtime log: %w", err)
	}
	if !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 {
		return "", fmt.Errorf("runtime log must be a private regular file")
	}
	cmd := exec.CommandContext(context.WithoutCancel(ctx), m.Binary, "local", "managed", "--directory", m.Dir, "--generation", generation)
	cmd.Dir = m.Dir
	cmd.Stdin = nil
	cmd.Stdout = log
	cmd.Stderr = log
	detach(cmd, lease)
	if err := cmd.Start(); err != nil {
		return "", fmt.Errorf("start local runtime: %w", err)
	}
	// The supervisor CLI is not the lifetime owner of the child. Wait reaps it if
	// this caller happens to remain alive, without tying execution to its context.
	go func() {
		if err := cmd.Wait(); err != nil {
			slog.Debug("local runtime exited", "runtime", r.ID, "error", err)
		}
	}()
	return generation, nil
}

// logFoundRuntimeExited records why a runtime this call found, rather than
// started, exited before it answered as ready. A clean exit is the runtime
// stopping for being idle; one that recorded an error is logged with it, since
// the start that replaces it reports only its own.
func (m Manager) logFoundRuntimeExited(watched string) {
	r, err := m.record()
	switch {
	case err != nil:
		slog.Warn("local runtime exited and its manifest could not be read; starting a new one", "runtime", filepath.Base(m.Dir), "generation", watched, "error", err)
	case r.Generation != watched:
		slog.Warn("local runtime exited and a later start replaced its manifest; starting a new one", "runtime", filepath.Base(m.Dir), "generation", watched, "manifest_generation", r.Generation)
	case r.Failure != "":
		slog.Warn("local runtime exited with an error; starting a new one", "runtime", filepath.Base(m.Dir), "generation", watched, "failure", r.Failure, "log", filepath.Join(m.Dir, "runtime.log"))
	default:
		slog.Info("local runtime stopped while this command checked on it; starting a new one", "runtime", filepath.Base(m.Dir), "generation", watched)
	}
}

// exitedDuringStartup is the error for a child that exited before it was
// ready. When the child recorded the error that ended the watched generation,
// such as a configuration file it could not parse, the error carries it so the
// reader does not have to open the log to learn it. The child records it
// before releasing its lease, so it is in place once the lease is free.
func (m Manager) exitedDuringStartup(watched string) error {
	path := filepath.Join(m.Dir, "runtime.log")
	r, err := m.record()
	switch {
	case err != nil:
		slog.Warn("local runtime exited during startup and its manifest could not be read", "runtime", filepath.Base(m.Dir), "log", path, "error", err)
	case r.Generation != watched:
		slog.Warn("local runtime exited during startup and a later start replaced its manifest", "runtime", filepath.Base(m.Dir), "generation", watched, "manifest_generation", r.Generation)
	case r.Failure == "":
		slog.Warn("local runtime exited during startup without recording an error", "runtime", filepath.Base(m.Dir), "generation", watched, "log", path)
	default:
		return fmt.Errorf("local runtime exited during startup: %s (full log: %s)", r.Failure, path)
	}
	return fmt.Errorf("local runtime exited during startup. Inspect %s", path)
}

// stoppedRecord is the status of a runtime whose lease is free. When its last
// generation recorded the error that ended it, the record carries that error
// and generation, so an operator who missed the start's output still learns
// why the runtime exited. A manifest that cannot be read leaves the state
// alone: a stopped runtime's leftovers never make status fail.
func (m Manager) stoppedRecord() Record {
	stopped := Record{ID: filepath.Base(m.Dir), State: "stopped"}
	r, err := m.record()
	if err != nil {
		slog.Debug("local runtime is stopped and its manifest could not be read; reporting the state alone", "runtime", stopped.ID, "error", err)
		return stopped
	}
	if r.Failure != "" {
		stopped.Generation = r.Generation
		stopped.Failure = r.Failure
	}
	return stopped
}

// Status never starts a process, including when configuration or storage is gone.
func (m Manager) Status(ctx context.Context) (Record, error) {
	if _, err := os.Stat(m.Dir); os.IsNotExist(err) {
		return Record{ID: filepath.Base(m.Dir), State: "stopped"}, nil
	}
	if err := privateDirectory(m.Dir); err != nil {
		return Record{}, err
	}
	lease, free, err := lock(m.Dir)
	if err != nil {
		return Record{}, err
	}
	if free {
		utils.CloseAndLog(lease)
		return m.stoppedRecord(), nil
	}
	r, err := m.record()
	if err != nil {
		return Record{}, fmt.Errorf("runtime is occupied but identity is unavailable: %w", err)
	}
	if r.Control == "" {
		return r, nil
	}
	token, err := ReadPrivate(filepath.Join(m.Dir, "token"))
	if err != nil {
		return Record{}, err
	}
	var live Record
	if err := m.call(ctx, r, string(token), http.MethodGet, "/identity", &live); err != nil {
		return r, fmt.Errorf("runtime is occupied but its identity could not be verified: %w", err)
	}
	return live, nil
}

// Stop asks the authenticated child to drain its existing server lifecycle.
// It never signals a PID or removes storage, and waits for the lease to release.
func (m Manager) Stop(ctx context.Context) error {
	r, err := m.Status(ctx)
	if err != nil {
		return err
	}
	if r.State == "stopped" {
		return nil
	}
	if r.Control == "" {
		return fmt.Errorf("runtime is still publishing its identity. Retry stop")
	}
	token, err := ReadPrivate(filepath.Join(m.Dir, "token"))
	if err != nil {
		return err
	}
	if err := m.call(ctx, r, string(token), http.MethodPost, "/stop", nil); err != nil {
		return err
	}
	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()
	for {
		lease, free, err := lock(m.Dir)
		if err != nil {
			return err
		}
		if free {
			utils.CloseAndLog(lease)
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("runtime shutdown has not completed: %w", ctx.Err())
		case <-ticker.C:
		}
	}
}

func loopback(endpoint string) error {
	u, err := url.Parse(endpoint)
	if err != nil {
		return fmt.Errorf("invalid runtime endpoint: %w", err)
	}
	ip := net.ParseIP(u.Hostname())
	if u.Scheme != "http" || ip == nil || !ip.IsLoopback() || u.Port() == "" || u.User != nil || u.Path != "" || u.RawQuery != "" || u.Fragment != "" {
		return fmt.Errorf("runtime endpoint must be a numeric loopback HTTP origin")
	}
	return nil
}

var controlClient = &http.Client{Timeout: 2 * time.Second, Transport: &http.Transport{Proxy: nil}, CheckRedirect: func(*http.Request, []*http.Request) error { return fmt.Errorf("runtime redirects are not allowed") }}

func (m Manager) call(ctx context.Context, r Record, token, method, path string, result *Record) error {
	return m.callBody(ctx, r, token, method, path, result, nil)
}

func (m Manager) callBody(ctx context.Context, r Record, token, method, path string, result *Record, payload []byte) error {
	if err := loopback(r.Control); err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, method, r.Control+path, bytes.NewReader(payload))
	if err != nil {
		return err
	}
	nonce, err := randomID()
	if err != nil {
		return err
	}
	req.Header.Set("X-Runtime-Generation", r.Generation)
	req.Header.Set("X-Runtime-Nonce", nonce)
	req.Header.Set("X-Runtime-Body", digest(payload))
	req.Header.Set("X-Runtime-Signature", signature(token, requestMessage(req)))
	resp, err := controlClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusConflict && path == "/config" {
		return errConfigChanged
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("runtime control refused request (%d)", resp.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, 65537))
	if err != nil {
		return err
	}
	if len(data) > 65536 || !validSignature(token, "response\n"+nonce+"\n"+string(data), resp.Header.Get("X-Runtime-Signature")) {
		return fmt.Errorf("runtime response identity could not be verified")
	}
	if result != nil {
		if err := json.Unmarshal(data, result); err != nil {
			return err
		}
		if result.ID != r.ID || result.Generation != r.Generation || result.Binary != r.Binary {
			return fmt.Errorf("runtime identity mismatch")
		}
		if result.Endpoint != "" {
			return loopback(result.Endpoint)
		}
	}
	return nil
}
