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
	"strings"
	"time"

	"github.com/block/spirit/pkg/utils"

	"github.com/block/schemabot/pkg/ui"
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
}

// Connection is returned only after the runtime proves its identity and readiness.
type Connection struct {
	Record
	Token string `json:"-"`
}

// Manager uses a private runtime directory provisioned by shared setup. It never
// provisions databases or infers local mode from an unavailable remote endpoint.
type Manager struct {
	Dir     string
	Binary  string
	Version string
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
	// The log is shared by every start, so a child this call started is read
	// from where its own output begins. A child another caller started is read
	// from the log's end.
	logStart := int64(-1)
	if available {
		// Setup may have published a registration after the initial read. The
		// startup lease prevents registration from superseding this snapshot
		// before the child takes ownership.
		config, err := ReadPrivate(filepath.Join(m.Dir, "runtime.yaml"))
		if err != nil {
			utils.CloseAndLog(lease)
			return Connection{}, fmt.Errorf("read runtime configuration: %w", err)
		}
		logStart, err = m.start(ctx, lease, config, binary)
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
			if r.Binary != binary {
				return Connection{}, fmt.Errorf("local runtime %s uses a different binary; finish active work and stop it before restarting", r.ID)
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
							return Connection{}, fmt.Errorf("local runtime %s configuration differs from its saved registration; restore runtime.yaml or finish active work and stop the runtime before restarting", r.ID)
						}
					} else {
						mismatchSince = time.Time{}
					}
					lastState = live.State
					if live.State == "ready" {
						return Connection{Record: live, Token: string(token)}, nil
					}
					if live.State == "stopping" {
						return Connection{}, fmt.Errorf("local runtime %s is %s; inspect its status and dependencies before retrying", r.ID, live.State)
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
			utils.CloseAndLog(probe)
			return Connection{}, m.exitedDuringStartup(logStart)
		}
		select {
		case <-ctx.Done():
			return Connection{}, fmt.Errorf("waiting for local runtime (last state: %s; startup remains accounted for; inspect its status): %w", lastState, ctx.Err())
		case <-ticker.C:
		}
	}
}

func (m Manager) start(ctx context.Context, lease *os.File, config []byte, binary string) (int64, error) {
	generation, err := randomID()
	if err != nil {
		return 0, err
	}
	token, err := randomID()
	if err != nil {
		return 0, err
	}
	r := Record{ID: filepath.Base(m.Dir), Generation: generation, Binary: binary, Config: digest(config), Version: m.Version, State: "starting"}
	if err := writeAtomic(filepath.Join(m.Dir, "token"), []byte(token)); err != nil {
		return 0, err
	}
	if err := writeAtomic(filepath.Join(m.Dir, "active.yaml"), config); err != nil {
		return 0, err
	}
	if err := writeJSON(filepath.Join(m.Dir, "manifest.json"), r); err != nil {
		return 0, err
	}
	log, err := os.OpenFile(filepath.Join(m.Dir, "runtime.log"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0600)
	if err != nil {
		return 0, err
	}
	defer utils.CloseAndLog(log)
	info, err := log.Stat()
	if err != nil {
		return 0, err
	}
	if !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 {
		return 0, fmt.Errorf("runtime log must be a private regular file")
	}
	cmd := exec.CommandContext(context.WithoutCancel(ctx), m.Binary, "local", "managed", "--directory", m.Dir, "--generation", generation)
	cmd.Dir = m.Dir
	cmd.Stdin = nil
	cmd.Stdout = log
	cmd.Stderr = log
	detach(cmd, lease)
	if err := cmd.Start(); err != nil {
		return 0, fmt.Errorf("start local runtime: %w", err)
	}
	// The supervisor CLI is not the lifetime owner of the child. Wait reaps it if
	// this caller happens to remain alive, without tying execution to its context.
	go func() {
		if err := cmd.Wait(); err != nil {
			slog.Debug("local runtime exited", "runtime", r.ID, "error", err)
		}
	}()
	return info.Size(), nil
}

// startupLogTail bounds how much of the runtime log a failed startup reads to
// find the child's last line.
const startupLogTail = 8 << 10

// exitedDuringStartup is the error for a child that exited before it was
// ready. It carries the child's last log line, which is the reason it gave,
// such as a configuration file it could not parse, so the reader does not have
// to open the log to learn it. logStart is where this start's output begins,
// or -1 when another caller started the child.
func (m Manager) exitedDuringStartup(logStart int64) error {
	path := filepath.Join(m.Dir, "runtime.log")
	line, err := lastLogLine(path, logStart)
	if err != nil {
		slog.Warn("local runtime exited during startup and its log could not be read", "runtime", filepath.Base(m.Dir), "log", path, "error", err)
	}
	if line == "" {
		return fmt.Errorf("local runtime exited during startup; inspect %s", path)
	}
	return fmt.Errorf("local runtime exited during startup: %s (full log: %s)", line, path)
}

// lastLogLine returns the last non-empty line written to the log at or after
// offset, or in its tail when offset is -1, without the CLI's "Error: " label
// and made safe to print on one line.
func lastLogLine(path string, offset int64) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", fmt.Errorf("open runtime log: %w", err)
	}
	defer utils.CloseAndLog(f)
	info, err := f.Stat()
	if err != nil {
		return "", fmt.Errorf("stat runtime log: %w", err)
	}
	from := min(max(info.Size()-startupLogTail, offset, 0), info.Size())
	data := make([]byte, info.Size()-from)
	if _, err := f.ReadAt(data, from); err != nil && err != io.EOF {
		return "", fmt.Errorf("read runtime log: %w", err)
	}
	lines := strings.Split(strings.TrimRight(string(data), "\r\n\t "), "\n")
	for i := len(lines) - 1; i >= 0; i-- {
		line := strings.TrimSpace(lines[i])
		if line == "" {
			continue
		}
		return ui.TerminalSafeLine(strings.TrimPrefix(line, "Error: ")), nil
	}
	return "", nil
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
		return Record{ID: filepath.Base(m.Dir), State: "stopped"}, nil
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
		return fmt.Errorf("runtime is still publishing its identity; retry stop")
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
