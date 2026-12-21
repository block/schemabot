// Package prdemo renders the fictional PR comments the PR workflow recordings
// show, through the production webhook templates: the multi-target workflow,
// PostgreSQL, Vitess, and a rollback. The scripts/prepare-pr-*-demo.py scripts
// write one scenario's comments to <scenario>.json in -prdemo.dir and render
// them:
//
//	go test ./pkg/cmd/prdemo -run TestVitessComments -count=1 -args -prdemo.dir "$PWD/out"
//
// Without -prdemo.dir the tests render every scenario and check it, so the
// recordings keep up with the templates in CI.
package prdemo

import (
	"encoding/json"
	"flag"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/webhook/templates"
)

var outDir = flag.String("prdemo.dir", "", "directory each scenario's comments are written to, as <scenario>.json; empty only checks them")

const (
	database    = "shop"
	staging     = "staging"
	requestedBy = "octocat"
	repository  = "example/shop"
	headSHA     = "abcdef1234567890abcdef1234567890abcdef12"
	lockOwner   = "example/shop#42"
	addIndex    = "ALTER TABLE `orders` ADD INDEX `idx_status`(`status`)"
	// percentStep is how far a copy or build advances between progress updates.
	percentStep = 4
)

var startedAt = time.Date(2026, 9, 1, 10, 0, 0, 0, time.UTC)

// lock marks a plan comment as the apply comment, posted once the apply holds
// the database's lock.
func lock(data *templates.PlanCommentData) {
	data.IsLocked = true
	data.LockOwner = lockOwner
	data.LockAcquired = startedAt.Format("2006-01-02 15:04:05 UTC")
}

// pinClock stamps every comment the test renders with the recording's time,
// so the countdowns and timestamps read the same on every run.
func pinClock(t *testing.T) {
	timestamp, now := templates.TimestampFunc, templates.NowFunc
	templates.TimestampFunc = func() string { return startedAt.Format("2006-01-02 15:04:05 UTC") }
	templates.NowFunc = func() time.Time { return startedAt.Add(time.Minute) }
	t.Cleanup(func() { templates.TimestampFunc, templates.NowFunc = timestamp, now })
}

// writeComments writes a scenario's comments to <scenario>.json in
// -prdemo.dir, when it is set.
func writeComments(t *testing.T, scenario string, comments any) {
	if *outDir == "" {
		return
	}
	out, err := json.MarshalIndent(comments, "", " ")
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(*outDir, scenario+".json"), append(out, '\n'), 0o644))
}
