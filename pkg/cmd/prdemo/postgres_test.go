package prdemo

import (
	"math"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/webhook/templates"
)

const (
	namespace       = "public"
	postgresApplyID = "apply-a1b2c3d4e5f6"
	// The plan shows the concurrent form pg-sprite chose for the file's
	// plain CREATE INDEX; the build runs that statement against the table.
	createIndex = "CREATE INDEX CONCURRENTLY idx_email_created ON users USING btree (email, created_at)"
	runningStmt = "CREATE INDEX CONCURRENTLY idx_email_created ON public.users USING btree (email, created_at)"
	blocksTotal = 48_000
	tuplesTotal = 1_200_000
)

func postgresPlan(locked bool) string {
	data := templates.PlanCommentData{
		Database:     database,
		Environment:  staging,
		HeadSHA:      headSHA,
		Repository:   repository,
		RequestedBy:  requestedBy,
		DatabaseType: "postgres",
		Changes:      []templates.KeyspaceChangeData{{Keyspace: namespace, Statements: []string{createIndex}}},
	}
	if locked {
		lock(&data)
	}
	return templates.RenderPlanComment(data)
}

func postgresApply(applyState, taskState string) templates.ApplyStatusCommentData {
	return templates.ApplyStatusCommentData{
		Database:    database,
		Environment: staging,
		RequestedBy: requestedBy,
		State:       applyState,
		Engine:      "postgres",
		ApplyID:     postgresApplyID,
		StartedAt:   startedAt.Format(time.RFC3339),
		Tables:      []templates.TableProgressData{{Namespace: namespace, TableName: "users", DDL: createIndex, Status: taskState}},
	}
}

// buildPhase is one counted phase of the recording's build: the phase name
// PostgreSQL reports, whether it counts tuples rather than blocks, and the
// span of the whole-build percent it covers. The spans follow the percent
// pg-sprite reports for each phase, so the recording reads as a real build
// does.
type buildPhase struct {
	name       string
	tuples     bool
	start, end int
}

var recordedBuild = []buildPhase{
	{name: "building index: scanning table", start: 0, end: 35},
	{name: "building index: loading tuples in tree", tuples: true, start: 35, end: 50},
	{name: "index validation: scanning index", start: 50, end: 65},
	{name: "index validation: scanning table", start: 65, end: 95},
}

// running renders the progress comment step percent of the way through the
// recording's build. The build walks the phases PostgreSQL counts in
// execution order, so the bar shows the whole-build percent the engine
// reports and the detail line shows the current phase's counters. A running
// build never reads 100%: its last counted phase ends below it.
func running(step int) string {
	data := postgresApply(state.Apply.Running, state.Task.Running)
	data.Step, data.StepsTotal = 1, 1
	data.Statement = runningStmt
	phase, inPhase := buildPhaseAt(step)
	data.BuildWork = apitypes.BuildWork{Operation: "concurrent-index-build", ServerPhase: phase.name}
	var done, total int64
	if phase.tuples {
		done, total = int64(inPhase*tuplesTotal), tuplesTotal
		data.BuildWork.TuplesDone, data.BuildWork.TuplesTotal = done, total
	} else {
		done, total = int64(inPhase*blocksTotal), blocksTotal
		data.BuildWork.BlocksDone, data.BuildWork.BlocksTotal = done, total
	}
	percent := buildPercent(phase, done, total)
	data.BuildWork.Percent, data.BuildWork.HasPercent = percent, true
	data.Tables[0].PercentComplete = int(percent)
	return templates.RenderApplyStatusComment(data)
}

// buildPercent is the whole-build percent the engine reports for a phase's
// counter pair: the phase's span start plus its counted share of the span,
// rounded down to hundredths so a running build never reads as finished.
func buildPercent(phase buildPhase, done, total int64) float64 {
	span := float64(phase.end - phase.start)
	return math.Floor((float64(phase.start)+float64(done)/float64(total)*span)*100) / 100
}

// buildPhaseAt is the counted build phase step percent of the way through the
// recording, and how far through that phase the build is.
func buildPhaseAt(step int) (buildPhase, float64) {
	last := recordedBuild[len(recordedBuild)-1]
	whole := float64(step) * float64(last.end) / 100
	for _, phase := range recordedBuild {
		if whole <= float64(phase.end) {
			return phase, (whole - float64(phase.start)) / float64(phase.end-phase.start)
		}
	}
	return last, 1
}

// TestPostgresComments renders the comments of a concurrent index build on
// PostgreSQL, from the plan to the summary.
func TestPostgresComments(t *testing.T) {
	pinClock(t)
	progress := map[string]string{}
	for p := 0; p <= 100; p += percentStep {
		progress[strconv.Itoa(p)] = running(p)
	}
	summary := postgresApply(state.Apply.Completed, state.Task.Completed)
	summary.CompletedAt = startedAt.Add(6 * time.Minute).Format(time.RFC3339)
	plan := postgresPlan(false)
	writeComments(t, "postgres", map[string]any{
		"plan":     plan,
		"apply":    postgresPlan(true),
		"running":  progress,
		"complete": templates.RenderApplyStatusComment(postgresApply(state.Apply.Completed, state.Task.Completed)),
		"summary":  templates.RenderApplySummaryComment(summary),
	})

	assert.Contains(t, plan, "idx_email_created")
	assert.Len(t, progress, 100/percentStep+1)
	assert.Contains(t, progress["48"], "Building index: 848,000 of 1,200,000 tuples")
}
