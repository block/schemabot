package planetscale

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/block/schemabot/pkg/ui"

	mysql "github.com/block/mysql"
	ps "github.com/planetscale/planetscale-go/planetscale"

	"github.com/block/spirit/pkg/statement"
	"github.com/block/spirit/pkg/table"
	"github.com/block/spirit/pkg/utils"
	"golang.org/x/sync/errgroup"

	"github.com/block/schemabot/pkg/ddl"
	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/lint"
	"github.com/block/schemabot/pkg/psclient"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/vschema"
)

// foreignKeyRefusalReason is the plan-time disclosure for a statement that
// declares a foreign key. The engine rejects it outright, so the statement is a
// guaranteed failure rather than a risk for the author to weigh, and a plan that
// offered to apply it would be offering a wait that can only end in an error.
// The wording matches the refusal the MySQL engine already reports for the same
// constraint, so one operator-facing vocabulary covers both.
//
// This is the only rejection this engine's plan predicts. Every other statement
// it will not accept is rejected when the DDL runs on the branch, before any
// data is copied: the apply fails, but it fails against a throwaway branch and
// never leaves a table half-changed. Predicting this one is worth the special
// case because the rejection is deterministic and the statement is common;
// predicting the rest would mean reimplementing the engine's own DDL acceptance
// rules, and getting that wrong would refuse changes that work.
const foreignKeyRefusalReason = "foreign key constraints are not supported. Remove the foreign key, then plan again."

// branchValidationAttempts and branchValidationPollInterval bound how long
// post-apply branch validation retries a VSchema difference or a transient
// error before the apply fails. A schema snapshot is waited out separately,
// for snapshotRetryWait.
var (
	branchValidationAttempts     = 18
	branchValidationPollInterval = 5 * time.Second
)

// verifyBranchMatchesDesiredWithRetry retries verifyBranchMatchesDesired while
// the PlanetScale API catches up after the branch was changed. A schema
// snapshot, which PlanetScale takes after DDL and during which it answers
// VSchema reads with "schema refreshing", is waited out for snapshotRetryWait
// from its first answer, the same window the keyspace apply gives it. A
// VSchema difference, since GetKeyspaceVSchema may return stale data after
// UpdateKeyspaceVSchema, and any other transient error share a bound of
// branchValidationAttempts reads. DDL schema is fetched via MySQL (real-time),
// so a DDL mismatch is a genuine failure and fails fast.
func (e *Engine) verifyBranchMatchesDesiredWithRetry(ctx context.Context, client psclient.PSClient, org, database, branch string, keyspaces []string, schemaFiles schema.SchemaFiles, ignored engine.IgnoredTables, password *ps.DatabaseBranchPassword) error {
	var snapshotSince time.Time
	boundedFailures := 0
	for attempt := 1; ; attempt++ {
		err := e.verifyBranchMatchesDesired(ctx, client, org, database, branch, keyspaces, schemaFiles, ignored, password)
		if err == nil {
			if attempt > 1 {
				e.logger.Info("branch schema validated after retry",
					"branch", branch, "attempts", attempt)
			}
			return nil
		}

		switch {
		case isSnapshotInProgress(err):
			if snapshotSince.IsZero() {
				snapshotSince = time.Now()
			}
			if time.Since(snapshotSince)+branchValidationPollInterval > snapshotRetryWait {
				return fmt.Errorf("PlanetScale was still taking a schema snapshot of branch %s after %s (%d validation attempts): %w",
					branch, snapshotRetryWait, attempt, err)
			}
			e.logger.Info("PlanetScale is taking a schema snapshot of the branch; validating again once it finishes",
				"database", database, "branch", branch, "attempt", attempt, "snapshot_wait_left", (snapshotRetryWait - time.Since(snapshotSince)).Round(time.Second))
		case errors.Is(err, errVSchemaDifference):
			boundedFailures++
			e.logger.Debug("VSchema validation attempt failed (API may be stale)",
				"branch", branch, "attempt", attempt, "error", err)
		case isRetryableEngineError(err):
			boundedFailures++
			e.logger.Warn("transient error validating the branch schema; validating again",
				"database", database, "branch", branch, "attempt", attempt, "error", err)
		default:
			return err
		}
		if boundedFailures >= branchValidationAttempts {
			return fmt.Errorf("branch schema still not validated after %d attempts (%s): %w",
				branchValidationAttempts, time.Duration(branchValidationAttempts)*branchValidationPollInterval, err)
		}

		e.logger.Info("retrying branch schema validation, waiting for the PlanetScale API to converge",
			"branch", branch, "attempt", attempt+1, "delay", branchValidationPollInterval)
		select {
		case <-ctx.Done():
			return fmt.Errorf("context cancelled waiting for schema validation: %w", ctx.Err())
		case <-time.After(branchValidationPollInterval):
		}
	}
}

// errVSchemaDifference is a validation that found the branch VSchema differs
// from the desired one, which a stale API read can cause and a later read can
// clear.
var errVSchemaDifference = errors.New("unexpected VSchema difference")

// verifyBranchMatchesDesired validates that the branch schema matches the
// desired schema files for all keyspaces. Fetches DDL schema directly via
// MySQL (LoadSchemaFromDB) to avoid PlanetScale's GetBranchSchema API, which
// returns stale schema until an asynchronous schema snapshot completes after
// DDL execution.
func (e *Engine) verifyBranchMatchesDesired(ctx context.Context, client psclient.PSClient, org, database, branch string, keyspaces []string, schemaFiles schema.SchemaFiles, ignored engine.IgnoredTables, password *ps.DatabaseBranchPassword) error {
	fetchBranchSchema := e.fetchBranchSchemaViaMySQL
	if e.validationBranchSchema != nil {
		fetchBranchSchema = e.validationBranchSchema
	}
	branchSchema, err := fetchBranchSchema(ctx, password, keyspaces)
	if err != nil {
		return fmt.Errorf("fetch branch schema via MySQL for validation: %w", err)
	}
	// The branch is a copy of main, so it carries the tables ignore_tables
	// withheld from the plan; they are not part of what is validated.
	branchSchema = withoutIgnoredTables(branchSchema, ignored)

	for _, ks := range keyspaces {
		ns := schemaFiles[ks]
		if ns == nil {
			continue
		}

		// A VSchema the API reports missing is taken as absent here: the
		// desired document is never empty when one is checked, so the absence
		// surfaces as a VSchema difference and the caller's retry reads it
		// again on its own schedule. Reading it again here as well would
		// stack the two waits.
		diff, err := e.diffKeyspace(ctx, client, org, database, branch, ks, ns, branchSchema, acceptMissingVSchema)
		if err != nil {
			return fmt.Errorf("validate keyspace %s: %w", ks, err)
		}
		ddlChanges, vschemaChanged := diff.tableChanges, diff.vschemaChanged

		if len(ddlChanges) > 0 {
			var summaries []string
			var statements []string
			for _, ch := range ddlChanges {
				classified, _ := statement.Classify(ch.DDL)
				summary := ch.DDL
				if len(classified) > 0 {
					summary = fmt.Sprintf("%s %s", classified[0].Type, classified[0].Table)
				}
				summaries = append(summaries, summary)
				statements = append(statements, ch.DDL)
			}
			e.logger.Error("branch validation failed: unexpected DDL changes",
				"keyspace", ks,
				"branch", branch,
				"change_count", len(ddlChanges),
				"changes", summaries,
				"statements", statements,
				"branch_table_count", len(branchSchema[ks]),
				"desired_file_count", len(ns.Files),
			)
			return fmt.Errorf("keyspace %s has %d unexpected DDL changes after apply: %v\nstatements:\n%s",
				ks, len(ddlChanges), summaries, strings.Join(statements, "\n"))
		}

		if vschemaChanged {
			return fmt.Errorf("keyspace %s has %w after apply — VSchema may not have been applied to the branch", ks, errVSchemaDifference)
		}
	}

	e.logger.Info("branch schema validated via MySQL — matches desired state",
		"branch", branch,
		"keyspaces", len(keyspaces),
	)
	return nil
}

// withoutIgnoredTables drops the tables ignore_tables withholds from a live
// schema, so a comparison against the declared schema leaves them out the way
// the plan did.
func withoutIgnoredTables(live map[string][]table.TableSchema, ignored engine.IgnoredTables) map[string][]table.TableSchema {
	if ignored.Empty() {
		return live
	}
	kept := make(map[string][]table.TableSchema, len(live))
	for keyspace, tables := range live {
		kept[keyspace] = make([]table.TableSchema, 0, len(tables))
		for _, ts := range tables {
			if ignored.Withholds(ts.Name) {
				continue
			}
			kept[keyspace] = append(kept[keyspace], ts)
		}
	}
	return kept
}

// keyspaceSchemaReads bounds how many keyspaces of one database a MySQL schema
// load reads at once.
const keyspaceSchemaReads = 20

// keyspaceSchemaConnections is how many connections one keyspace's schema read
// may hold. The keyspaces read at once share a budget of keyspaceSchemaReads
// connections, so a database with many keyspaces is never sent more than one
// connection per keyspace in flight, and one with few keyspaces lets each read
// overlap its table reads up to the loader's own bound.
func keyspaceSchemaConnections(keyspaceCount int) int {
	inFlight := min(max(keyspaceCount, 1), keyspaceSchemaReads)
	return max(min(keyspaceSchemaReads/inFlight, table.SchemaLoadConcurrency), 1)
}

// fetchBranchSchemaViaMySQL connects to the branch via MySQL using the branch
// password and loads table schemas with LoadSchemaFromDB. This returns the
// real-time schema, bypassing PlanetScale's cached GetBranchSchema API.
func (e *Engine) fetchBranchSchemaViaMySQL(ctx context.Context, password *ps.DatabaseBranchPassword, keyspaces []string) (map[string][]table.TableSchema, error) {
	mysqlCfg := mysql.NewConfig()
	mysqlCfg.User = password.Username
	mysqlCfg.Passwd = password.PlainText
	mysqlCfg.Net = "tcp"
	mysqlCfg.Addr = password.Hostname
	mysqlCfg.InterpolateParams = true
	if mtlsRegistered.Load() {
		mysqlCfg.TLSConfig = mtlsConfigName
	}

	var mu sync.Mutex
	result := make(map[string][]table.TableSchema, len(keyspaces))
	connections := keyspaceSchemaConnections(len(keyspaces))
	g, gCtx := errgroup.WithContext(ctx)
	g.SetLimit(keyspaceSchemaReads)

	for _, keyspace := range keyspaces {
		ks := keyspace
		g.Go(func() error {
			ksCfg := mysqlCfg.Clone()
			ksCfg.DBName = ks
			db, err := sql.Open("block-mysql", ksCfg.FormatDSN())
			if err != nil {
				return fmt.Errorf("open branch MySQL for keyspace %s: %w", ks, err)
			}
			defer utils.CloseAndLog(db)
			// The pool lives for this one read, so its connections stay open
			// between table reads rather than being redialled.
			db.SetMaxOpenConns(connections)
			db.SetMaxIdleConns(connections)

			if err := db.PingContext(gCtx); err != nil {
				return fmt.Errorf("ping branch MySQL for keyspace %s: %w", ks, err)
			}

			tables, err := table.LoadSchemaFromDB(gCtx, db, table.WithoutUnderscoreTables)
			if err != nil {
				return fmt.Errorf("load schema for keyspace %s: %w", ks, err)
			}
			mu.Lock()
			result[ks] = tables
			mu.Unlock()
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return nil, err
	}
	return result, nil
}

// keyspaceDiff is the result of diffing one keyspace's desired schema files
// against its current schema.
type keyspaceDiff struct {
	// tableChanges holds one entry per planned DDL statement.
	tableChanges []engine.TableChange
	// violations holds the lint findings on the planned statements, in
	// statement order.
	violations []engine.LintViolation
	// vschemaChanged reports whether the desired VSchema differs from the
	// current one.
	vschemaChanged bool
	// currentVSchemaRaw is the current VSchema fetched for the comparison,
	// empty when the keyspace has none or no VSchema is desired.
	currentVSchemaRaw string
}

// missingVSchemaPolicy says what a diff does with a VSchema the API reports
// missing. A not-found answer means either that the keyspace has never had a
// VSchema or that the API has not converged after a recent write, and the two
// call for opposite plans: absence makes the desired document the keyspace's
// first, which switches off the checks that compare it against what it
// replaces (removals and vindex or routing mutations).
type missingVSchemaPolicy int

const (
	// rereadMissingVSchema believes the absence only for a keyspace the branch
	// does not have; for a keyspace it has, it reads the VSchema again, a
	// bounded number of times, and refuses if it is still missing. This is
	// the policy for a diff whose answer is acted on as read.
	rereadMissingVSchema missingVSchemaPolicy = iota
	// acceptMissingVSchema believes the first not-found. This is the policy for
	// a caller whose own retry loop reads the keyspace again on a VSchema
	// difference, so a lagging answer costs one of its attempts rather than a
	// second wait nested inside the first.
	acceptMissingVSchema
)

// diffKeyspace diffs a single keyspace's schema between a branch and the
// desired schema files, linting the planned statements in the same pass.
// Shared by Plan() and verifyBranchMatchesDesired().
func (e *Engine) diffKeyspace(ctx context.Context, client psclient.PSClient, org, database, branch, ks string, ns *schema.Namespace, currentSchema map[string][]table.TableSchema, missing missingVSchemaPolicy) (keyspaceDiff, error) {
	var currentTableSchemas []table.TableSchema
	if tables, ok := currentSchema[ks]; ok {
		currentTableSchemas = append(currentTableSchemas, tables...)
	}

	desiredTableSchemas, parseErr := parseDesiredSchemas(ks, ns)
	if parseErr != nil {
		return keyspaceDiff{}, parseErr
	}

	plan, planErr := lint.PlanChanges(currentTableSchemas, desiredTableSchemas, nil, e.linter.SpiritConfig())
	if planErr != nil {
		return keyspaceDiff{}, fmt.Errorf("plan changes for keyspace %s: %w", ks, planErr)
	}

	if len(plan.Changes) > 0 {
		e.logger.Info("diffKeyspace: changes detected",
			"keyspace", ks,
			"change_count", len(plan.Changes),
			"current_table_count", len(currentTableSchemas),
			"desired_table_count", len(desiredTableSchemas),
		)
		for _, pc := range plan.Changes {
			e.logger.Info("diffKeyspace: change detail",
				"keyspace", ks,
				"table", pc.TableName,
				"statement", pc.Statement[:min(len(pc.Statement), 200)],
			)
		}
		// Log table names from both sides for debugging
		var currentNames, desiredNames []string
		for _, t := range currentTableSchemas {
			currentNames = append(currentNames, t.Name)
		}
		for _, t := range desiredTableSchemas {
			desiredNames = append(desiredNames, t.Name)
		}
		e.logger.Info("diffKeyspace: table names",
			"keyspace", ks,
			"current", currentNames,
			"desired", desiredNames,
		)
	}

	var tableChanges []engine.TableChange
	var violations []engine.LintViolation
	for _, pc := range plan.Changes {
		violations = append(violations, lint.PlannedChangeViolations(pc)...)
		stmtType, _, classifyErr := ddl.ClassifyStatement(pc.Statement)
		if classifyErr != nil {
			return keyspaceDiff{}, fmt.Errorf("classify statement in keyspace %s: %w", ks, classifyErr)
		}
		change := engine.TableChange{
			Table:     pc.TableName,
			Operation: stmtType,
			DDL:       pc.Statement,
		}
		change.UnsafeReason, change.IsUnsafe = lint.PlannedChangeUnsafeReason(pc)
		// Only a CREATE TABLE or an ALTER TABLE can declare a foreign key.
		// Gating on the type keeps the verdict — an informational field — off
		// the statement types the refusal check's own parser rejects outright.
		// The classifier and the check parse with the same parser, so a
		// statement classified as either type parses for both; what remains is
		// the check's own post-parse analysis, and an error there fails the
		// plan rather than guessing, matching the MySQL engine's refusal gate.
		if stmtType == ddl.StatementCreateTable || stmtType == ddl.StatementAlterTable {
			declaresFK, fkErr := ddl.DeclaresForeignKey(pc.Statement)
			if fkErr != nil {
				return keyspaceDiff{}, fmt.Errorf("foreign key check for table %s in keyspace %s: %w", pc.TableName, ks, fkErr)
			}
			if declaresFK {
				change.ExecutionMode = engine.ExecutionModeBlocked
				change.ModeReason = foreignKeyRefusalReason
				e.logger.Info("plan contains a statement Vitess will refuse at apply time",
					"keyspace", ks, "table", pc.TableName, "reason", change.ModeReason)
			}
		}
		tableChanges = append(tableChanges, change)
	}

	// Check VSchema diff
	vschemaChanged := false
	currentVSchemaRaw := ""
	if content, ok := ns.Files["vschema.json"]; ok && content != "" {
		currentVSchema, err := e.fetchKeyspaceVSchema(ctx, client, org, database, branch, ks, missing)
		if err != nil {
			return keyspaceDiff{}, err
		}
		if currentVSchema != nil {
			currentVSchemaRaw = currentVSchema.Raw
		}
		vschemaChanged = vschema.Changed(currentVSchemaRaw, content)
		if vschemaChanged {
			e.logger.Info("diffKeyspace: VSchema mismatch detected",
				"keyspace", ks,
				"branch", branch,
				"current_normalized", vschema.Normalize(currentVSchemaRaw),
				"desired_normalized", vschema.Normalize(content),
			)
		}
	}

	return keyspaceDiff{
		tableChanges:      tableChanges,
		violations:        violations,
		vschemaChanged:    vschemaChanged,
		currentVSchemaRaw: currentVSchemaRaw,
	}, nil
}

// verifyBranchMatchesMain uses Spirit's differ to compare the branch schema
// against main for the given keyspaces. Returns an error if any DDL changes
// exist, indicating the branch has stale DDL from a previous failed apply
// that RefreshSchema did not clean up.
func (e *Engine) verifyBranchMatchesMain(ctx context.Context, client psclient.PSClient, org, database, branchName, mainBranch string, keyspaces []string, password *ps.DatabaseBranchPassword) error {
	// Fetch main schema via API (stable, not recently modified) and branch
	// schema via MySQL (real-time, avoids API staleness after RefreshSchema).
	mainSchema, err := e.fetchDatabaseSchema(ctx, client, org, database, mainBranch, keyspaces)
	if err != nil {
		return fmt.Errorf("fetch main schema: %w", err)
	}
	branchSchema, err := e.fetchBranchSchemaViaMySQL(ctx, password, keyspaces)
	if err != nil {
		return fmt.Errorf("fetch branch schema via MySQL: %w", err)
	}

	// Build a Namespace from main's schema so we can use diffKeyspace.
	// This diffs branch (current) against main (desired) — any changes
	// mean the branch is ahead of main.
	for _, ks := range keyspaces {
		mainTables := mainSchema[ks]
		branchTables := branchSchema[ks]

		// Quick length check — different table counts means mismatch
		if len(branchTables) != len(mainTables) {
			return fmt.Errorf("keyspace %s: branch has %d tables, main has %d — branch has stale state from a previous apply",
				ks, len(branchTables), len(mainTables))
		}

		// Use Spirit to diff branch vs main (normalized comparison)
		mainNS := &schema.Namespace{Files: make(map[string]string)}
		for _, t := range mainTables {
			mainNS.Files[t.Name+".sql"] = t.Schema + ";"
		}

		// mainNS carries only table files, so this diff never reads a
		// VSchema and the policy is not reached today. It is the re-read
		// policy because this gate acts on its answer (a difference means
		// the branch is stale), which is what a VSchema comparison added
		// here would need.
		diff, diffErr := e.diffKeyspace(ctx, client, org, database, branchName, ks, mainNS, branchSchema, rereadMissingVSchema)
		if diffErr != nil {
			return fmt.Errorf("diff branch vs main for %s: %w", ks, diffErr)
		}
		if len(diff.tableChanges) > 0 {
			return fmt.Errorf("keyspace %s: branch has %d DDL differences from main after refresh — branch has stale state from a previous apply",
				ks, len(diff.tableChanges))
		}
	}

	e.logger.Info("branch schema matches main", "branch", branchName, "keyspaces", len(keyspaces))
	return nil
}

// vschemaAbsenceRereads and vschemaAbsenceRereadInterval bound how long a
// VSchema the API reports missing is read again under rereadMissingVSchema
// before the plan is refused. keyspaceAbsenceRereads bounds how many times a
// keyspace the API reports missing is read again, after the same interval,
// before the plan takes it as absent.
var (
	vschemaAbsenceRereads        = 3
	vschemaAbsenceRereadInterval = 2 * time.Second
	keyspaceAbsenceRereads       = 1
)

// unconfirmedVSchemaAbsenceError refuses a plan for a keyspace the branch
// has but whose VSchema the API still reports missing after the bounded
// re-reads. Planning on would make the desired document the keyspace's first:
// the VSchema removal and routing mutation checks would have nothing to
// compare against, and the rollback baseline would record an empty VSchema
// that a rollback would write over the real one. A rollback plans through the
// same read, so the message names a retry of whichever command reached it
// rather than a plan alone.
type unconfirmedVSchemaAbsenceError struct {
	database string
	branch   string
	keyspace string
	reads    int
}

func (e *unconfirmedVSchemaAbsenceError) Error() string {
	return fmt.Sprintf("PlanetScale has keyspace %s on branch %s of database %s but reported no VSchema for it on %d reads, "+
		"so the plan cannot tell an absent VSchema from one the API has not caught up on. "+
		"Retry once PlanetScale shows the keyspace's VSchema. "+
		"If the keyspace has never had one, set an empty VSchema ({}) on it in PlanetScale, then retry",
		e.keyspace, e.branch, e.database, e.reads)
}

// fetchKeyspaceVSchema reads the keyspace's VSchema on branch, returning nil
// when the keyspace has none.
//
// A not-found answer means either that the keyspace has no VSchema or that the
// API has not converged after a recent write, and nothing the diff holds tells
// the two apart: a keyspace with no physical tables can still carry a VSchema,
// and the table list the diff sees has already had ignore_tables withheld from
// it. Under rereadMissingVSchema the absence is believed only for a keyspace
// the branch does not have yet, which has no VSchema to lag. That is asked of
// the keyspace by name rather than read from the keyspace listing, whose pages
// can shift and leave out a keyspace that exists, and a not-found is itself
// read again once before it is believed. For a keyspace the branch
// has, the read is repeated a bounded number of times, and a VSchema that
// stays missing refuses the plan with unconfirmedVSchemaAbsenceError rather
// than planning against an absence nothing confirms.
func (e *Engine) fetchKeyspaceVSchema(ctx context.Context, client psclient.PSClient, org, database, branch, ks string, missing missingVSchemaPolicy) (*ps.VSchema, error) {
	req := &ps.GetKeyspaceVSchemaRequest{Organization: org, Database: database, Branch: branch, Keyspace: ks}
	for attempt := 0; ; attempt++ {
		current, err := client.GetKeyspaceVSchema(ctx, req)
		if err == nil {
			if attempt > 0 {
				e.logger.Info("VSchema found after an earlier read reported it missing",
					"keyspace", ks, "branch", branch, "reads", attempt+1)
			}
			return current, nil
		}
		if !isNotFound(err) {
			return nil, fmt.Errorf("fetch VSchema for keyspace %s: %w", ks, err)
		}
		if missing == acceptMissingVSchema {
			e.logger.Info("VSchema not found for keyspace; taking it as absent for this read, the caller reads it again on a VSchema difference",
				"keyspace", ks, "branch", branch)
			return nil, nil
		}
		if attempt == 0 {
			exists, existsErr := e.keyspaceExists(ctx, client, org, database, branch, ks)
			if existsErr != nil {
				return nil, existsErr
			}
			if !exists {
				e.logger.Info("VSchema not found for a keyspace the branch does not have yet; planning the keyspace's first VSchema",
					"keyspace", ks, "branch", branch)
				return nil, nil
			}
		}
		if attempt >= vschemaAbsenceRereads {
			e.logger.Warn("VSchema still reported missing for a keyspace the branch has; refusing the plan",
				"database", database, "keyspace", ks, "branch", branch, "reads", attempt+1)
			return nil, &unconfirmedVSchemaAbsenceError{database: database, branch: branch, keyspace: ks, reads: attempt + 1}
		}
		e.logger.Info("VSchema reported missing; reading it again in case the API has not converged",
			"keyspace", ks, "branch", branch, "read", attempt+1, "delay", vschemaAbsenceRereadInterval)
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("re-read VSchema for keyspace %s: %w", ks, ctx.Err())
		case <-time.After(vschemaAbsenceRereadInterval):
		}
	}
}

// keyspaceExists reports whether branch has keyspace ks, reading it by name.
// Only a not-found answer means it does not; any other error is returned, so
// an absence is never assumed from a read that failed. The API can answer
// not-found for a keyspace created moments before while it catches up, just
// as it can for a VSchema, so a not-found is read again once, after
// vschemaAbsenceRereadInterval, before it is believed.
func (e *Engine) keyspaceExists(ctx context.Context, client psclient.PSClient, org, database, branch, ks string) (bool, error) {
	req := &ps.GetKeyspaceRequest{Organization: org, Database: database, Branch: branch, Keyspace: ks}
	for attempt := 0; ; attempt++ {
		_, err := client.GetKeyspace(ctx, req)
		if err == nil {
			return true, nil
		}
		if !isNotFound(err) {
			return false, fmt.Errorf("read keyspace %s on branch %s of database %s to confirm it has no VSchema: %w", ks, branch, database, err)
		}
		if attempt >= keyspaceAbsenceRereads {
			return false, nil
		}
		e.logger.Info("keyspace reported missing; reading it again in case the API has not converged",
			"keyspace", ks, "branch", branch, "read", attempt+1, "delay", vschemaAbsenceRereadInterval)
		select {
		case <-ctx.Done():
			return false, fmt.Errorf("re-read keyspace %s on branch %s of database %s: %w", ks, branch, database, ctx.Err())
		case <-time.After(vschemaAbsenceRereadInterval):
		}
	}
}

func (e *Engine) fetchDatabaseSchema(ctx context.Context, client psclient.PSClient, org, database, branch string, keyspaces []string) (map[string][]table.TableSchema, error) {
	var mu sync.Mutex
	result := make(map[string][]table.TableSchema, len(keyspaces))
	g, gCtx := errgroup.WithContext(ctx)
	g.SetLimit(20)

	for _, keyspace := range keyspaces {
		ks := keyspace
		g.Go(func() error {
			schemaResult, err := client.GetBranchSchema(gCtx, &ps.BranchSchemaRequest{
				Organization: org,
				Database:     database,
				Branch:       branch,
				Keyspace:     ks,
			})
			if err != nil {
				var psErr *ps.Error
				if errors.As(err, &psErr) && psErr.Code == ps.ErrNotFound {
					// Keyspace doesn't exist yet — treat as empty so all
					// tables appear as CREATEs in the diff.
					e.logger.Info("keyspace not found on branch, treating as empty",
						"keyspace", ks, "branch", branch)
					mu.Lock()
					result[ks] = nil
					mu.Unlock()
					return nil
				}
				return fmt.Errorf("fetch schema for keyspace %s: %w", ks, err)
			}

			tables := make([]table.TableSchema, len(schemaResult))
			for i, t := range schemaResult {
				tables[i] = table.TableSchema{Name: t.Name, Schema: t.Raw}
			}
			mu.Lock()
			result[ks] = tables
			mu.Unlock()
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return nil, err
	}
	return result, nil
}

func (e *Engine) fetchPlanSchema(ctx context.Context, client psclient.PSClient, org, database, branch string, creds *engine.Credentials, keyspaces []string) (map[string][]table.TableSchema, error) {
	parent, err := client.GetBranch(ctx, &ps.GetDatabaseBranchRequest{
		Organization: org,
		Database:     database,
		Branch:       branch,
	})
	if err != nil {
		return nil, fmt.Errorf("get branch %s: %w", branch, err)
	}

	if parent.SafeMigrations {
		e.logger.Debug("using PlanetScale schema API for plan", "database", database, "branch", branch)
		return e.fetchDatabaseSchema(ctx, client, org, database, branch, keyspaces)
	}

	if creds == nil || creds.DSN == "" {
		return nil, fmt.Errorf("safe schema changes are not enabled on branch %q of database %q and vtgate DSN is not configured", branch, database)
	}

	e.logger.Info("using vtgate schema for plan because PlanetScale safe schema changes are disabled", "database", database, "branch", branch)
	return e.fetchVtgateSchema(ctx, creds.DSN, keyspaces)
}

func (e *Engine) fetchVtgateSchema(ctx context.Context, dsn string, keyspaces []string) (map[string][]table.TableSchema, error) {
	var mu sync.Mutex
	result := make(map[string][]table.TableSchema, len(keyspaces))
	connections := keyspaceSchemaConnections(len(keyspaces))
	g, gCtx := errgroup.WithContext(ctx)
	g.SetLimit(keyspaceSchemaReads)

	for _, keyspace := range keyspaces {
		ks := keyspace
		g.Go(func() error {
			db, err := openVtgateKeyspaceSchemaDB(gCtx, dsn, ks, connections)
			if err != nil {
				return fmt.Errorf("get vtgate connection for keyspace %s: %w", ks, err)
			}
			defer utils.CloseAndLog(db)
			tables, err := table.LoadSchemaFromDB(gCtx, db, table.WithoutUnderscoreTables)
			if err != nil {
				return fmt.Errorf("load schema for keyspace %s: %w", ks, err)
			}
			mu.Lock()
			result[ks] = tables
			mu.Unlock()
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return nil, err
	}
	return result, nil
}

// createBranch creates branchName off parentBranch, or reads the branch back
// when PlanetScale reports the name taken. The boolean result is true in the
// second case: the branch was made by an earlier attempt, so it may already
// carry a deploy request.
func (e *Engine) createBranch(ctx context.Context, client psclient.PSClient, org, database, branchName, parentBranch string) (*ps.DatabaseBranch, bool, error) {
	getCtx, getCancel := context.WithTimeout(ctx, 10*time.Second)
	defer getCancel()

	parent, err := client.GetBranch(getCtx, &ps.GetDatabaseBranchRequest{
		Organization: org,
		Database:     database,
		Branch:       parentBranch,
	})
	if err != nil {
		return nil, false, fmt.Errorf("get parent branch: %w", err)
	}

	if !parent.SafeMigrations {
		return nil, false, fmt.Errorf("safe schema changes not enabled on branch %q of database %q — enable it in the PlanetScale console before running schema changes", parentBranch, database)
	}

	createCtx, createCancel := context.WithTimeout(ctx, 30*time.Second)
	defer createCancel()

	created, err := client.CreateBranch(createCtx, &ps.CreateDatabaseBranchRequest{
		Organization: org,
		Database:     database,
		Name:         branchName,
		ParentBranch: parentBranch,
		Region:       parent.Region.Slug,
	})
	if err != nil {
		// Idempotent: if branch exists, return it
		if isBranchNameTakenError(err) {
			e.logger.Info("branch already exists, reusing", "organization", org, "database", database, "branch", branchName)
			existing, err := client.GetBranch(ctx, &ps.GetDatabaseBranchRequest{
				Organization: org,
				Database:     database,
				Branch:       branchName,
			})
			if err != nil {
				return nil, false, fmt.Errorf("read branch %s of database %s to reuse it after its name was reported taken: %w", branchName, database, err)
			}
			return existing, true, nil
		}
		return nil, false, fmt.Errorf("create branch %s: %w", branchName, err)
	}
	return created, false, nil
}

// branchReadyPollInterval paces the readiness polls while a branch is being
// prepared. It is a variable so tests can shorten it.
var branchReadyPollInterval = 2 * time.Second

// branchReadyWait bounds how long an apply waits for one branch to become
// ready before failing.
const branchReadyWait = 30 * time.Minute

// waitForBranchReady polls until the branch reports ready. A large sharded
// database can take many minutes to branch, so the wait reports itself through
// a waitHeartbeat. The wait is bounded by branchReadyWait, so the heartbeat
// cannot keep a drive alive indefinitely.
//
// The error says which of three things ended the wait, because they call for
// different recoveries: the caller's context ending (the drive was cancelled),
// the branch not being found, or the wait running out.
func (e *Engine) waitForBranchReady(ctx context.Context, client psclient.PSClient, org, database, branchName string, emitEvent func(engine.ApplyEvent)) error {
	waitCtx, cancel := context.WithTimeout(ctx, branchReadyWait)
	defer cancel()

	ticker := time.NewTicker(branchReadyPollInterval)
	defer ticker.Stop()
	heartbeat := newWaitHeartbeat(emitEvent, fmt.Sprintf("Waiting for branch %s to be ready", branchName), map[string]string{"branch": branchName})

	var consecutiveErrors int
	for {
		select {
		case <-waitCtx.Done():
			if ctx.Err() != nil {
				return fmt.Errorf("stopped waiting for branch %s: %w", branchName, ctx.Err())
			}
			return fmt.Errorf("timeout waiting for branch %s after %s", branchName, branchReadyWait)
		case <-ticker.C:
			heartbeat.beat()
			branch, err := client.GetBranch(waitCtx, &ps.GetDatabaseBranchRequest{
				Organization: org,
				Database:     database,
				Branch:       branchName,
			})
			if err != nil {
				consecutiveErrors++
				e.logger.Warn("error checking branch status",
					"branch", branchName, "error", err, "consecutive_errors", consecutiveErrors)
				if consecutiveErrors >= 5 {
					return fmt.Errorf("branch %s not reachable after %d attempts: %w", branchName, consecutiveErrors, err)
				}
				continue
			}
			consecutiveErrors = 0
			if branch.Ready {
				return nil
			}
		}
	}
}

// isNotFound reports whether err carries a PlanetScale not-found response.
func isNotFound(err error) bool {
	var psErr *ps.Error
	return errors.As(err, &psErr) && psErr.Code == ps.ErrNotFound
}

func (e *Engine) createDeployRequest(ctx context.Context, client psclient.PSClient, org, database, branchName, intoBranch string, autoDeleteBranch bool) (*ps.DeployRequest, error) {
	// AutoCutover stays off so SchemaBot is the sole cutover actor: the deploy
	// request parks at pending_cutover and the driver completes it via Cutover
	// (or an operator does, when cutover is deferred). Letting PlanetScale cut
	// over on its own would race the driver's cutover call and move the schema
	// without SchemaBot's involvement or caller attribution.
	//
	// The client sends this setting explicitly rather than through the SDK's
	// request struct, whose omitempty tag drops a false — see
	// psclient.CreateDeployRequest. Saying it out loud is the whole point: it is
	// the only chance to say it, since the API offers no way to change
	// auto_cutover once the deploy request exists.
	return client.CreateDeployRequest(ctx, &ps.CreateDeployRequestRequest{
		Organization:     org,
		Database:         database,
		Branch:           branchName,
		IntoBranch:       intoBranch,
		AutoCutover:      false,
		AutoDeleteBranch: autoDeleteBranch,
	})
}

// openDeployRequests returns the open deploy requests that carry branch into
// intoBranch. The response is filtered again here rather than trusted to the
// request's filters, so a deploy request from another branch, into another
// branch, or already closed is never taken for one of them.
func (e *Engine) openDeployRequests(ctx context.Context, client psclient.PSClient, org, database, branch, intoBranch string) ([]*ps.DeployRequest, error) {
	listed, err := client.ListDeployRequests(ctx, &ps.ListDeployRequestsRequest{
		Organization: org,
		Database:     database,
		Branch:       branch,
		IntoBranch:   intoBranch,
		State:        deployRequestOpen,
	})
	if err != nil {
		return nil, fmt.Errorf("list open deploy requests from branch %s into %s of %s/%s: %w", branch, intoBranch, org, database, err)
	}
	var open []*ps.DeployRequest
	for _, dr := range listed {
		if dr.Branch != branch || dr.IntoBranch != intoBranch || dr.State != deployRequestOpen {
			e.logger.Debug("skipping a listed deploy request that is not open from this branch into the target branch",
				"organization", org, "database", database, "branch", branch, "into_branch", intoBranch,
				"deploy_request", dr.Number, "deploy_request_branch", dr.Branch, "deploy_request_into_branch", dr.IntoBranch, "deploy_request_state", dr.State)
			continue
		}
		open = append(open, dr)
	}
	return open, nil
}

// operatorBranch returns the development branch the operator supplied for this
// apply, or "" when SchemaBot creates its own. The apply's options are stored
// with the apply and handed back on every resume, so a fresh drive and a
// resumed one read the same answer.
func operatorBranch(options map[string]string) string {
	return options["branch"]
}

// deployRequestDeletesBranch reports whether the deploy request should delete
// its branch once it deploys. Only a branch SchemaBot created is handed to the
// deploy request for teardown; an operator-supplied branch belongs to the
// operator and outlives the deploy.
//
// Absent options mean SchemaBot created the branch, so the default answer is
// the destructive one. Callers must pass the apply's stored options as a whole,
// never a subset built for another purpose: a map that happens to omit
// "branch" hands an operator's branch to the deploy request for deletion.
func deployRequestDeletesBranch(options map[string]string) bool {
	return operatorBranch(options) == ""
}

// deployRequestCreatedEvent states, on the operator's timeline, the cutover
// ownership SchemaBot asked this deploy request to be created with.
//
// The apply's log surface carries lifecycle events, not the engine's own log
// lines, so a decision left in an engine logger is invisible to the operator
// reading the schema change. This one is settled at creation and can never be
// changed afterwards, and it is the fact an operator needs first when a schema
// change swaps without them: either SchemaBot held the cutover, and the swap
// was its call to make, or the deploy request was not created holding it.
//
// It reports the request rather than the outcome, because that is all it has:
// the created deploy request echoes back no cutover setting, so what the
// backend recorded is not knowable here. verifyCutoverHeld reads it back and is
// what turns this into a confirmed fact before a deferred cutover is deployed.
func deployRequestCreatedEvent(dr *ps.DeployRequest, branchName string) engine.ApplyEvent {
	return engine.ApplyEvent{
		Message: fmt.Sprintf("Deploy request #%d created, requesting SchemaBot hold the cutover, validating...", dr.Number),
		Metadata: map[string]string{
			"deploy_request_id":      fmt.Sprintf("%d", dr.Number),
			"deploy_request_url":     dr.HtmlURL,
			"branch":                 branchName,
			"requested_auto_cutover": "false",
		},
		NewState: state.Apply.ValidatingDeployRequest,
	}
}

// deployRequestAdoptedEvent states, on the operator's timeline, that a resume
// took over the deploy request it found open on the apply's branch instead of
// creating one. It names the deploy request as the creation event does, but
// claims no cutover request: this drive did not create it, and the drive or
// operator that did may not have left its own record on the timeline.
// newState is the phase the adoption enters, or empty when the deploy may
// already be under way and the reattach reports the phase it finds.
func deployRequestAdoptedEvent(dr *ps.DeployRequest, branchName, newState string) engine.ApplyEvent {
	return engine.ApplyEvent{
		Message: fmt.Sprintf("Resuming deploy request #%d, already open on branch %s", dr.Number, branchName),
		Metadata: map[string]string{
			"deploy_request_id":  fmt.Sprintf("%d", dr.Number),
			"deploy_request_url": dr.HtmlURL,
			"branch":             branchName,
		},
		NewState: newState,
	}
}

// verifyCutoverHeld checks that the backend is holding the cutover of a deploy
// request whose cutover the operator deferred.
//
// auto_cutover is settled when the deploy request is created and no later call
// can change it, so the create request is the only thing standing between a
// deferred cutover and a schema that swaps seconds after the deploy goes ready.
// A create request that did not arrive as sent leaves no trace on any surface
// the operator reads: the deploy request looks ordinary right up to the moment
// it cuts itself over. Reading the setting back is the only way to know the
// deferral took.
//
// Fails closed, including when the setting cannot be read — the deploy has not
// started, so refusing costs a re-run, while proceeding costs the decision the
// operator kept for themselves. A read that does not answer is read again
// before it is treated as a refusal (readCutoverSetting).
func (e *Engine) verifyCutoverHeld(ctx context.Context, client psclient.PSClient, org, database string, number uint64) error {
	autoCutover, err := e.readCutoverSetting(ctx, client, org, database, number)
	if err != nil {
		if ctx.Err() != nil {
			return fmt.Errorf("deploy request #%d was not deployed because its cutover was deferred and reading the cutover setting was interrupted: %w", number, err)
		}
		return fmt.Errorf("deploy request #%d was not deployed because its cutover was deferred and SchemaBot could not confirm the cutover is held: %w", number, err)
	}
	if autoCutover {
		return fmt.Errorf("deploy request #%d was not deployed: its cutover was deferred, but the deploy request holds auto-cutover on and would swap the schema on its own once the deploy finishes. Auto-cutover cannot be changed after a deploy request is created, so re-run the schema change to get a deploy request that holds the cutover", number)
	}
	e.logger.Info("the deploy request holds the cutover for the operator",
		"database", database, "deploy_request", number)
	return nil
}

// verifyAdoptedDeployRequestHoldsCutover checks that a deploy request the
// resume adopted, rather than created, holds auto-cutover off before it is
// deployed.
//
// Every deploy request this engine creates asks for auto-cutover off, and the
// drive is the only actor that cuts over (CO-4). An adopted deploy request was
// created by someone else, so that holds only if its setting is read back.
// Fails closed, including when the setting cannot be read, and permanently:
// the setting cannot be changed after creation, so no later drive would find
// it any different. The deploy request is left open for whoever opened it.
func (e *Engine) verifyAdoptedDeployRequestHoldsCutover(ctx context.Context, client psclient.PSClient, org, database string, number uint64) error {
	autoCutover, err := e.readCutoverSetting(ctx, client, org, database, number)
	if err != nil {
		if ctx.Err() != nil {
			return fmt.Errorf("adopted deploy request #%d was not deployed because reading its auto-cutover setting was interrupted: %w", number, err)
		}
		return engine.NewPermanentError("Deploy request #%d was not deployed. SchemaBot did not create it and could not confirm that its auto-cutover is off (%w). Close it in PlanetScale, then plan and apply again", number, err)
	}
	if autoCutover {
		return engine.NewPermanentError("Deploy request #%d was not deployed. SchemaBot did not create it, and its auto-cutover is on, so it would swap the schema as soon as the deploy finishes. Auto-cutover can't be changed after a deploy request is created. Close it in PlanetScale, then plan and apply again.", number)
	}
	e.logger.Info("the adopted deploy request holds auto-cutover off",
		"database", database, "deploy_request", number)
	return nil
}

// readCutoverSetting reads back a deploy request's auto-cutover setting.
//
// A read that does not answer is read again before it is given up on.
// Auto-cutover on is an answer and is returned immediately; anything else —
// a request that did not arrive, a response carrying no deployment, a body
// that did not decode — leaves the question open, and none of those can be
// told apart from a moment's lag from here. Seconds of re-reading is cheap
// next to failing an apply that would have been fine, and a gate that refuses
// at random is one operators learn to re-run past, which is how a gate stops
// being one. The error returned is the last read's, or the context's when the
// wait between reads was interrupted.
func (e *Engine) readCutoverSetting(ctx context.Context, client psclient.PSClient, org, database string, number uint64) (bool, error) {
	const maxAttempts = 3
	const pollInterval = 2 * time.Second

	var lastErr error
	for attempt := range maxAttempts {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return false, ctx.Err()
			case <-time.After(pollInterval):
			}
		}

		autoCutover, err := client.DeployRequestAutoCutover(ctx, org, database, number)
		if err != nil {
			lastErr = err
			e.logger.Warn("could not read the deploy request's cutover setting, reading again before refusing the deploy",
				"database", database, "deploy_request", number, "attempt", attempt+1, "error", err)
			continue
		}
		return autoCutover, nil
	}
	return false, lastErr
}

// useInstantDDL decides whether to run an eligible schema change as instant DDL.
//
// Instant DDL rewrites metadata only: the deploy executes and the schema is
// swapped in a single step, with nothing in between. That makes it the right
// way to run an eligible change — except in two cases where the in-between is
// the point:
//
//   - A deferred cutover is a decision the operator kept for themselves, and
//     instant DDL takes it: there is no pending_cutover to park at, so the
//     schema swaps the moment the deploy runs and the operator is told
//     afterwards. The row-copy path parks at the gate.
//   - A change that must keep a revert window (changesNeedRevertWindow): the
//     row-copy path retains the old data and can revert after cutover, while
//     instant DDL destroys the data the moment the deploy runs with no way
//     back.
//
// A column drop is not in the second case. It runs as instant DDL whenever
// the deploy request is eligible, the way an eligible column drop runs on
// every other engine, and so has no revert window. An operator who wants the
// window for a drop defers the cutover, which takes the row-copy path.
func useInstantDDL(dr *ps.DeployRequest, deferCutover, needsRevertWindow bool) bool {
	if dr.Deployment == nil || !dr.Deployment.InstantDDLEligible {
		return false
	}
	return !deferCutover && !needsRevertWindow
}

// changesNeedRevertWindow reports whether any DDL statement in the requested
// changes must keep a revert window, and names the operation. A statement
// needs one when it destroys existing data in any way other than dropping a
// column (ddl.UnsafeStatementBesidesColumnDrops): DROP TABLE, DROP PARTITION,
// DROP PRIMARY KEY and the rest of Spirit's unsafe set. A column drop alone
// does not.
//
// The verdict is unconditional — it does not honor allow-unsafe: the plan gate
// proves the operator intended the change, while the revert window is what
// recovers an intended change that turns out to be wrong, so passing the first
// must never remove the second. Classification failures fail closed: a
// statement that cannot be classified needs a revert window, so the deploy
// takes the row-copy path — the cost is time, never data.
func (e *Engine) changesNeedRevertWindow(changes []engine.SchemaChange, database string) (bool, string) {
	for _, sc := range changes {
		for _, tc := range sc.TableChanges {
			needsWindow, reason, err := ddl.UnsafeStatementBesidesColumnDrops(tc.DDL)
			if err != nil {
				e.logger.Warn("could not classify statement for the instant DDL decision, taking the row-copy path to keep a revert window",
					"database", database,
					"namespace", sc.Namespace,
					"ddl", tc.DDL,
					"error", err,
				)
				return true, "a statement could not be classified"
			}
			if needsWindow {
				return true, reason
			}
		}
	}
	return false, ""
}

func (e *Engine) getDeployRequest(ctx context.Context, client psclient.PSClient, org, database string, number uint64) (*ps.DeployRequest, error) {
	return client.GetDeployRequest(ctx, &ps.GetDeployRequestRequest{
		Organization: org,
		Database:     database,
		Number:       number,
	})
}

// deployDeployRequest starts a deploy request's schema change, absorbing the
// rejections that clear on their own. PlanetScale keeps rejecting the deploy
// while the deploy request's pre-deploy safety validation is still running —
// a not-ready condition, not a failure — so that rejection polls on its own
// bounded budget (deployValidationWait) instead of counting toward the
// transient-error retry bound, which validation routinely outlives. Transient
// API errors retry with backoff up to maxRetries. Any other rejection fails
// immediately.
//
// The validation wait reports itself through a waitHeartbeat; emitEvent may be
// nil outside a drive.
func (e *Engine) deployDeployRequest(ctx context.Context, client psclient.PSClient, org, database string, number uint64, instantDDL bool, emitEvent func(engine.ApplyEvent)) (*ps.DeployRequest, error) {
	heartbeat := newWaitHeartbeat(emitEvent, fmt.Sprintf("Waiting for PlanetScale to finish validating deploy request #%d", number), nil)
	var validationDeadline time.Time
	validationWaitLogged := false
	transientAttempts := 0
	for {
		dr, err := client.DeployDeployRequest(ctx, &ps.PerformDeployRequest{
			Organization: org,
			Database:     database,
			Number:       number,
			InstantDDL:   instantDDL,
		})
		if err == nil {
			return dr, nil
		}
		if transientAttempts == 0 && isApprovalRequiredError(err) {
			// PlanetScale answered the first deploy attempt that it will not
			// deploy this request until it is approved, and repeating the call
			// cannot change that. The deploy never started, so nothing needs
			// adopting: the failure is permanent, and the operator is told how
			// to proceed. The same answer to a retry proves nothing, since an
			// earlier attempt may have started the deploy, so it falls through
			// to adoptDeployAfterError like any other refusal of a retry.
			e.logger.Error("PlanetScale refused the deploy because the deploy request requires approval; failing the apply, since SchemaBot does not support deploy request approvals",
				"database", database, "deploy_request", number, "error", err)
			return nil, &engine.PermanentError{Err: &approvalRequiredError{number: number, cause: err}}
		}
		switch {
		case isDeployStillValidatingError(err):
			// The budget starts at the first validating rejection, not at the
			// first deploy attempt, so transient retries never eat into it.
			if validationDeadline.IsZero() {
				validationDeadline = time.Now().Add(deployValidationWait)
			}
			heartbeat.beat()
			if time.Now().After(validationDeadline) {
				return nil, fmt.Errorf("deploy deploy request #%d: PlanetScale was still validating the deploy request after waiting %s: %w", number, deployValidationWait, err)
			}
			if !validationWaitLogged {
				e.logger.Info("deploy rejected because the deploy request is still validating; deploy will be retried until validation completes",
					"database", database, "deploy_request", number, "poll_interval", deployValidationPollInterval, "wait_bound", deployValidationWait)
				validationWaitLogged = true
			} else {
				e.logger.Debug("deploy request still validating; retrying deploy",
					"database", database, "deploy_request", number)
			}
			select {
			case <-ctx.Done():
				return nil, fmt.Errorf("context cancelled waiting for deploy request #%d to finish validating: %w", number, ctx.Err())
			case <-time.After(deployValidationPollInterval):
			}
		case isRetryablePSError(err):
			transientAttempts++
			if transientAttempts >= maxRetries {
				return e.adoptDeployAfterError(ctx, client, org, database, number,
					fmt.Errorf("deploy deploy request #%d (after %d attempts): %w", number, maxRetries, err),
					deployRefusedByPlanetScale(err, transientAttempts))
			}
			delay := retryDelay(transientAttempts, err)
			e.logger.Warn("retrying deploy request",
				"database", database, "deploy_request", number, "attempt", transientAttempts+1, "delay", delay.Round(time.Millisecond), "error", err)
			select {
			case <-ctx.Done():
				return nil, fmt.Errorf("context cancelled retrying deploy request #%d: %w", number, ctx.Err())
			case <-time.After(delay):
			}
		default:
			return e.adoptDeployAfterError(ctx, client, org, database, number,
				fmt.Errorf("deploy deploy request #%d: %w", number, err),
				deployRefusedByPlanetScale(err, transientAttempts))
		}
	}
}

// deployRefusedByPlanetScale reports whether a failed deploy call is PlanetScale
// answering that it will not deploy the request, which shows the deploy did not
// start: an HTTP answer the SDK types as not found, permission denied or an
// invalid request, given to the first deploy attempt. Every other failure
// leaves the outcome open. A transport failure got no answer, and the deploy
// may still be in flight. An internal, malformed or retry answer, or one the
// SDK does not type, does not say the deploy was refused. A refusal given to a
// retry is not proof either: an earlier attempt may have started the deploy,
// and the refusal can be PlanetScale reporting that deploy as already under way.
func deployRefusedByPlanetScale(err error, earlierAttempts int) bool {
	if earlierAttempts > 0 {
		return false
	}
	var psErr *ps.Error
	if !errors.As(err, &psErr) {
		return false
	}
	switch psErr.Code {
	case ps.ErrNotFound, ps.ErrPermission, ps.ErrInvalid:
		return true
	default:
		return false
	}
}

// deployRequestShowsDeployAccepted reports whether a deploy request re-read
// after a failed deploy call shows that PlanetScale accepted a deploy: a deploy
// timestamp, or a deployment state a deploy request reaches only once its
// deploy is accepted (queued, running, at or in its cutover, completed, or
// being cancelled or reverted after it began). A failed state, a no-changes
// result or a state this list does not name is not an accepted deploy, so it
// is never tracked as one: the drive would report a deploy that never ran.
func deployRequestShowsDeployAccepted(dr *ps.DeployRequest) bool {
	if dr.DeployedAt != nil {
		return true
	}
	switch dr.DeploymentState {
	case deployState.Submitting, deployState.Queued,
		deployState.InProgress, deployState.InProgressVSchema,
		deployState.PendingCutover, deployState.InProgressCutover,
		deployState.Complete, deployState.CompletePendingRevert,
		deployState.InProgressCancel, deployState.CompleteCancel,
		deployState.InProgressRevert, deployState.InProgressRevertVSchema, deployState.CompleteRevert:
		return true
	default:
		return false
	}
}

// adoptDeployAfterError decides the outcome of a deploy call that failed with
// an error other than an approval or still-validating rejection. A connection
// that drops after the request was sent, or a retry PlanetScale rejects because
// an earlier attempt already started the deploy, leaves the schema change
// running remotely; failing the apply then would leave it running with nothing
// tracking it. The deploy request is re-read, and when it shows PlanetScale
// accepted the deploy it is returned so the drive tracks it.
//
// Otherwise refused, from deployRefusedByPlanetScale, decides. A refusal is
// PlanetScale's answer, so deployErr is returned even when the re-read fails.
// Without one, a re-read that fails or returns nothing, or one that still reads
// ready, leaves the outcome unknown: a deploy still in flight can move the
// request out of ready after the re-read returns. The error then carries
// engine.OutcomeUnknownError, so the drive pauses the apply and recovery
// re-reads this same deploy request, deploying it only if it still reads ready,
// instead of failing the apply or deploying another request. Any other state
// shows no deploy to track and is not one recovery would deploy, so deployErr
// is returned.
//
// A drive whose context has ended no longer owns the deploy request: it is
// handing the apply to the driver that resumes it from stored state, which
// re-reads the deploy request itself. So nothing is re-read, just as
// deployDeployRequest's waits stop when ctx ends, and the context's error is
// returned with deployErr rather than an unknown outcome the drive did not
// observe.
func (e *Engine) adoptDeployAfterError(ctx context.Context, client psclient.PSClient, org, database string, number uint64, deployErr error, refused bool) (*ps.DeployRequest, error) {
	if ctx.Err() != nil {
		e.logger.Info("drive ended during the deploy call; not re-reading the deploy request and leaving it to the driver that takes over the apply",
			"database", database, "deploy_request", number, "deploy_error", deployErr, "error", ctx.Err())
		return nil, fmt.Errorf("%w (drive ended before deploy request #%d could be re-read: %w)", deployErr, number, ctx.Err())
	}
	dr, getErr := client.GetDeployRequest(ctx, &ps.GetDeployRequestRequest{
		Organization: org,
		Database:     database,
		Number:       number,
	})
	if getErr != nil {
		if refused {
			e.logger.Warn("PlanetScale refused the deploy and re-reading the deploy request failed; failing the deploy with the refusal",
				"database", database, "deploy_request", number, "deploy_error", deployErr, "error", getErr)
			return nil, deployErr
		}
		e.logger.Warn("deploy call failed and re-reading the deploy request to check whether the deploy started also failed; reporting the deploy outcome as unknown so recovery re-reads this deploy request",
			"database", database, "deploy_request", number, "deploy_error", deployErr, "error", getErr)
		return nil, engine.NewOutcomeUnknownError("%w (re-reading deploy request #%d to check whether the deploy started also failed: %w)", deployErr, number, getErr)
	}
	if dr == nil {
		if refused {
			e.logger.Warn("PlanetScale refused the deploy and re-reading the deploy request returned nothing; failing the deploy with the refusal",
				"database", database, "deploy_request", number, "deploy_error", deployErr)
			return nil, deployErr
		}
		e.logger.Warn("deploy call failed and re-reading the deploy request returned nothing; reporting the deploy outcome as unknown so recovery re-reads this deploy request",
			"database", database, "deploy_request", number, "deploy_error", deployErr)
		return nil, engine.NewOutcomeUnknownError("%w (re-reading deploy request #%d to check whether the deploy started returned no deploy request)", deployErr, number)
	}
	if deployRequestShowsDeployAccepted(dr) {
		e.logger.Warn("deploy call failed but the deploy request shows its deploy was accepted; tracking it as deployed",
			"database", database, "deploy_request", number, "deployment_state", dr.DeploymentState,
			"deployed_at", formatDeployedAt(dr.DeployedAt), "error", deployErr)
		return dr, nil
	}
	if refused {
		e.logger.Info("PlanetScale refused the deploy and the deploy request shows no accepted deploy; failing the deploy",
			"database", database, "deploy_request", number, "deployment_state", dr.DeploymentState, "error", deployErr)
		return nil, deployErr
	}
	if dr.DeploymentState == deployState.Ready {
		e.logger.Warn("deploy call failed without a refusal from PlanetScale and the deploy request still reads ready; a deploy still in flight can start after this read, so reporting the deploy outcome as unknown so recovery re-reads this deploy request",
			"database", database, "deploy_request", number, "error", deployErr)
		return nil, engine.NewOutcomeUnknownError("%w (deploy request #%d still reads ready, which does not show that the deploy did not start)", deployErr, number)
	}
	e.logger.Info("deploy call failed and the deploy request shows no accepted deploy and is not ready; failing the deploy",
		"database", database, "deploy_request", number, "deployment_state", dr.DeploymentState, "error", deployErr)
	return nil, deployErr
}

// waitForDeployRequestPending polls a deploy request until PlanetScale finishes
// computing its schema diff and transitions it out of the pending state. The
// deploy request number is held in a local so a transient poll error never
// dereferences a nil deploy request, and the poll honors context cancellation so
// a deploy stuck in pending does not block indefinitely.
//
// A poll that fails with a retryable PlanetScale error (a 5xx, a rate limit, a
// malformed response) is retried on the next tick rather than failing the
// apply: the deploy request already exists, so giving up here would abandon it
// on PlanetScale while the caller either fails the apply or forks a fresh
// request beside it. The tolerance is bounded to maxRetries consecutive
// failures so an API that stays down still surfaces; a poll that succeeds
// resets the count. Any other error is returned at once.
//
// The wait reports itself through a waitHeartbeat and gives up after
// deployRequestPendingWait, so a deploy request PlanetScale never finishes
// diffing fails the apply instead of holding the drive forever. emitEvent may
// be nil outside a drive.
func (e *Engine) waitForDeployRequestPending(ctx context.Context, client psclient.PSClient, org, database string, dr *ps.DeployRequest, emitEvent func(engine.ApplyEvent)) (*ps.DeployRequest, error) {
	// A nil deploy request means an upstream caller never created or fetched it;
	// poll has nothing to track, so surface the invariant violation rather than
	// dereferencing it below.
	if dr == nil {
		return nil, fmt.Errorf("wait for deploy request in database %s: deploy request is nil", database)
	}

	number := dr.Number

	ticker := time.NewTicker(deployRequestPollInterval)
	defer ticker.Stop()
	heartbeat := newWaitHeartbeat(emitEvent, fmt.Sprintf("Waiting for PlanetScale to compute the schema diff of deploy request #%d", number), nil)
	deadline := time.Now().Add(deployRequestPendingWait)

	consecutiveFailures := 0
	for dr.DeploymentState == deployState.Pending {
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("context cancelled waiting for deploy request %d: %w", number, ctx.Err())
		case <-ticker.C:
		}
		if time.Now().After(deadline) {
			return nil, fmt.Errorf("deploy request #%d was still pending after %s, because PlanetScale had not finished computing its schema diff", number, ui.FormatHumanDuration(deployRequestPendingWait))
		}
		heartbeat.beat()
		next, err := e.getDeployRequest(ctx, client, org, database, number)
		if err != nil {
			consecutiveFailures++
			if !isRetryablePSError(err) || consecutiveFailures >= maxRetries {
				return nil, fmt.Errorf("poll deploy request %d: %w", number, err)
			}
			e.logger.Warn("transient error polling the pending deploy request; polling again",
				"database", database, "deploy_request", number, "consecutive_failures", consecutiveFailures, "error", err)
			continue
		}
		consecutiveFailures = 0
		dr = next
	}
	return dr, nil
}
