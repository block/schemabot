package api

import (
	"encoding/json"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"maps"
	"net/http"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	apitypes "github.com/block/schemabot/pkg/apitypes"
)

// parseNonTestGoFiles parses every non-test Go file under root, keyed by path.
// Directories that start with a dot, and bin, are skipped.
func parseNonTestGoFiles(t *testing.T, root string) map[string]*ast.File {
	t.Helper()
	files := map[string]*ast.File{}
	fileSet := token.NewFileSet()
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() {
			return skipScanDir(path, root, entry)
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		file, parseErr := parser.ParseFile(fileSet, path, nil, parser.SkipObjectResolution)
		if parseErr != nil {
			return fmt.Errorf("parse %s: %w", path, parseErr)
		}
		files[path] = file
		return nil
	})
	require.NoError(t, err)
	require.NotEmpty(t, files, "no non-test Go files found under %s; the scan root is wrong", root)
	return files
}

// skipScanDir skips hidden directories, such as worktrees, and build output.
func skipScanDir(path, root string, entry fs.DirEntry) error {
	if path == root {
		return nil
	}
	if strings.HasPrefix(entry.Name(), ".") {
		return filepath.SkipDir
	}
	if entry.Name() == "bin" {
		return filepath.SkipDir
	}
	return nil
}

// functionsOf returns the functions and methods in file that have a body.
func functionsOf(file *ast.File) []*ast.FuncDecl {
	var functions []*ast.FuncDecl
	for _, decl := range file.Decls {
		if fn, ok := decl.(*ast.FuncDecl); ok && fn.Body != nil {
			functions = append(functions, fn)
		}
	}
	return functions
}

// bodiesOf returns, by name, the body of each function in file and the value of
// each package-level variable or constant, so a binding such as
// `var enqueue = (*Service).EnqueueAuthorizedApply` is read like a function
// that references what it binds.
func bodiesOf(file *ast.File) map[string]ast.Node {
	bodies := map[string]ast.Node{}
	for _, fn := range functionsOf(file) {
		bodies[fn.Name.Name] = fn.Body
	}
	for _, decl := range file.Decls {
		gen, ok := decl.(*ast.GenDecl)
		if !ok {
			continue
		}
		for _, spec := range gen.Specs {
			addValueBodies(bodies, spec)
		}
	}
	return bodies
}

// addValueBodies records the values of a package-level var or const spec under
// each name the spec declares.
func addValueBodies(bodies map[string]ast.Node, spec ast.Spec) {
	value, ok := spec.(*ast.ValueSpec)
	if !ok || len(value.Values) == 0 {
		return
	}
	values := &ast.CompositeLit{Elts: value.Values}
	for _, name := range value.Names {
		bodies[name.Name] = values
	}
}

// TestEnqueueAuthorizedApplyHasNoInRepositoryCaller pins AZ-14: the entry point
// that queues an apply without evaluating source policy is for host code that
// has already gated its own callers, so nothing in this repository calls it. A
// call from the HTTP handlers or the webhook handler, which serve requests from
// outside the process, would queue an apply no source policy ever saw.
//
// A caller that belongs here, such as a host command that authorizes its own
// callers before queueing, goes in inProcessCallers with the reason its callers
// are already authorized. Embedding hosts live in their own repositories and
// are not in this scan.
func TestEnqueueAuthorizedApplyHasNoInRepositoryCaller(t *testing.T) {
	inProcessCallers := map[string]string{}

	var callers []string
	for path, file := range parseNonTestGoFiles(t, filepath.Join("..", "..")) {
		for name, body := range bodiesOf(file) {
			if firstSelectionIn(body, "EnqueueAuthorizedApply") != noSelection {
				callers = append(callers, filepath.ToSlash(path)+":"+name)
			}
		}
	}

	for _, caller := range callers {
		assert.Contains(t, inProcessCallers, caller,
			"%s references EnqueueAuthorizedApply, which skips source policy (AZ-14). Queue through ExecuteApply, or add this caller to inProcessCallers with the reason its callers are already authorized", caller)
	}
	for caller, reason := range inProcessCallers {
		assert.Contains(t, callers, caller, "inProcessCallers lists %s (%s), which no longer calls EnqueueAuthorizedApply", caller, reason)
	}
}

// noSelection is the position firstSelection reports when there is no match,
// past the end of any file.
const noSelection = token.Pos(1<<31 - 1)

// isSelectionOf reports whether node selects a member called name.
func isSelectionOf(node ast.Node, name string) bool {
	selector, ok := node.(*ast.SelectorExpr)
	return ok && selector.Sel.Name == name
}

// packageScan is what TestNoRouteQueuesAnApplyWithoutSourcePolicy reads out of
// pkg/api's non-test files.
type packageScan struct {
	// references maps a function name to every name its body mentions.
	references map[string]map[string]bool
	// handlers are the handlers named by the route table.
	handlers []string
	// applyCreators are the functions that call a create method on the apply
	// store.
	applyCreators []string
	functions     map[string]*ast.FuncDecl
	// declarations counts the functions, methods, and interface methods
	// declared under each name.
	declarations map[string]int
}

func scanAPIPackage(t *testing.T) packageScan {
	t.Helper()
	scan := packageScan{references: map[string]map[string]bool{}, functions: map[string]*ast.FuncDecl{}, declarations: map[string]int{}}
	for _, file := range parseNonTestGoFiles(t, ".") {
		for _, fn := range functionsOf(file) {
			scan.functions[fn.Name.Name] = fn
		}
		countDeclarations(scan.declarations, file)
		for name, body := range bodiesOf(file) {
			scan.record(name, body)
		}
	}
	slices.Sort(scan.applyCreators)
	scan.applyCreators = slices.Compact(scan.applyCreators)
	return scan
}

// record adds a body's name, its references, and whether it may create an
// apply row.
func (scan *packageScan) record(name string, body ast.Node) {
	if name == "apiRoutes" {
		scan.handlers = routeHandlerNames(body)
	}
	if scan.references[name] == nil {
		scan.references[name] = map[string]bool{}
	}
	ast.Inspect(body, func(node ast.Node) bool {
		scan.references[name][mentionedName(node)] = true
		return true
	})
	if mayCreateApplyRow(body) {
		scan.applyCreators = append(scan.applyCreators, name)
	}
}

// countDeclarations adds to counts, by name, each function, method, and
// interface method that file declares.
func countDeclarations(counts map[string]int, file *ast.File) {
	ast.Inspect(file, func(node ast.Node) bool {
		switch n := node.(type) {
		case *ast.FuncDecl:
			counts[n.Name.Name]++
		case *ast.InterfaceType:
			for _, field := range n.Methods.List {
				for _, name := range field.Names {
					counts[name.Name]++
				}
			}
		}
		return true
	})
}

// mentionedName is the identifier node names, or the member it selects, and
// empty for any other node.
func mentionedName(node ast.Node) string {
	switch n := node.(type) {
	case *ast.Ident:
		return n.Name
	case *ast.SelectorExpr:
		return n.Sel.Name
	}
	return ""
}

// TestNoRouteQueuesAnApplyWithoutSourcePolicy pins AZ-14 for the HTTP routes.
// Source policy is evaluated in ExecuteApply, so a route handler that reaches
// the code that stores an apply by any path that does not pass through
// ExecuteApply would queue an apply for a plan whose source the server's config
// no longer allows. The check follows calls by name inside this package. That
// over-approximates, so it can fail on a path that does not exist. A name
// collision can also make it under-approximate: another function or interface
// method called ExecuteApply would be blocked like the real one, so the test
// requires this package to declare exactly one. A method of that name declared
// in another package and called from here is not caught.
func TestNoRouteQueuesAnApplyWithoutSourcePolicy(t *testing.T) {
	scan := scanAPIPackage(t)
	require.Equal(t, 1, scan.declarations["ExecuteApply"],
		"pkg/api must declare exactly one ExecuteApply: the scan blocks the name, so a second declaration would hide any path through it (AZ-14)")
	require.NotEmpty(t, scan.handlers, "no route handlers found in apiRoutes; the table's shape changed")
	require.Contains(t, scan.handlers, "handleApply", "POST /api/apply is no longer in the route table")

	// The scan has to see the apply route reach the queue, or a rename would
	// leave it passing on a graph that no longer connects anything.
	connected := reachable(scan.references, []string{"handleApply"}, nil)
	for _, name := range []string{"ExecuteApply", "queueValidatedApply", "createStoredApply"} {
		assert.True(t, connected[name], "the scan no longer follows POST /api/apply to %s", name)
	}

	// With ExecuteApply taken out, no route reaches any function that stores
	// an apply, directly or on its way to being stored. Only ExecuteApply and
	// EnqueueAuthorizedApply may.
	// apiRoutes is a root too, so a handler written inline in the table, or
	// wrapped in another call, is followed like a named one.
	roots := append(slices.Clone(scan.handlers), "apiRoutes")
	reached := reachable(scan.references, roots, map[string]bool{"ExecuteApply": true})
	for _, name := range []string{"EnqueueAuthorizedApply", "queueValidatedApply", "createStoredApply", "restoreOnlyRollback"} {
		assert.False(t, reached[name],
			"a route handler reaches %s without passing through ExecuteApply, so the apply it queues skips source policy (AZ-14)", name)
	}

	// New code that stores an apply has to be one of the known creators, which
	// sit behind queueValidatedApply. Code that hands the apply store somewhere
	// the scan cannot follow counts as a creator unless it is listed in
	// readOnlyStoreHolders with the reason the store is only read there.
	readOnlyStoreHolders := map[string]string{
		"RoutingTernClient": "passes the store to tern.RoutingClient as an ApplyLookup, whose one method, GetByApplyIdentifier, only reads",
	}
	var creators []string
	for _, name := range scan.applyCreators {
		if _, readOnly := readOnlyStoreHolders[name]; !readOnly {
			creators = append(creators, name)
		}
	}
	assert.Equal(t, []string{"createStoredApply", "restoreOnlyRollback"}, creators,
		"the functions that may create an apply row changed. Each must be reached only through ExecuteApply or EnqueueAuthorizedApply (AZ-14), or, if it only reads the store, be listed in readOnlyStoreHolders with the reason")
	for name, reason := range readOnlyStoreHolders {
		assert.Contains(t, scan.applyCreators, name, "readOnlyStoreHolders lists %s (%s), which no longer hands the store on", name, reason)
	}

	// ExecuteApply evaluates source policy before it queues, and that
	// evaluation is the server config's check.
	executeApply := scan.functions["ExecuteApply"]
	require.NotNil(t, executeApply, "ExecuteApply not found")
	assert.Less(t, firstSelection(executeApply, "authorizeStoredPlanSource"), firstSelection(executeApply, "queueValidatedApply"),
		"ExecuteApply must evaluate source policy before it queues the apply (AZ-14)")
	assert.True(t, scan.references["authorizeStoredPlanSource"]["AuthorizePlanSource"],
		"authorizeStoredPlanSource no longer calls ServerConfig.AuthorizePlanSource (AZ-14)")
}

// routeHandlerNames returns the handler named by each entry of the route table
// that apiRoutes returns.
func routeHandlerNames(apiRoutes ast.Node) []string {
	var names []string
	ast.Inspect(apiRoutes, func(node ast.Node) bool {
		route, ok := node.(*ast.CompositeLit)
		if !ok || len(route.Elts) != 2 {
			return true
		}
		if _, isPattern := route.Elts[0].(*ast.BasicLit); !isPattern {
			return true
		}
		if handler, ok := route.Elts[1].(*ast.SelectorExpr); ok {
			names = append(names, handler.Sel.Name)
		}
		return true
	})
	return names
}

// applyStoreCreators classifies every ApplyStore method by whether it may insert
// an apply row. TestApplyStoreMethodsAreClassified fails when the interface
// gains a method this map does not list, so a new inserter under another name,
// such as Upsert, cannot slip past mayCreateApplyRow.
var applyStoreCreators = map[string]bool{
	"Create": true, "CreateWithTasks": true, "CreateWithTasksAndOperations": true, "CreateWithGroupedOperations": true,
	// AttachOperationWithTasks adds rows to an apply that already exists.
	"AttachOperationWithTasks": false,
	// These only read.
	"Get": false, "GetByApplyIdentifier": false, "GetByIdempotencyKey": false, "GetByPlan": false,
	"GetByLock": false, "GetByLockAndPendingPlan": false, "GetByDatabase": false, "GetLatestByDatabase": false,
	"GetNextOnDeployment": false, "GetRecent": false, "CountRecentByState": false, "GetInProgress": false,
	"GetUnsettled": false, "GetSupersededBy": false, "GetByPR": false, "ExistsForDatabaseHead": false,
	"FindStuckPendingApplies": false, "FindNextApplyForStopReconciliation": false,
	"FindNextApplyForOperationProjection": false, "FindMissingSummaryComment": false,
	"FindTerminalWithInProgressCheck": false, "FindTerminalWithUnpublishedCheck": false,
	"ListAppliesHeldByEndedOperation": false, "UnsettledWorkOnTarget": false, "CheckLease": false,
	// These change an apply that already exists.
	"Update": false, "UpdateDerivedState": false, "ClaimApplyByID": false, "Heartbeat": false, "ReleaseClaim": false,
	"MarkStaleApplyRetryable": false, "SetRevertSkipped": false, "MarkSuperseded": false, "ExpireRetryable": false,
	"SettleAppliesStoppedForEndedOperation": false, "ExpireRetryableOperations": false,
	// These run a callback under a lock or election. A Create call inside the
	// callback is in the caller's body, where the scan sees it.
	"WithExclusiveTarget": false, "WithTargetHeld": false, "WithBranchReconcileElection": false,
	"WithStorageRetentionElection": false,
}

// TestApplyStoreMethodsAreClassified keeps applyStoreCreators in step with the
// ApplyStore interface.
func TestApplyStoreMethodsAreClassified(t *testing.T) {
	file, err := parser.ParseFile(token.NewFileSet(), filepath.Join("..", "storage", "storage.go"), nil, parser.SkipObjectResolution)
	require.NoError(t, err)
	methods := interfaceMethods(file, "ApplyStore")
	require.NotEmpty(t, methods, "ApplyStore not found in pkg/storage/storage.go")
	assert.ElementsMatch(t, slices.Collect(maps.Keys(applyStoreCreators)), methods,
		"ApplyStore's methods changed. List each new method in applyStoreCreators, true if it may insert an apply row (AZ-14)")
}

// interfaceMethods returns the method names of the interface type called name
// in file. An embedded interface is returned as "(embedded)", so a test that
// compares the list fails instead of missing its methods.
func interfaceMethods(file *ast.File, name string) []string {
	var methods []string
	ast.Inspect(file, func(node ast.Node) bool {
		spec, ok := node.(*ast.TypeSpec)
		if !ok || spec.Name.Name != name {
			return true
		}
		if iface, ok := spec.Type.(*ast.InterfaceType); ok {
			for _, field := range iface.Methods.List {
				methods = append(methods, fieldNames(field)...)
			}
		}
		return false
	})
	return methods
}

// fieldNames is the names a field declares, or "(embedded)" for an unnamed one.
func fieldNames(field *ast.Field) []string {
	if len(field.Names) == 0 {
		return []string{"(embedded)"}
	}
	var names []string
	for _, n := range field.Names {
		names = append(names, n.Name)
	}
	return names
}

// mayCreateApplyRow reports whether body calls an ApplyStore method that may
// insert an apply row (see applyStoreCreators), either on Applies() itself or
// on a variable assigned from it. Any other
// use of the store, such as passing it to a call or storing it in a field,
// fails closed, because the scan cannot follow the store from there.
func mayCreateApplyRow(body ast.Node) bool {
	stores := applyStoreUses{aliases: map[string]bool{}}
	ast.Inspect(body, stores.visit)
	return stores.creates || stores.escapes > 0
}

// applyStoreUses counts how a body uses the apply store.
type applyStoreUses struct {
	aliases map[string]bool // variables assigned from Applies()
	creates bool            // a method that may insert an apply row is called on the store
	escapes int             // Applies() calls neither called on nor assigned
}

func (u *applyStoreUses) visit(node ast.Node) bool {
	switch n := node.(type) {
	case *ast.AssignStmt:
		u.recordAliases(n)
	case *ast.CallExpr:
		u.recordCall(n)
	case *ast.BinaryExpr:
		u.recordNilCheck(n)
	}
	return true
}

// recordNilCheck offsets the escape counted for Applies() in a comparison with
// nil, such as `s.storage.Applies() == nil`, which only checks the store exists.
func (u *applyStoreUses) recordNilCheck(cmp *ast.BinaryExpr) {
	storeVsNil := isAppliesCall(cmp.X) && isNilIdent(cmp.Y)
	nilVsStore := isAppliesCall(cmp.Y) && isNilIdent(cmp.X)
	if storeVsNil || nilVsStore {
		u.escapes--
	}
}

func isNilIdent(expr ast.Expr) bool {
	ident, ok := expr.(*ast.Ident)
	return ok && ident.Name == "nil"
}

// recordAliases notes each variable assigned from Applies(). Inspect visits the
// right side afterwards, so recordCall offsets the escape it counts there.
func (u *applyStoreUses) recordAliases(assign *ast.AssignStmt) {
	for i, rhs := range assign.Rhs {
		ident, ok := assignedIdent(assign, i)
		if ok && isAppliesCall(rhs) {
			u.aliases[ident] = true
			u.escapes--
		}
	}
}

// recordCall counts an Applies() call as an escape, and undoes that when the
// call is the receiver of a method; a method that may insert an apply row, on
// the store or an alias of it, marks the body as a creator.
func (u *applyStoreUses) recordCall(call *ast.CallExpr) {
	if isAppliesCall(call) {
		u.escapes++
	}
	method, ok := call.Fun.(*ast.SelectorExpr)
	if !ok {
		return
	}
	onStore := isAppliesCall(method.X)
	if onStore {
		u.escapes--
	}
	if onStore || u.isAlias(method.X) {
		u.creates = u.creates || applyStoreCreators[method.Sel.Name]
	}
}

func (u *applyStoreUses) isAlias(expr ast.Expr) bool {
	ident, ok := expr.(*ast.Ident)
	return ok && u.aliases[ident.Name]
}

// assignedIdent is the variable on the left of the i-th value of assign.
func assignedIdent(assign *ast.AssignStmt, i int) (string, bool) {
	if len(assign.Lhs) != len(assign.Rhs) {
		return "", false
	}
	ident, ok := assign.Lhs[i].(*ast.Ident)
	if !ok || ident.Name == "_" {
		return "", false
	}
	return ident.Name, true
}

// isAppliesCall reports whether node is a call of an Applies method.
func isAppliesCall(node ast.Node) bool {
	call, ok := node.(*ast.CallExpr)
	return ok && isSelectionOf(call.Fun, "Applies")
}

// reachable returns every function name reachable from roots through
// references, without entering a name in blocked.
func reachable(references map[string]map[string]bool, roots []string, blocked map[string]bool) map[string]bool {
	seen := map[string]bool{}
	queue := slices.Clone(roots)
	for len(queue) > 0 {
		name := queue[0]
		queue = queue[1:]
		if seen[name] || blocked[name] {
			continue
		}
		seen[name] = true
		queue = append(queue, slices.Collect(maps.Keys(references[name]))...)
	}
	return seen
}

// firstSelection is the source position of the first selection of name in fn,
// or noSelection when fn never selects it.
func firstSelection(fn *ast.FuncDecl, name string) token.Pos {
	return firstSelectionIn(fn.Body, name)
}

// firstSelectionIn is firstSelection over any node.
func firstSelectionIn(body ast.Node, name string) token.Pos {
	first := noSelection
	ast.Inspect(body, func(node ast.Node) bool {
		if isSelectionOf(node, name) {
			first = min(first, node.Pos())
		}
		return true
	})
	return first
}

// TestHTTPApplyRefusesAPlanWhoseSourceTheServerNoLongerAllows pins AZ-14 for
// POST /api/apply, the one route that queues an apply. The plan records the
// repository it was made from, and the server's config allows a different one
// for the database, so the request is refused with a 403 and nothing is
// queued. The same request against a config that allows the repository is
// queued, so the refusal comes from source policy and not from the fixture.
func TestHTTPApplyRefusesAPlanWhoseSourceTheServerNoLongerAllows(t *testing.T) {
	const body = `{"plan_id":"plan-1","environment":"staging"}`
	for _, tt := range []struct {
		name         string
		allowedRepos []string
		wantStatus   int
		wantQueued   bool
	}{
		{name: "repository allowed", allowedRepos: []string{"octocat/hello-world"}, wantStatus: http.StatusOK, wantQueued: true},
		{name: "repository not allowed", allowedRepos: []string{"octocat/orders"}, wantStatus: http.StatusForbidden},
	} {
		t.Run(tt.name, func(t *testing.T) {
			applies := &capturingApplyStore{}
			mockClient := &mockTernClient{isRemote: true}
			svc, tasks := newQueueApplyTestService(trustedQueueApplyTestPlan(), mockClient, applies)
			database := svc.config.Databases["testdb"]
			database.AllowedRepos = tt.allowedRepos
			svc.config.Databases["testdb"] = database

			w := serveApplyRequest(t, svc, body)

			require.Equal(t, tt.wantStatus, w.Code, w.Body.String())
			if tt.wantQueued {
				assert.NotNil(t, applies.apply, "an allowed source should be queued")
				return
			}
			var resp apitypes.ErrorResponse
			require.NoError(t, json.NewDecoder(w.Body).Decode(&resp))
			assert.Equal(t, apitypes.ErrCodeSourcePolicyDenied, resp.ErrorCode)
			assert.Nil(t, applies.apply, "a refused source must not store an apply")
			assert.Empty(t, tasks.tasks, "a refused source must not store tasks")
			assert.Nil(t, mockClient.applyReq, "a refused source must not reach the data plane")
		})
	}
}
