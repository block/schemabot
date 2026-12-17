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
		for _, fn := range functionsOf(file) {
			if referencesName(fn, "EnqueueAuthorizedApply") {
				callers = append(callers, filepath.ToSlash(path)+":"+fn.Name.Name)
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

// referencesName reports whether fn selects a member called name.
func referencesName(fn *ast.FuncDecl, name string) bool {
	return firstSelection(fn, name) != noSelection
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
}

func scanAPIPackage(t *testing.T) packageScan {
	t.Helper()
	scan := packageScan{references: map[string]map[string]bool{}, functions: map[string]*ast.FuncDecl{}}
	for _, file := range parseNonTestGoFiles(t, ".") {
		for _, fn := range functionsOf(file) {
			scan.record(fn)
		}
	}
	slices.Sort(scan.applyCreators)
	scan.applyCreators = slices.Compact(scan.applyCreators)
	return scan
}

// record adds fn's name, its references, and whether it creates an apply row.
func (scan *packageScan) record(fn *ast.FuncDecl) {
	name := fn.Name.Name
	scan.functions[name] = fn
	if name == "apiRoutes" {
		scan.handlers = routeHandlerNames(fn)
	}
	if scan.references[name] == nil {
		scan.references[name] = map[string]bool{}
	}
	ast.Inspect(fn.Body, func(node ast.Node) bool {
		scan.references[name][mentionedName(node)] = true
		if call, ok := node.(*ast.CallExpr); ok && createsApplyRow(call) {
			scan.applyCreators = append(scan.applyCreators, name)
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
// no longer allows. The check follows calls by name inside this package, which
// over-approximates, so it can fail on a path that does not exist but never
// misses one that does.
func TestNoRouteQueuesAnApplyWithoutSourcePolicy(t *testing.T) {
	scan := scanAPIPackage(t)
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
	reached := reachable(scan.references, scan.handlers, map[string]bool{"ExecuteApply": true})
	for _, name := range []string{"EnqueueAuthorizedApply", "queueValidatedApply", "createStoredApply", "restoreOnlyRollback"} {
		assert.False(t, reached[name],
			"a route handler reaches %s without passing through ExecuteApply, so the apply it queues skips source policy (AZ-14)", name)
	}

	// New code that stores an apply has to be one of the known creators, which
	// sit behind queueValidatedApply. A store held in a local variable rather
	// than reached through Applies() is not seen here.
	assert.Equal(t, []string{"createStoredApply", "restoreOnlyRollback"}, scan.applyCreators,
		"the functions that create an apply row changed. Each must be reached only through ExecuteApply or EnqueueAuthorizedApply (AZ-14)")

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
func routeHandlerNames(apiRoutes *ast.FuncDecl) []string {
	var names []string
	ast.Inspect(apiRoutes.Body, func(node ast.Node) bool {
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

// createsApplyRow reports whether call stores an apply through the storage's
// Applies() store.
func createsApplyRow(call *ast.CallExpr) bool {
	method, ok := call.Fun.(*ast.SelectorExpr)
	if !ok || !strings.HasPrefix(method.Sel.Name, "Create") {
		return false
	}
	store, ok := method.X.(*ast.CallExpr)
	if !ok {
		return false
	}
	accessor, ok := store.Fun.(*ast.SelectorExpr)
	return ok && accessor.Sel.Name == "Applies"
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
	first := noSelection
	ast.Inspect(fn.Body, func(node ast.Node) bool {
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
