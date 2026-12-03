package api

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/tern"
)

// shardedDeploymentsEnv places one shard namespace on each target of two
// deployments: testapp-001..n in "eu" holding testapp_001..n, and
// testapp-101..(100+n) in "us" holding testapp_101..(100+n). It is the shape of
// a wide sharded app whose clusters sit behind different deployments.
func shardedDeploymentsEnv(perDeployment int) EnvironmentConfig {
	entries := func(first int) []TargetEntry {
		out := make([]TargetEntry, 0, perDeployment)
		for i := first; i < first+perDeployment; i++ {
			out = append(out, TargetEntry{Target: fmt.Sprintf("testapp-%03d", i), Namespaces: []string{fmt.Sprintf("testapp_%03d", i)}})
		}
		return out
	}
	return EnvironmentConfig{
		Deployments: map[string]DeploymentTarget{
			"eu": {Targets: entries(1)},
			"us": {Targets: entries(101)},
		},
		DeploymentOrder: []string{"eu", "us"},
	}
}

// shardedPullClient answers every shard namespace of shardedDeploymentsEnv with
// one table, and refuses a namespace a target does not hold.
func shardedPullClient(perDeployment int) *perTargetPullClient {
	byTarget := map[string]map[string]map[string]string{}
	for _, first := range []int{1, 101} {
		for i := first; i < first+perDeployment; i++ {
			byTarget[fmt.Sprintf("testapp-%03d", i)] = map[string]map[string]string{
				fmt.Sprintf("testapp_%03d", i): {"users": pullUsersDDL},
			}
		}
	}
	return namespacePullClient(byTarget)
}

func resolvedTernClients(svc *Service) []string {
	svc.ternMu.Lock()
	defer svc.ternMu.Unlock()
	keys := make([]string, 0, len(svc.ternClients))
	for key := range svc.ternClients {
		keys = append(keys, key)
	}
	return keys
}

// A pull of one shard namespace from an app with many targets asks exactly the
// target configured to hold it. Every other target is still named in the
// response with no tables, the deployment holding none of the requested
// namespace is never resolved, and the decision is logged once, naming the
// chosen target, rather than once per target left out.
func TestExecutePullSchema_NamespaceFilterAsksOnlyTheConfiguredTarget(t *testing.T) {
	const perDeployment = 20
	eu := shardedPullClient(perDeployment)
	svc := pullTargetService(t, shardedDeploymentsEnv(perDeployment), map[string]tern.Client{"eu/production": eu})
	logs := capturePullLogs(svc)

	req := pullRequest()
	req.Namespaces = []string{"testapp_007"}
	resp, err := svc.ExecutePullSchema(t.Context(), req)
	require.NoError(t, err)

	assert.Equal(t, []string{"testapp-007"}, eu.pulledTargets(), "only the target configured to hold the namespace is asked")
	assert.Equal(t, []string{"eu/production"}, resolvedTernClients(svc), "a deployment holding none of the requested namespace is never resolved")

	require.Len(t, resp.Namespaces, 1)
	assert.Equal(t, map[string]string{"users": pullUsersDDL}, resp.Namespaces["testapp_007"].Tables)
	assert.Equal(t, int32(1), resp.TableCount)
	assertTableCountMatchesNamespaces(t, resp)

	require.Len(t, resp.Targets, perDeployment*2, "every configured target is still reported")
	for i, target := range resp.Targets {
		wantTarget := fmt.Sprintf("testapp-%03d", i+1)
		wantDeployment := "eu"
		if i >= perDeployment {
			wantTarget = fmt.Sprintf("testapp-%03d", 101+i-perDeployment)
			wantDeployment = "us"
		}
		wantCount := int32(0)
		if wantTarget == "testapp-007" {
			wantCount = 1
		}
		assert.Equal(t, &apitypes.TargetDivergence{
			Deployment: wantDeployment,
			Target:     wantTarget,
			TableCount: wantCount,
			Primary:    i == 0,
			Namespaces: []string{strings.Replace(wantTarget, "testapp-", "testapp_", 1)},
		}, target)
	}

	out := logs.String()
	assert.Equal(t, 1, strings.Count(out, "pull routes a namespace-filtered request"), out)
	assert.Contains(t, out, `chosen_targets=[eu/testapp-007]`)
	assert.Contains(t, out, "requested_namespaces=[testapp_007]")
	assert.Contains(t, out, "database=testapp")
	assert.Contains(t, out, "environment=production")
	assert.NotContains(t, out, "pull skips a requested namespace", "targets left out are named once in the routing line, not one line each")
}

// A namespace listed on several targets is asked of each of them, so a pull
// never returns fewer copies of a namespace than the configuration places.
func TestExecutePullSchema_NamespaceListedOnSeveralTargetsAsksEachOfThem(t *testing.T) {
	env := EnvironmentConfig{Deployments: map[string]DeploymentTarget{
		"eu": {Targets: []TargetEntry{
			{Target: "testapp-001", Namespaces: []string{"testapp"}},
			{Target: "testapp-002", Namespaces: []string{"testapp_0"}},
		}},
		"us": {Targets: []TargetEntry{
			{Target: "testapp-003", Namespaces: []string{"testapp_0"}},
			{Target: "testapp-004", Namespaces: []string{"testapp_1"}},
		}},
	}, DeploymentOrder: []string{"eu", "us"}}
	byTarget := map[string]map[string]map[string]string{
		"testapp-001": {"testapp": {"users": pullUsersDDL}},
		"testapp-002": {"testapp_0": {"audits": pullAuditsDDL}},
		"testapp-003": {"testapp_0": {"audits": pullAuditsDDL, "users": pullUsersDDL}},
		"testapp-004": {"testapp_1": {"audits": pullAuditsDDL}},
	}
	eu, us := namespacePullClient(byTarget), namespacePullClient(byTarget)
	svc := pullTargetService(t, env, map[string]tern.Client{"eu/production": eu, "us/production": us})

	req := pullRequest()
	req.Namespaces = []string{"testapp_0"}
	resp, err := svc.ExecutePullSchema(t.Context(), req)
	require.NoError(t, err)

	assert.Equal(t, []string{"testapp-002"}, eu.pulledTargets())
	assert.Equal(t, []string{"testapp-003"}, us.pulledTargets())
	require.Len(t, resp.Targets, 4)
	assert.Equal(t, int32(1), resp.Targets[1].TableCount)
	assert.Equal(t, []apitypes.DivergedTable{{Namespace: "testapp_0", Table: "users", Difference: apitypes.DivergenceOnlyOnTarget}},
		resp.Targets[2].DivergedTables, "the second holder is compared with the first")
	assert.Empty(t, resp.Targets[0].DivergedTables)
	assert.Empty(t, resp.Targets[3].DivergedTables)
}

// A requested namespace no entry lists may be placed by live discovery on a
// target whose entry selects nothing, so every such target is still asked for
// it, as a pull of that app always did. Targets that select other namespaces
// are left out, and an environment where no entry selects anything is asked in
// full.
func TestExecutePullSchema_UnlistedNamespaceStillFansOut(t *testing.T) {
	tests := []struct {
		name         string
		env          EnvironmentConfig
		wantAsked    []string
		wantCounts   []int32
		wantUnlisted string
	}{
		{
			name: "targets selecting nothing are all asked",
			env: EnvironmentConfig{Deployment: "eu", Targets: []TargetEntry{
				{Target: "testapp-001"},
				{Target: "testapp-002"},
				{Target: "testapp-003"},
			}},
			wantAsked:    []string{"testapp-001", "testapp-002", "testapp-003"},
			wantCounts:   []int32{1, 1, 1},
			wantUnlisted: "unlisted_namespaces=[live_ns]",
		},
		{
			name: "only the targets selecting nothing are asked when others select namespaces",
			env: EnvironmentConfig{Deployment: "eu", Targets: []TargetEntry{
				{Target: "testapp-001", Namespaces: []string{"testapp_a"}},
				{Target: "testapp-002"},
				{Target: "testapp-003", Namespaces: []string{"testapp_b"}},
				{Target: "testapp-004"},
			}},
			wantAsked:    []string{"testapp-002", "testapp-004"},
			wantCounts:   []int32{0, 1, 0, 1},
			wantUnlisted: "unlisted_namespaces=[live_ns]",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			byTarget := map[string]map[string]map[string]string{}
			for _, target := range tc.env.Targets {
				byTarget[target.Target] = map[string]map[string]string{"live_ns": {"users": pullUsersDDL}}
			}
			client := namespacePullClient(byTarget)
			svc := pullTargetService(t, tc.env, map[string]tern.Client{"eu/production": client})
			logs := capturePullLogs(svc)

			req := pullRequest()
			req.Namespaces = []string{"live_ns"}
			resp, err := svc.ExecutePullSchema(t.Context(), req)
			require.NoError(t, err)

			assert.Equal(t, tc.wantAsked, client.pulledTargets())
			require.Len(t, resp.Targets, len(tc.wantCounts))
			for i, target := range resp.Targets {
				assert.Equal(t, tc.wantCounts[i], target.TableCount, target.Target)
				assert.Empty(t, target.DivergedTables, target.Target)
			}
			assert.Equal(t, map[string]string{"users": pullUsersDDL}, resp.Namespaces["live_ns"].Tables)
			assertTableCountMatchesNamespaces(t, resp)
			assert.Contains(t, logs.String(), tc.wantUnlisted)
			assert.Contains(t, logs.String(), "selected by no targets entry")
		})
	}
}

// A namespace-filtered pull answers exactly what the fan-out of the same
// environment answers for that namespace: the same schema, the same table
// count, and the same member list. The reference here pulls every member with
// no filter and keeps the requested namespace, which is what asking every
// member and discarding the rest produces.
func TestExecutePullSchema_NamespaceFilterMatchesTheFullPull(t *testing.T) {
	const perDeployment = 6
	env := shardedDeploymentsEnv(perDeployment)
	clients := func() map[string]tern.Client {
		return map[string]tern.Client{"eu/production": shardedPullClient(perDeployment), "us/production": shardedPullClient(perDeployment)}
	}

	full, err := pullTargetService(t, env, clients()).ExecutePullSchema(t.Context(), pullRequest())
	require.NoError(t, err)
	require.Len(t, full.Namespaces, perDeployment*2)

	for _, namespace := range []string{"testapp_003", "testapp_104"} {
		req := pullRequest()
		req.Namespaces = []string{namespace}
		filtered, err := pullTargetService(t, env, clients()).ExecutePullSchema(t.Context(), req)
		require.NoError(t, err, namespace)

		assert.Equal(t, map[string]string{"users": pullUsersDDL}, filtered.Namespaces[namespace].Tables)
		assert.Equal(t, full.Namespaces[namespace].Tables, filtered.Namespaces[namespace].Tables, namespace)
		require.Len(t, filtered.Namespaces, 1, namespace)
		assert.Equal(t, int32(1), filtered.TableCount, namespace)
		assertTableCountMatchesNamespaces(t, filtered)

		require.Len(t, filtered.Targets, len(full.Targets), namespace)
		for i, target := range filtered.Targets {
			assert.Equal(t, full.Targets[i].Deployment, target.Deployment, namespace)
			assert.Equal(t, full.Targets[i].Target, target.Target, namespace)
			assert.Equal(t, full.Targets[i].Primary, target.Primary, namespace)
			assert.Equal(t, full.Targets[i].Namespaces, target.Namespaces, namespace)
			wantCount := int32(0)
			if target.Holds(namespace) {
				wantCount = full.Targets[i].TableCount
			}
			assert.Equal(t, wantCount, target.TableCount, "%s %s", namespace, target.Target)
		}
	}
}

// A namespace no entry selects is refused as before, when every entry selects
// namespaces: routing never turns that refusal into an empty answer.
func TestExecutePullSchema_UnselectedNamespaceStillRefused(t *testing.T) {
	client := shardedPullClient(4)
	svc := pullTargetService(t, shardedDeploymentsEnv(4), map[string]tern.Client{"eu/production": client, "us/production": client})

	req := pullRequest()
	req.Namespaces = []string{"testapp_999"}
	_, err := svc.ExecutePullSchema(t.Context(), req)

	var unselected *UnselectedPullNamespaceError
	require.ErrorAs(t, err, &unselected)
	assert.Equal(t, []string{"testapp_999"}, unselected.Namespaces)
	assert.Empty(t, client.pulledTargets())
}
