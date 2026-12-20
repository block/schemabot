package ui

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestFreezeUntil(t *testing.T) {
	assert.Equal(t, "until lifted", FreezeUntil(nil))
	end := time.Date(2026, 11, 22, 18, 30, 0, 0, time.FixedZone("PST", -8*60*60))
	assert.Equal(t, "until 2026-11-23T02:30:00Z", FreezeUntil(&end), "the end is shown in UTC")
}

// TestFrozenClauseNamesWhatTheFreezesCover checks that a refusal names the
// part of the environment its freezes hold, and the whole environment only
// when one of them covers it.
func TestFrozenClauseNamesWhatTheFreezesCover(t *testing.T) {
	plain := func(s string) string { return s }
	orders := FreezeScope{Databases: []string{"orders"}}
	cases := []struct {
		name   string
		scopes []FreezeScope
		want   string
	}{
		{"no scope known", nil, "staging is frozen"},
		{"whole environment", []FreezeScope{{}}, "staging is frozen"},
		{"whole environment beside a database", []FreezeScope{orders, {}}, "staging is frozen"},
		{"one database", []FreezeScope{orders}, "Database orders in staging is frozen"},
		{"two freezes on one database", []FreezeScope{orders, {Databases: []string{"orders"}}}, "Database orders in staging is frozen"},
		{"two databases", []FreezeScope{{Databases: []string{"orders", "ledger"}}}, "Databases orders and ledger in staging are frozen"},
		{"one deployment", []FreezeScope{{Deployments: []string{"eu"}}}, "Deployment eu in staging is frozen"},
		{"two deployments", []FreezeScope{{Deployments: []string{"eu", "us"}}}, "Deployments eu and us in staging are frozen"},
		{"database on deployments", []FreezeScope{{Databases: []string{"orders"}, Deployments: []string{"eu", "us"}}}, "Database orders on deployments eu and us in staging is frozen"},
		{"different parts", []FreezeScope{orders, {Deployments: []string{"eu"}}}, "Parts of staging are frozen"},
		{"same databases in another order", []FreezeScope{{Databases: []string{"orders", "ledger"}}, {Databases: []string{"ledger", "orders"}}}, "Databases orders and ledger in staging are frozen"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, FrozenClause("staging", tc.scopes, plain))
		})
	}
}

// TestFreezeScopeTextCountsLongLists checks that a freeze naming many
// databases lists a few and counts the rest, so a refusal stays short.
func TestFreezeScopeTextCountsLongLists(t *testing.T) {
	scope := FreezeScope{Databases: []string{"a", "b", "c", "d", "e"}}
	assert.Equal(t, "databases `a`, `b`, `c` and 2 more", FreezeScopeText(scope, CodeSpan))
	assert.Equal(t, "whole environment", FreezeScopeText(FreezeScope{}, CodeSpan))
}
