package templates

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/apitypes"
)

func restoredTarget(target, table, schema string) apitypes.PendingDropRestoreTarget {
	return apitypes.PendingDropRestoreTarget{
		Deployment: "dataplane", Target: target, Outcome: apitypes.PendingDropRestoreRestored,
		Restored: []apitypes.PendingDropCopy{{Table: table, DropID: "drop-3e9b0c7d21a4f586", SourceNamespace: schema, SourceTable: "users"}},
	}
}

// A database on one target restores its table and the operator is told to put
// the schema file back, since the next plan would otherwise drop it again.
func TestWritePendingDropRestoreOneTarget(t *testing.T) {
	out := captureStdout(t, func() {
		WritePendingDropRestore(&apitypes.PendingDropRestoreResponse{
			Database: "app", Environment: "staging", DropID: "drop-3e9b0c7d21a4f586", Complete: true,
			Targets: []apitypes.PendingDropRestoreTarget{restoredTarget("app-staging", "20261208143022123_users", "app")},
		})
	})
	assert.Equal(t, "Restored app.users.\n"+
		"Now restore users.sql in the schema repository. Without it, the next plan drops the table again.\n", out)
}

// On a database with several targets, a rename that failed after the checks
// leaves that target holding its copy. The operator sees which targets still
// hold one and why, that the same command restores the rest, and that the
// copies already restored need their schema file back.
func TestWritePendingDropRestoreNamesTheTargetsLeft(t *testing.T) {
	out := captureStdout(t, func() {
		WritePendingDropRestore(&apitypes.PendingDropRestoreResponse{
			Database: "app", Environment: "staging", DropID: "drop-3e9b0c7d21a4f586",
			Targets: []apitypes.PendingDropRestoreTarget{
				restoredTarget("app-shard-001", "20261208143022123_users", "app"),
				{Deployment: "dataplane", Target: "app-shard-017", Outcome: apitypes.PendingDropRestoreNotRestored, NotRestored: []string{"20261208143022456_users"}, Reason: "the target could not be reached"},
				restoredTarget("app-shard-063", "20261208143022789_users", "app"),
			},
		})
	})
	assert.Equal(t, "Restored app.users on 2 of 3 targets.\n"+
		"Not restored:\n"+
		"  dataplane/app-shard-017   20261208143022456_users   the target could not be reached\n"+
		"Run the same command again to restore the rest.\n"+
		"Now restore users.sql in the schema repository. Without it, the next plan drops the table again.\n", out)
}

// Targets whose copy the cleaner already dropped are named, so the operator
// knows the restore covered every copy that was left. Targets that use their
// own schema each restore the table into it.
func TestWritePendingDropRestoreNamesTargetsWithNoCopyLeft(t *testing.T) {
	out := captureStdout(t, func() {
		WritePendingDropRestore(&apitypes.PendingDropRestoreResponse{
			Database: "app", Environment: "staging", DropID: "drop-3e9b0c7d21a4f586", Complete: true,
			Targets: []apitypes.PendingDropRestoreTarget{
				restoredTarget("app-shard-001", "20261208143022123_users", "app_001"),
				restoredTarget("app-shard-002", "20261208143022456_users", "app_002"),
				{Deployment: "dataplane", Target: "app-shard-003", Outcome: apitypes.PendingDropRestoreNoCopy},
				{Deployment: "dataplane", Target: "app-shard-004", Outcome: apitypes.PendingDropRestoreSameServer},
			},
		})
	})
	assert.Equal(t, "Restored users in app on 2 of 2 targets.\n"+
		"No copy left on dataplane/app-shard-003, so nothing was restored there.\n"+
		"Now restore users.sql in the schema repository. Without it, the next plan drops the table again.\n", out)
}

// A restore that stopped part-way is run again. The headline counts the
// targets this run renamed back and says how many of all the targets holding
// a copy are restored, without listing the ones an earlier run restored.
func TestWritePendingDropRestoreCountsTargetsAnEarlierRunRestored(t *testing.T) {
	earlier := func(target, table string) apitypes.PendingDropRestoreTarget {
		out := restoredTarget(target, table, "app")
		out.Outcome = apitypes.PendingDropRestoreAlreadyRestored
		return out
	}
	cases := map[string]struct {
		targets []apitypes.PendingDropRestoreTarget
		want    string
	}{
		"the rest are restored": {
			targets: []apitypes.PendingDropRestoreTarget{
				earlier("app-shard-001", "20261208143022123_users"),
				restoredTarget("app-shard-017", "20261208143022456_users", "app"),
				restoredTarget("app-shard-063", "20261208143022789_users", "app"),
			},
			want: "Restored app.users on the 2 remaining targets. All 3 targets are restored.\n",
		},
		"the last one is restored": {
			targets: []apitypes.PendingDropRestoreTarget{
				earlier("app-shard-001", "20261208143022123_users"),
				restoredTarget("app-shard-017", "20261208143022456_users", "app"),
			},
			want: "Restored app.users on the last target. All 2 targets are restored.\n",
		},
		"one is still left": {
			targets: []apitypes.PendingDropRestoreTarget{
				earlier("app-shard-001", "20261208143022123_users"),
				restoredTarget("app-shard-017", "20261208143022456_users", "app"),
				{Deployment: "dataplane", Target: "app-shard-063", Outcome: apitypes.PendingDropRestoreNotRestored, NotRestored: []string{"20261208143022789_users"}, Reason: "the target could not be reached"},
			},
			want: "Restored app.users on 1 more target. 2 of 3 targets are restored.\n" +
				"Not restored:\n" +
				"  dataplane/app-shard-063   20261208143022789_users   the target could not be reached\n" +
				"Run the same command again to restore the rest.\n",
		},
		"none is restored this time": {
			targets: []apitypes.PendingDropRestoreTarget{
				earlier("app-shard-001", "20261208143022123_users"),
				{Deployment: "dataplane", Target: "app-shard-017", Outcome: apitypes.PendingDropRestoreNotRestored, NotRestored: []string{"20261208143022456_users"}, Reason: "the target could not be reached"},
			},
			want: "Did not restore app.users on the 1 target left. 1 of 2 targets are restored.\n" +
				"Not restored:\n" +
				"  dataplane/app-shard-017   20261208143022456_users   the target could not be reached\n" +
				"Run the same command again to restore the rest.\n",
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			out := captureStdout(t, func() {
				WritePendingDropRestore(&apitypes.PendingDropRestoreResponse{
					Database: "app", Environment: "staging", DropID: "drop-3e9b0c7d21a4f586", Targets: tc.targets,
				})
			})
			assert.Equal(t, tc.want+"Now restore users.sql in the schema repository. Without it, the next plan drops the table again.\n", out)
		})
	}
}

// Running a restore again after it finished renames nothing, and says the
// table was already restored.
func TestWritePendingDropRestoreSaysATableWasAlreadyRestored(t *testing.T) {
	alreadyRestored := restoredTarget("app-staging", "20261208143022123_users", "app")
	alreadyRestored.Outcome = apitypes.PendingDropRestoreAlreadyRestored
	out := captureStdout(t, func() {
		WritePendingDropRestore(&apitypes.PendingDropRestoreResponse{
			Database: "app", Environment: "staging", DropID: "drop-3e9b0c7d21a4f586", Complete: true,
			Targets: []apitypes.PendingDropRestoreTarget{alreadyRestored},
		})
	})
	assert.Equal(t, "app.users was already restored.\n"+
		"Now restore users.sql in the schema repository. Without it, the next plan drops the table again.\n", out)
}

// A restore that renamed nothing names the table it was restoring, never the
// drop ID, and says it did not restore it. Each target names the copies it
// still holds, and one whose copy expired after the check names none and is
// not offered a second run.
func TestWritePendingDropRestoreNamesTheTableWhenNothingWasRestored(t *testing.T) {
	cases := map[string]struct {
		targets []apitypes.PendingDropRestoreTarget
		want    string
	}{
		"no target restored its copy": {
			targets: []apitypes.PendingDropRestoreTarget{
				{Deployment: "dataplane", Target: "app-shard-001", Outcome: apitypes.PendingDropRestoreNotRestored, NotRestored: []string{"20261208143022123_users"}, Reason: "the target could not be reached"},
				{Deployment: "dataplane", Target: "app-shard-017", Outcome: apitypes.PendingDropRestoreNotRestored, Reason: "its copy left the quarantine after the check"},
			},
			want: "Did not restore users in app on any of the 2 targets checked.\n" +
				"Not restored:\n" +
				"  dataplane/app-shard-001   20261208143022123_users   the target could not be reached\n" +
				"  dataplane/app-shard-017                             its copy left the quarantine after the check\n" +
				"Run the same command again to restore the rest.\n",
		},
		"the only target's copy expired after the check": {
			targets: []apitypes.PendingDropRestoreTarget{
				{Deployment: "dataplane", Target: "app-staging", Outcome: apitypes.PendingDropRestoreNotRestored, Reason: "its copy left the quarantine after the check"},
			},
			want: "Did not restore users in app.\n" +
				"Not restored:\n" +
				"  dataplane/app-staging   its copy left the quarantine after the check\n",
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			out := captureStdout(t, func() {
				WritePendingDropRestore(&apitypes.PendingDropRestoreResponse{
					Database: "app", Environment: "staging", DropID: "drop-3e9b0c7d21a4f586", SourceTable: "users", Targets: tc.targets,
				})
			})
			assert.Equal(t, tc.want, out)
		})
	}
}

// A target that serves several schemas holds a copy in each. When it renames
// some and then fails, the headline counts the schemas it restored and the
// reminder still asks for the schema file, since those tables are live again.
func TestWritePendingDropRestoreCountsTheSchemasOfAPartlyRestoredTarget(t *testing.T) {
	partial := restoredTarget("app-staging", "20261208143022123_users", "app_eu")
	partial.Outcome = apitypes.PendingDropRestoreNotRestored
	partial.NotRestored = []string{"20261208143022124_users"}
	partial.Reason = "the server logs say why a rename failed"
	out := captureStdout(t, func() {
		WritePendingDropRestore(&apitypes.PendingDropRestoreResponse{
			Database: "app", Environment: "staging", DropID: "drop-3e9b0c7d21a4f586", SourceTable: "users",
			Targets: []apitypes.PendingDropRestoreTarget{partial},
		})
	})
	assert.Equal(t, "Restored app_eu.users in 1 of 2 schemas.\n"+
		"Not restored:\n"+
		"  dataplane/app-staging   20261208143022124_users   the server logs say why a rename failed\n"+
		"Run the same command again to restore the rest.\n"+
		"Now restore users.sql in the schema repository. Without it, the next plan drops the table again.\n", out)
}
