package api

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

type listedArtifactReleases struct {
	noArtifactReleases
	releases []*storage.ArtifactRelease
	err      error
}

func (l listedArtifactReleases) ListByApply(context.Context, int64) ([]*storage.ArtifactRelease, error) {
	return l.releases, l.err
}

type releaseStorage struct {
	mockStorage
	releases storage.ArtifactReleaseStore
	applies  storage.ApplyStore
}

func (r *releaseStorage) ArtifactReleases() storage.ArtifactReleaseStore { return r.releases }
func (r *releaseStorage) Applies() storage.ApplyStore                    { return r.applies }

// nextOnDeployment answers GetNextOnDeployment with a fixed apply per
// deployment, or with err.
type nextOnDeployment struct {
	storage.ApplyStore
	next map[string]*storage.Apply
	err  error
}

func (n nextOnDeployment) GetNextOnDeployment(_ context.Context, _ *storage.Apply, deployment string) (*storage.Apply, error) {
	return n.next[deployment], n.err
}

// Progress names what a cancelled schema change left on each deployment it
// ran on: while SchemaBot retries the drop there, after it stopped retrying
// and why, and nothing for a deployment whose retry dropped every
// constraint. A release that cannot be read leaves the section out.
func TestLeftConstraintsFollowsEachRelease(t *testing.T) {
	next := time.Date(2026, 11, 29, 14, 5, 0, 0, time.UTC)
	helper := storage.ReleaseConstraint{Table: "public.users", Name: "users_name_not_null_check",
		Effect: "rejects writes that break CHECK (name IS NOT NULL)", Removal: `ALTER TABLE "public"."users" DROP CONSTRAINT "users_name_not_null_check"`}
	apply := &storage.Apply{ID: 7, ApplyIdentifier: "apply-1"}
	read := func(store listedArtifactReleases) []apitypes.LeftConstraint {
		return LeftConstraints(t.Context(), &releaseStorage{releases: store, applies: nextOnDeployment{}}, slog.Default(), apply)
	}

	left := read(listedArtifactReleases{releases: []*storage.ArtifactRelease{
		{ApplyID: 7, ApplyOperationID: 1, Deployment: "us-west", Status: storage.ArtifactReleasePending,
			Remaining: []storage.ReleaseConstraint{helper}, NextAttemptAt: next},
		{ApplyID: 7, ApplyOperationID: 2, Deployment: "eu-west", Status: storage.ArtifactReleaseAbandoned,
			Remaining: []storage.ReleaseConstraint{helper}, NextAttemptAt: next,
			LastError: "apply-2 was created on the same target, and it was planned against the table with the constraint on it"},
		{ApplyID: 7, ApplyOperationID: 3, Deployment: "ap-south", Status: storage.ArtifactReleaseCompleted},
	}})
	assert.Equal(t, []apitypes.LeftConstraint{
		{Deployment: "us-west", Table: helper.Table, Name: helper.Name, Effect: helper.Effect, Removal: helper.Removal,
			Retrying: true, NextAttemptAt: "2026-11-29T14:05:00Z"},
		{Deployment: "eu-west", Table: helper.Table, Name: helper.Name, Effect: helper.Effect, Removal: helper.Removal,
			StoppedBecause: "apply-2 was created on the same target, and it was planned against the table with the constraint on it"},
	}, left)

	assert.Nil(t, read(listedArtifactReleases{releases: []*storage.ArtifactRelease{
		{ApplyID: 7, Deployment: "us-west", Status: storage.ArtifactReleaseCompleted}}}))
	assert.Nil(t, read(listedArtifactReleases{}), "an apply that left nothing has no release")
	assert.Nil(t, read(listedArtifactReleases{err: errors.New("storage unavailable")}))
}

// warnCounter counts the warnings a reader logs.
type warnCounter struct{ warnings int }

func (w *warnCounter) Warn(string, ...any) { w.warnings++ }

// A release an expiry owes has not looked at the target yet, and a release
// left to a remote data plane never will. Neither names a constraint, so
// progress and the PR summary render nothing for them and the reader logs no
// warning about a malformed row. A pending release that has been looked at
// and still names nothing is not expected, so it does log one.
func TestLeftConstraintsRendersNothingForAReleaseThatNamesNothingByDesign(t *testing.T) {
	apply := &storage.Apply{ID: 7, ApplyIdentifier: "apply-1"}
	read := func(release *storage.ArtifactRelease) ([]apitypes.LeftConstraint, int) {
		warned := &warnCounter{}
		left := LeftConstraints(t.Context(), &releaseStorage{releases: listedArtifactReleases{releases: []*storage.ArtifactRelease{release}}, applies: nextOnDeployment{}}, warned, apply)
		return left, warned.warnings
	}

	owed := &storage.ArtifactRelease{ApplyID: 7, Deployment: "us-west", Outcome: storage.ArtifactReleaseOutcomeExpired, Status: storage.ArtifactReleasePending}
	left, warnings := read(owed)
	assert.Nil(t, left, "an owed release is not yet an operator's to-do")
	assert.Zero(t, warnings)

	remote := &storage.ArtifactRelease{ApplyID: 7, Deployment: "eu-west", Outcome: storage.ArtifactReleaseOutcomeExpired, Status: storage.ArtifactReleaseAbandoned,
		LastError: `deployment "eu-west" runs its schema changes on a remote data plane, which releases the artifacts of its own applies`}
	left, warnings = read(remote)
	assert.Nil(t, left, "a release left to a remote data plane names no constraint")
	assert.Zero(t, warnings)

	inspected := &storage.ArtifactRelease{ApplyID: 7, Deployment: "us-west", Outcome: storage.ArtifactReleaseOutcomeExpired, Status: storage.ArtifactReleasePending, Attempts: 1}
	left, warnings = read(inspected)
	assert.Nil(t, left)
	assert.Equal(t, 1, warnings, "a release retried at least once that names nothing is unexpected")
}

// An expiry settled the apply failed, so a constraint its release left reads
// as a failed schema change's, never as "expired", which the surfaces would
// show as a cancelled one's.
func TestLeftConstraintsShowsAnExpiredReleaseAsFailed(t *testing.T) {
	helper := storage.ReleaseConstraint{Table: "public.users", Name: "users_name_not_null_check"}
	apply := &storage.Apply{ID: 7, ApplyIdentifier: "apply-1"}
	releases := listedArtifactReleases{releases: []*storage.ArtifactRelease{
		{ApplyID: 7, ApplyOperationID: 1, Deployment: "us-west", Outcome: storage.ArtifactReleaseOutcomeExpired, Status: storage.ArtifactReleaseAbandoned,
			Remaining: []storage.ReleaseConstraint{helper}, LastError: "apply-2 was created on the same target"},
		{ApplyID: 7, ApplyOperationID: 2, Deployment: "eu-west", Outcome: "cancelled", Status: storage.ArtifactReleaseAbandoned,
			Remaining: []storage.ReleaseConstraint{helper}, LastError: "apply-3 was created on the same target"},
	}}
	left := LeftConstraints(t.Context(), &releaseStorage{releases: releases, applies: nextOnDeployment{}}, slog.Default(), apply)
	if assert.Len(t, left, 2) {
		assert.Equal(t, storage.ArtifactReleaseOutcomeFailed, left[0].Outcome)
		assert.Equal(t, "cancelled", left[1].Outcome, "any other outcome is shown as stored")
	}
}

// Once SchemaBot stopped retrying a drop, each constraint names the later
// apply on its deployment that was planned with it in place, and whether that
// apply finished, so the surfaces ask the operator to check it before
// dropping the constraint. A later apply that cannot be read marks the
// constraint unchecked rather than leaving it out.
func TestLeftConstraintsNamesTheLaterApply(t *testing.T) {
	helper := storage.ReleaseConstraint{Table: "public.users", Name: "users_name_not_null_check",
		Effect: "rejects writes that break CHECK (name IS NOT NULL)", Removal: `ALTER TABLE "public"."users" DROP CONSTRAINT "users_name_not_null_check"`}
	apply := &storage.Apply{ID: 7, ApplyIdentifier: "apply-1"}
	releases := listedArtifactReleases{releases: []*storage.ArtifactRelease{
		{ApplyID: 7, ApplyOperationID: 1, Deployment: "us-west", Status: storage.ArtifactReleaseAbandoned,
			Remaining: []storage.ReleaseConstraint{helper}, LastError: "apply-2 was created on the same target"},
		{ApplyID: 7, ApplyOperationID: 2, Deployment: "eu-west", Status: storage.ArtifactReleaseAbandoned,
			Remaining: []storage.ReleaseConstraint{helper}, LastError: "apply-3 was created on the same target"},
		{ApplyID: 7, ApplyOperationID: 3, Deployment: "ap-south", Status: storage.ArtifactReleaseAbandoned,
			Remaining: []storage.ReleaseConstraint{helper}, LastError: "the apply no longer exists"},
	}}
	left := LeftConstraints(t.Context(), &releaseStorage{releases: releases, applies: nextOnDeployment{next: map[string]*storage.Apply{
		"us-west": {ApplyIdentifier: "apply-2", State: state.Apply.Running},
		"eu-west": {ApplyIdentifier: "apply-3", State: state.Apply.Completed},
	}}}, slog.Default(), apply)
	if assert.Len(t, left, 3) {
		assert.Equal(t, "apply-2", left[0].LaterApply)
		assert.False(t, left[0].LaterApplyFinished, "apply-2 is still running")
		assert.Equal(t, "apply-3", left[1].LaterApply)
		assert.True(t, left[1].LaterApplyFinished, "apply-3 completed")
		assert.Empty(t, left[2].LaterApply, "no apply followed on ap-south")
		assert.False(t, left[2].LaterApplyUnchecked)
	}

	unread := LeftConstraints(t.Context(), &releaseStorage{releases: releases, applies: nextOnDeployment{err: errors.New("storage unavailable")}}, slog.Default(), apply)
	if assert.Len(t, unread, 3) {
		for _, c := range unread {
			assert.True(t, c.LaterApplyUnchecked, "deployment %s", c.Deployment)
			assert.Empty(t, c.LaterApply)
		}
	}
}
