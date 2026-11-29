package api

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/apitypes"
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
}

func (r *releaseStorage) ArtifactReleases() storage.ArtifactReleaseStore { return r.releases }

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
		return LeftConstraints(t.Context(), &releaseStorage{releases: store}, slog.Default(), apply)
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
