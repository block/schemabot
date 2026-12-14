// plan_comments.go implements PlanCommentStore for tracking posted plan
// comments so a newer plan comment for the same database can retire the ones
// it supersedes on GitHub — minimizing apply-owned comments, deleting
// unactioned ones.
package sqlstore

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/block/schemabot/pkg/storage"
	"github.com/block/spirit/pkg/utils"
)

// planCommentColumns lists all columns for SELECT queries.
const planCommentColumns = `id, repository, pull_request, database_name, database_type, environment_scope, head_sha, github_comment_id, github_node_id, up_to_date, base_schema_notice, minimized_at, deleted_at, created_at, updated_at`

// planCommentStore implements storage.PlanCommentStore using MySQL.
type planCommentStore struct {
	db       *rebindDB
	identity identityInserter
	dialect  Dialect
}

// Insert stores a newly posted plan comment and sets comment.ID.
func (s *planCommentStore) Insert(ctx context.Context, comment *storage.PlanComment) error {
	canonicalizePlanCommentIdentity(comment)

	id, err := s.identity.InsertID(ctx, s.db, `
		INSERT INTO plan_comments (repository, pull_request, database_name, database_type, environment_scope, head_sha, github_comment_id, github_node_id, up_to_date, base_schema_notice)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`, comment.Repository, comment.PullRequest, comment.DatabaseName, comment.DatabaseType,
		comment.EnvironmentScope, comment.HeadSHA, comment.GitHubCommentID, comment.GitHubNodeID, comment.UpToDate, comment.BaseSchemaNotice)
	if err != nil {
		return fmt.Errorf("insert plan comment for %s#%d database %s: %w", comment.Repository, comment.PullRequest, comment.DatabaseName, err)
	}
	comment.ID = id
	return nil
}

// ListUnretiredForSlot returns the comments neither minimized nor deleted for
// a (repository, pull_request, database) slot, ordered by id ascending.
func (s *planCommentStore) ListUnretiredForSlot(ctx context.Context, repo string, pr int, database, databaseType string) ([]*storage.PlanComment, error) {
	repo = storage.CanonicalKey(repo)
	database = storage.CanonicalKey(database)
	databaseType = storage.CanonicalKey(databaseType)
	rows, err := s.db.QueryContext(ctx, `
		SELECT `+planCommentColumns+`
		FROM plan_comments
		WHERE repository = ? AND pull_request = ? AND database_name = ? AND database_type = ? AND minimized_at IS NULL AND deleted_at IS NULL
		ORDER BY id
	`, repo, pr, database, databaseType)
	if err != nil {
		return nil, fmt.Errorf("query unretired plan comments for %s#%d database %s: %w", repo, pr, database, err)
	}
	return collectPlanComments(rows, fmt.Sprintf("%s#%d database %s", repo, pr, database))
}

// ListForSlot returns every comment recorded for a (repository, pull_request,
// database) slot, retired ones included, ordered by id ascending.
func (s *planCommentStore) ListForSlot(ctx context.Context, repo string, pr int, database, databaseType string) ([]*storage.PlanComment, error) {
	repo = storage.CanonicalKey(repo)
	database = storage.CanonicalKey(database)
	databaseType = storage.CanonicalKey(databaseType)
	rows, err := s.db.QueryContext(ctx, `
		SELECT `+planCommentColumns+`
		FROM plan_comments
		WHERE repository = ? AND pull_request = ? AND database_name = ? AND database_type = ?
		ORDER BY id
	`, repo, pr, database, databaseType)
	if err != nil {
		return nil, fmt.Errorf("query plan comments for %s#%d database %s: %w", repo, pr, database, err)
	}
	return collectPlanComments(rows, fmt.Sprintf("%s#%d database %s", repo, pr, database))
}

// ListUnretiredForRepoPR returns the comments neither minimized nor deleted
// for a whole pull request, across every database, ordered by id ascending.
// The slot query above answers "what did this database's newest comment
// supersede"; this one answers "what is still visible on this PR", which a
// caller that resolved no database has no other way to ask. The (repository,
// pull_request) prefix of the slot index serves it.
func (s *planCommentStore) ListUnretiredForRepoPR(ctx context.Context, repo string, pr int) ([]*storage.PlanComment, error) {
	repo = storage.CanonicalKey(repo)
	rows, err := s.db.QueryContext(ctx, `
		SELECT `+planCommentColumns+`
		FROM plan_comments
		WHERE repository = ? AND pull_request = ? AND minimized_at IS NULL AND deleted_at IS NULL
		ORDER BY id
	`, repo, pr)
	if err != nil {
		return nil, fmt.Errorf("query unretired plan comments for %s#%d: %w", repo, pr, err)
	}
	return collectPlanComments(rows, fmt.Sprintf("%s#%d", repo, pr))
}

// collectPlanComments drains a plan comment result set. scope names what was
// queried so a scan failure says which listing broke.
func collectPlanComments(rows *sql.Rows, scope string) ([]*storage.PlanComment, error) {
	defer utils.CloseAndLog(rows)

	var comments []*storage.PlanComment
	for rows.Next() {
		comment, err := scanPlanComment(rows)
		if err != nil {
			return nil, fmt.Errorf("scan plan comment for %s: %w", scope, err)
		}
		comments = append(comments, comment)
	}
	return comments, rows.Err()
}

// MarkMinimized stamps minimized_at after the GitHub minimize call succeeded.
// An already-minimized row is not an error.
func (s *planCommentStore) MarkMinimized(ctx context.Context, id int64) error {
	_, err := s.db.ExecContext(ctx, `
		UPDATE plan_comments
		SET minimized_at = `+s.dialect.CurrentTimestamp(TimestampPrecisionDefault)+`,
		    updated_at = `+s.dialect.CurrentTimestamp(TimestampPrecisionDefault)+`
		WHERE id = ? AND minimized_at IS NULL
	`, id)
	if err != nil {
		return fmt.Errorf("mark plan comment %d minimized: %w", id, err)
	}
	return nil
}

// UnmarkDeleted clears deleted_at on a comment whose GitHub delete did not
// happen. A row that is not marked deleted is not an error.
func (s *planCommentStore) UnmarkDeleted(ctx context.Context, id int64) error {
	_, err := s.db.ExecContext(ctx, `
		UPDATE plan_comments
		SET deleted_at = NULL,
		    updated_at = `+s.dialect.CurrentTimestamp(TimestampPrecisionDefault)+`
		WHERE id = ? AND deleted_at IS NOT NULL
	`, id)
	if err != nil {
		return fmt.Errorf("clear the deleted mark of plan comment %d: %w", id, err)
	}
	return nil
}

// MarkDeleted stamps deleted_at. The sweep stamps it before the GitHub delete
// call. It reports whether this call stamped the row; an already-deleted or
// missing row reports false and is not an error.
func (s *planCommentStore) MarkDeleted(ctx context.Context, id int64) (bool, error) {
	result, err := s.db.ExecContext(ctx, `
		UPDATE plan_comments
		SET deleted_at = `+s.dialect.CurrentTimestamp(TimestampPrecisionDefault)+`,
		    updated_at = `+s.dialect.CurrentTimestamp(TimestampPrecisionDefault)+`
		WHERE id = ? AND deleted_at IS NULL
	`, id)
	if err != nil {
		return false, fmt.Errorf("mark plan comment %d deleted: %w", id, err)
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("read rows affected marking plan comment %d deleted: %w", id, err)
	}
	return rows == 1, nil
}

// canonicalizePlanCommentIdentity folds the identity keys that appear in this
// store's SQL predicates. EnvironmentScope is deliberately not folded: no
// query filters on it, and its consumers compare it in Go against values built
// fresh from configured environment names, so folding only the stored side
// would break those comparisons.
func canonicalizePlanCommentIdentity(comment *storage.PlanComment) {
	comment.Repository = storage.CanonicalKey(comment.Repository)
	comment.DatabaseName = storage.CanonicalKey(comment.DatabaseName)
	comment.DatabaseType = storage.CanonicalKey(comment.DatabaseType)
}

// scanPlanComment scans plan comment data from any scanner (Row or Rows).
func scanPlanComment(s scanner) (*storage.PlanComment, error) {
	var comment storage.PlanComment
	err := s.Scan(
		&comment.ID, &comment.Repository, &comment.PullRequest,
		&comment.DatabaseName, &comment.DatabaseType, &comment.EnvironmentScope,
		&comment.HeadSHA, &comment.GitHubCommentID, &comment.GitHubNodeID, &comment.UpToDate, &comment.BaseSchemaNotice,
		&comment.MinimizedAt, &comment.DeletedAt, &comment.CreatedAt, &comment.UpdatedAt,
	)
	if err != nil {
		return nil, err
	}
	return &comment, nil
}
