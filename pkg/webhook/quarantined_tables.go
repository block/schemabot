package webhook

import (
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/webhook/templates"
)

// quarantinedTables lists the dropped tables the apply's tasks moved into the
// pending drops quarantine, one per drop, in the order the tasks name them. A
// drop that ran on several targets, or on several shards, has a copy on each
// under the same drop ID; it is listed once, with the earliest expiry of its
// copies.
func quarantinedTables(tasks []*storage.Task) []templates.QuarantinedTable {
	var tables []templates.QuarantinedTable
	index := map[string]int{}
	for _, task := range tasks {
		for _, c := range task.MovedCopies {
			key := c.DropID
			if key == "" {
				key = c.SourceNamespace + "\x00" + c.SourceTable + "\x00" + c.QuarantineNamespace + "\x00" + c.QuarantineTable
			}
			i, seen := index[key]
			if !seen {
				index[key] = len(tables)
				tables = append(tables, templates.QuarantinedTable{
					Namespace: c.SourceNamespace,
					Table:     c.SourceTable,
					DropID:    c.DropID,
					ExpiresAt: c.ExpiresAt,
					Copies:    1,
				})
				continue
			}
			t := &tables[i]
			t.Copies++
			if !c.ExpiresAt.IsZero() && (t.ExpiresAt.IsZero() || c.ExpiresAt.Before(t.ExpiresAt)) {
				t.ExpiresAt = c.ExpiresAt
			}
		}
	}
	return tables
}

// quarantinedTablesSection returns the quarantined tables section to append
// to a summary body, or nothing when the body leaves no room for it under
// GitHub's comment size limit, which is logged.
func quarantinedTablesSection(section string, logger controlRejectionLogger, apply *storage.Apply, baseBody string) string {
	if section == "" {
		return ""
	}
	if len(baseBody)+len(section) > templates.GitHubIssueCommentMaxChars-templates.CommentChromeHeadroom {
		logger.Error("comment body leaves no room for the tables the schema change kept in quarantine under the GitHub comment size limit; posting without them",
			append(apply.LogAttrs(), "comment_chars", len(baseBody))...)
		return ""
	}
	return section
}
