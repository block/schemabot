package webhook

import (
	"testing"

	"github.com/stretchr/testify/assert"

	ghclient "github.com/block/schemabot/pkg/github"
)

// The schemabot.yaml of a database is looked up in its schema root and the
// directory above it: the root itself, an environment subdirectory, or the
// directory an environment's link points to, all keep their config one level
// up at most.
func TestConfigDirsForSchemaPath(t *testing.T) {
	assert.Equal(t, []string{"schema/orders", "schema"}, configDirsForSchemaPath("schema/orders"))
	assert.Equal(t, []string{"schema/base", "schema"}, configDirsForSchemaPath("schema/base"), "schema/staging links to schema/base")
	assert.Equal(t, []string{"schema", "."}, configDirsForSchemaPath("schema"))
	assert.Equal(t, []string{"."}, configDirsForSchemaPath("."))
}

// SchemaBot plans a removed change's database, and settles its row, only for
// an open pull request still at the head the block was written on, from an
// author it plans for without being asked.
func TestRemovedSchemaPlanRefusal(t *testing.T) {
	member := ghclient.PullRequestInfo{State: "open", HeadSHA: "abc123", HeadRepo: "octocat/hello-world", BaseRepo: "octocat/hello-world", AuthorAssociation: "MEMBER"}
	closed, moved, fork := member, member, member
	closed.State = "closed"
	moved.HeadSHA = "def999"
	fork.HeadRepo, fork.AuthorAssociation = "stranger/hello-world", "NONE"

	assert.Empty(t, removedSchemaPlanRefusal(&member, "abc123"))
	assert.Equal(t, "the pull request is not open", removedSchemaPlanRefusal(&closed, "abc123"))
	assert.Equal(t, "the pull request head moved", removedSchemaPlanRefusal(&moved, "abc123"))
	assert.Equal(t, "SchemaBot does not plan this pull request's author's changes on its own", removedSchemaPlanRefusal(&fork, "abc123"))
}
