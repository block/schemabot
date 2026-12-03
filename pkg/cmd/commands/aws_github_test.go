package commands

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeGitHub answers the gh api calls the demo pull request makes, and
// records what was sent.
type fakeGitHub struct {
	calls    []string
	bodies   map[string]map[string]any
	comments []string
}

func (f *fakeGitHub) gh(_ context.Context, stdin []byte, args ...string) ([]byte, error) {
	call := strings.Join(args, " ")
	f.calls = append(f.calls, call)
	if stdin != nil {
		var body map[string]any
		if err := json.Unmarshal(stdin, &body); err != nil {
			return nil, err
		}
		if f.bodies == nil {
			f.bodies = map[string]map[string]any{}
		}
		f.bodies[call] = body
	}
	switch call {
	case "api repos/alex/schemabot-test":
		return []byte(`{"default_branch":"main"}`), nil
	case "api repos/alex/schemabot-test/git/ref/heads/main":
		return []byte(`{"object":{"sha":"base123"}}`), nil
	case "api --method POST repos/alex/schemabot-test/git/refs --input -":
		return []byte(`{"ref":"refs/heads/try-schemabot"}`), nil
	case "api repos/alex/schemabot-test/contents/schema/public/orders.sql?ref=try-schemabot":
		return []byte(`{"sha":"blob456"}`), nil
	case "api --method PUT repos/alex/schemabot-test/contents/schema/public/orders.sql --input -":
		return []byte(`{}`), nil
	case "api --method POST repos/alex/schemabot-test/pulls --input -":
		return []byte(`{"number":1,"html_url":"https://github.com/alex/schemabot-test/pull/1"}`), nil
	case "api repos/alex/schemabot-test/issues/1/comments":
		var comments []map[string]any
		for _, login := range f.comments {
			comments = append(comments, map[string]any{"user": map[string]any{"login": login}})
		}
		return json.Marshal(comments)
	}
	return nil, fmt.Errorf("unexpected gh call: %s", call)
}

// The demo pull request changes the sample's orders table on a new branch
// and opens a pull request for it, through GitHub's API alone.
func TestOpenDemoPR(t *testing.T) {
	fake := &fakeGitHub{}

	pr, err := openDemoPR(t.Context(), fake.gh, "alex/schemabot-test", "postgres")
	require.NoError(t, err)
	assert.Equal(t, demoPR{Number: 1, URL: "https://github.com/alex/schemabot-test/pull/1"}, pr)

	assert.Equal(t, map[string]any{"ref": "refs/heads/try-schemabot", "sha": "base123"},
		fake.bodies["api --method POST repos/alex/schemabot-test/git/refs --input -"])
	update := fake.bodies["api --method PUT repos/alex/schemabot-test/contents/schema/public/orders.sql --input -"]
	require.NotNil(t, update)
	assert.Equal(t, "blob456", update["sha"])
	assert.Equal(t, "try-schemabot", update["branch"])
	content, err := base64.StdEncoding.DecodeString(update["content"].(string))
	require.NoError(t, err)
	assert.Contains(t, string(content), "note varchar(255)")
	pull := fake.bodies["api --method POST repos/alex/schemabot-test/pulls --input -"]
	assert.Equal(t, "try-schemabot", pull["head"])
	assert.Equal(t, "main", pull["base"])
}

// The wait ends at the App's first comment, not at anyone else's.
func TestWaitForAppComment(t *testing.T) {
	fake := &fakeGitHub{comments: []string{"alex", "schemabot-alex[bot]"}}
	require.NoError(t, waitForAppComment(t.Context(), fake.gh, "alex/schemabot-test", 1, "schemabot-alex"))

	fake = &fakeGitHub{comments: []string{"alex"}}
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	err := waitForAppComment(ctx, fake.gh, "alex/schemabot-test", 1, "schemabot-alex")
	require.ErrorContains(t, err, "no comment from schemabot-alex[bot] on alex/schemabot-test#1")
}
