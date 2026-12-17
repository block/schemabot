package serve

import (
	"os"
	"regexp"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// embeddingProgramBlock matches the fenced Go block under the "A data plane in
// one process" heading of docs/embedding.md, up to the closing fence.
var embeddingProgramBlock = regexp.MustCompile("(?s)### A data plane in one process\n.*?\n```go\n(.*?\n)```\n")

// The program in docs/embedding.md is the one in examples/embedded-data-plane,
// which `go build ./...` compiles. Editing one without the other fails here, so
// the guide never shows code that no longer builds.
func TestEmbeddingDocProgramMatchesExample(t *testing.T) {
	doc, err := os.ReadFile("../../docs/embedding.md")
	require.NoError(t, err)
	example, err := os.ReadFile("../../examples/embedded-data-plane/main.go")
	require.NoError(t, err)

	match := embeddingProgramBlock.FindSubmatch(doc)
	require.NotNil(t, match, "docs/embedding.md has no Go block under \"A data plane in one process\"")
	assert.Equal(t, string(example), string(match[1]),
		"the Go block in docs/embedding.md and examples/embedded-data-plane/main.go must be identical; update both in the same change")
}
