package serve

import (
	"os"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// embeddingSketchBlock matches the fenced Go block under the "The minimum data
// plane" heading of docs/embedding.md, up to the closing fence.
var embeddingSketchBlock = regexp.MustCompile("(?s)### The minimum data plane\n.*?\n```go\n(.*?\n)```\n")

// embeddingSketchCall matches a chained call such as
// srv.Service().StopClaiming, a qualified name such as serve.Build or
// srv.RegisterGRPC, or a call to a local helper such as drainGRPC(.
var embeddingSketchCall = regexp.MustCompile(`\b[a-z]\w*\.[A-Z]\w*\(\)\.[A-Z]\w*|\b[a-z]\w*\.[A-Z]\w*|\b[a-z]\w*[A-Z]\w*\(`)

// The sketch in docs/embedding.md lists the calls the program in
// examples/embedded-data-plane makes, and `go build ./...` compiles that
// program. A call the sketch names that the program no longer makes fails here,
// so the guide never points at a call the working program dropped.
func TestEmbeddingDocSketchMatchesExample(t *testing.T) {
	doc, err := os.ReadFile("../../docs/embedding.md")
	require.NoError(t, err)
	example, err := os.ReadFile("../../examples/embedded-data-plane/main.go")
	require.NoError(t, err)

	match := embeddingSketchBlock.FindSubmatch(doc)
	require.NotNil(t, match, "docs/embedding.md has no Go block under \"The minimum data plane\"")
	calls := embeddingSketchCall.FindAll(match[1], -1)
	require.NotEmpty(t, calls)
	for _, call := range calls {
		assert.True(t, strings.Contains(string(example), string(call)),
			"docs/embedding.md names %s, which examples/embedded-data-plane/main.go does not; update both in the same change", call)
	}
}
