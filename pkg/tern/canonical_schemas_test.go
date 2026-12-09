package tern

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/engine"
)

// A target whose schema overrides name its physical schemas differently from
// the schema repository tells the engine the repository's name for each, so
// the drop IDs it derives agree with every other target of the apply. The
// caller's request is left as it was.
func TestApplyRequestNamesTheRepositorysSchemas(t *testing.T) {
	overridden := &LocalClient{config: LocalConfig{SchemaOverrides: map[string]string{"bikeshare": "bikeshare_eu_qa"}}}
	req := &engine.ApplyRequest{ApplyIdentifier: "apply-eu"}
	named := overridden.applyRequestWithCanonicalSchemas(req)
	assert.Equal(t, map[string]string{"bikeshare_eu_qa": "bikeshare"}, named.CanonicalSchemas)
	assert.Equal(t, "apply-eu", named.ApplyIdentifier)
	assert.Nil(t, req.CanonicalSchemas, "the caller's request is not written through")

	plain := &LocalClient{}
	assert.Same(t, req, plain.applyRequestWithCanonicalSchemas(req), "a target without overrides passes the request through")
}
