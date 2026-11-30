package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/cmd/cliname"
)

// An unflagged plan in a sample project records the project's profile in its
// routing flags, so a follow-up hint such as progress or unlock, which does
// not read schemabot.yaml, reaches the sample's server when pasted.
func TestSelectProfileAndRouteRecordsTheProjectProfile(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("SCHEMABOT_PROFILE", "")
	require.NoError(t, os.MkdirAll(filepath.Join(home, ".schemabot"), 0700))
	require.NoError(t, os.WriteFile(filepath.Join(home, ".schemabot", "config.yaml"), []byte("default_profile: petstore\nprofiles:\n  petstore:\n    endpoint: http://localhost:13370\n  schemabot-sample-example:\n    endpoint: http://localhost:13371\n"), 0600))
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "schemabot.yaml"), []byte("database: shop\ntype: postgres\nprofile: schemabot-sample-example\n"), 0600))
	t.Cleanup(func() { cliname.SetRoute() })

	var cli CLI
	cli.Plan.SchemaDir = dir
	require.NoError(t, selectProfileAndRoute("plan", &cli))

	assert.Equal(t, "schemabot-sample-example", cli.Profile)
	assert.Contains(t, cliname.Route(), cliname.Flag{Name: "--profile", Value: "schemabot-sample-example"})
}
