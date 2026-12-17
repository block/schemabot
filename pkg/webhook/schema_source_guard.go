package webhook

import (
	"context"
	"fmt"
	"path"
	"slices"
	"sort"
	"strings"

	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/metrics"
	"github.com/block/schemabot/pkg/ui"
)

// unmanagedServerManagedSchemaChanges returns the changed schema files and
// symlinks in the PR that live under a directory the server config manages
// (databases.<db>.allowed_dirs) but are not covered by any discovered
// schemabot.yaml. A non-empty result means the PR is changing server-owned
// schema with no managing config — for example because it removed the config
// while keeping schema files.
//
// Returns nil when the repository has no server-side schema-directory allowlist
// (open mode): the server has no authoritative managed-path knowledge there, so
// this protection does not apply and discovery behaves as before. To offboard a
// directory, an operator removes it from databases.<db>.allowed_dirs.
func (h *Handler) unmanagedServerManagedSchemaChanges(repo string, files []ghclient.PRFile, configs []ghclient.DiscoveredConfig) []string {
	config, ok := h.serverConfig()
	if !ok || !config.RepoHasSchemaDirAllowlist(repo) {
		return nil
	}

	var unmanaged []string
	for _, f := range files {
		// A symlink, such as an environment or namespace link, changes
		// which schema files the directory declares.
		if !ghclient.IsSchemaFile(f.Filename) && !f.Symlink {
			continue
		}
		// A schema file being deleted is not an unmanaged change; only files
		// present at the PR head can land DDL without a managing config.
		if strings.EqualFold(f.Status, "removed") {
			continue
		}
		if schemaFileCoveredByConfig(f.Filename, configs) {
			continue
		}
		if config.SchemaPathAllowedForRepo(repo, f.Filename) {
			unmanaged = append(unmanaged, f.Filename)
		}
	}
	return unmanaged
}

// schemaFileCoveredByConfig reports whether filename resolves to one of the
// discovered configs — i.e. a config's directory is an ancestor of (or equal
// to) the file's directory, the same nearest-ancestor rule discovery uses.
func schemaFileCoveredByConfig(filename string, configs []ghclient.DiscoveredConfig) bool {
	dir := path.Dir(filename)
	for _, cfg := range configs {
		// A repo-root config (SchemaDir ".") is an ancestor of every directory,
		// so it covers schema files anywhere in the repo.
		if cfg.SchemaDir == "." || dir == cfg.SchemaDir || strings.HasPrefix(dir, cfg.SchemaDir+"/") {
			return true
		}
	}
	return false
}

// failClosedOnUnmanagedSchemaDir publishes a blocking aggregate naming the
// server-managed directories whose schemabot.yaml is missing and how to resolve
// it: restore the config, or offboard the directory by removing it from
// databases.<db>.allowed_dirs in the server config.
func (h *Handler) failClosedOnUnmanagedSchemaDir(ctx context.Context, client *ghclient.InstallationClient, repo string, pr int, headSHA, source string, unmanagedFiles []string) {
	h.logger.Warn("failing aggregate closed: schema change under server-managed directory has no schemabot.yaml",
		"repo", repo, "pr", pr, "head_sha", headSHA, "source", source,
		"files", strings.Join(unmanagedFiles, ","))
	metrics.RecordStatusCheckOperation(ctx, metrics.StatusCheckOperation{
		Operation:  "managed_dir_missing_config",
		Repository: repo,
		Status:     "blocked",
	})

	message := h.unmanagedSchemaDirMessage(repo, unmanagedFiles)
	h.postFailingAggregatesWithBlock(ctx, client, repo, pr, headSHA,
		h.aggregateMessagesForAllEnvironments(message), managedDirMissingConfigBlock)
}

// maxUnmanagedSchemaFilesShown is how many unmanaged schema files the block
// message lists by name. The rest are counted, so a PR that touches many
// directories still shows the remedy that follows the list.
const maxUnmanagedSchemaFilesShown = 5

// maxHiddenSchemaDirsShown is how many directories the "and N more" line of the
// block message names for the files it does not list.
const maxHiddenSchemaDirsShown = 5

// hiddenSchemaDirsText names the directories of the unmanaged files the block
// message does not list, so the remedy for "these directories" reaches every
// directory even when its files fall past the list. It names up to
// maxHiddenSchemaDirsShown of them in sorted order and counts the rest.
func hiddenSchemaDirsText(hiddenFiles []string) string {
	dirs := make([]string, 0, len(hiddenFiles))
	for _, f := range hiddenFiles {
		dirs = append(dirs, path.Dir(f))
	}
	sort.Strings(dirs)
	dirs = slices.Compact(dirs)

	named := make([]string, 0, maxHiddenSchemaDirsShown+1)
	for _, dir := range dirs[:min(len(dirs), maxHiddenSchemaDirsShown)] {
		named = append(named, ui.CodeSpan(dir))
	}
	if others := len(dirs) - len(named); others == 1 {
		named = append(named, "1 other directory")
	} else if others > 1 {
		named = append(named, fmt.Sprintf("%d other directories", others))
	}
	if len(named) == 1 {
		return named[0]
	}
	return strings.Join(named[:len(named)-1], ", ") + " and " + named[len(named)-1]
}

// unmanagedSchemaDirMessage builds the operator-facing block message, naming
// each unmanaged schema file, up to maxUnmanagedSchemaFilesShown, and the
// managed database that owns its directory. The check publisher posts it as
// written, without the single-line sanitizer, so every name from the PR goes
// through ui.CodeSpan here.
func (h *Handler) unmanagedSchemaDirMessage(repo string, unmanagedFiles []string) string {
	config, _ := h.serverConfig()

	files := slices.Clone(unmanagedFiles)
	sort.Strings(files)

	lines := make([]string, 0, maxUnmanagedSchemaFilesShown+1)
	for _, f := range files[:min(len(files), maxUnmanagedSchemaFilesShown)] {
		db := "an unknown database"
		if config != nil {
			if name, ok := config.DatabaseForSchemaPath(repo, f); ok {
				db = "database " + ui.CodeSpan(name)
			}
		}
		lines = append(lines, fmt.Sprintf("- %s (%s)", ui.CodeSpan(f), db))
	}
	if hidden := len(files) - len(lines); hidden > 0 {
		lines = append(lines, fmt.Sprintf("- and %d more, in %s", hidden, hiddenSchemaDirsText(files[len(lines):])))
	}

	return strings.Join([]string{
		"This PR changes schema files under directories SchemaBot manages via server config, but no `schemabot.yaml` config resolves for them:",
		"",
		strings.Join(lines, "\n"),
		"",
		"Restore the `schemabot.yaml` config for these directories, or ask whoever runs SchemaBot to remove the directory from `allowed_dirs` in the server config to offboard it.",
	}, "\n")
}
