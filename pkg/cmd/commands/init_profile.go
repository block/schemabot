package commands

import (
	"bytes"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"

	"github.com/block/spirit/pkg/utils"
	"go.yaml.in/yaml/v3"
)

// recordInitProfile names profile in dir's schemabot.yaml, so plan and apply
// in that directory reach the database init set up without --profile. The
// file is edited as a YAML document rather than re-encoded from CLIConfig, so
// a reused config keeps its comments, key order and every other setting;
// re-encoding normalises indentation and quoting and drops blank lines.
// previous is the profile the file named before, when it named a different
// one, so init can say it replaced it.
func recordInitProfile(dir, profile string) (previous string, err error) {
	path := filepath.Join(dir, "schemabot.yaml")
	data, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("read %s to record profile %s: %w", path, profile, err)
	}
	var doc yaml.Node
	if err := yaml.Unmarshal(data, &doc); err != nil {
		return "", fmt.Errorf("parse %s to record profile %s: %w", path, profile, err)
	}
	if doc.Kind != yaml.DocumentNode || len(doc.Content) != 1 || doc.Content[0].Kind != yaml.MappingNode {
		return "", fmt.Errorf("record profile %s: %s is not a mapping", profile, path)
	}
	mapping := doc.Content[0]
	value := &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: profile}
	if existing := mappingValue(mapping, "profile"); existing != nil {
		if existing.Value == profile {
			return "", nil
		}
		previous = existing.Value
		*existing = *value
	} else {
		key := &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: "profile"}
		at := mappingKeyIndex(mapping, "type")
		if at < 0 {
			at = mappingKeyIndex(mapping, "database")
		}
		insert := len(mapping.Content)
		if at >= 0 {
			insert = at + 2
		}
		mapping.Content = append(mapping.Content[:insert], append([]*yaml.Node{key, value}, mapping.Content[insert:]...)...)
	}
	var b bytes.Buffer
	enc := yaml.NewEncoder(&b)
	enc.SetIndent(2)
	if err := enc.Encode(&doc); err != nil {
		return "", fmt.Errorf("encode %s with profile %s: %w", path, profile, err)
	}
	if err := enc.Close(); err != nil {
		return "", fmt.Errorf("encode %s with profile %s: %w", path, profile, err)
	}
	if err := replaceProjectConfig(path, b.Bytes()); err != nil {
		return "", fmt.Errorf("write %s with profile %s: %w", path, profile, err)
	}
	return previous, nil
}

// replaceProjectConfig writes data to a temporary file beside path and renames
// it over path only once the write is complete, so a failed write leaves the
// existing schemabot.yaml as it was. The file keeps its permissions.
func replaceProjectConfig(path string, data []byte) error {
	info, err := os.Stat(path)
	if err != nil {
		return fmt.Errorf("stat: %w", err)
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".schemabot.yaml-*")
	if err != nil {
		return fmt.Errorf("create temporary file: %w", err)
	}
	defer func() {
		if err := os.Remove(tmp.Name()); err != nil && !os.IsNotExist(err) {
			slog.Warn("remove temporary schemabot.yaml", "path", tmp.Name(), "error", err)
		}
	}()
	if _, err := tmp.Write(data); err != nil {
		utils.CloseAndLog(tmp)
		return fmt.Errorf("write temporary file: %w", err)
	}
	if err := tmp.Chmod(info.Mode().Perm()); err != nil {
		utils.CloseAndLog(tmp)
		return fmt.Errorf("set permissions: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		utils.CloseAndLog(tmp)
		return fmt.Errorf("sync temporary file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close temporary file: %w", err)
	}
	if err := os.Rename(tmp.Name(), path); err != nil {
		return fmt.Errorf("replace: %w", err)
	}
	return nil
}

// mappingKeyIndex returns the index of key's key node in a YAML mapping's
// content, or -1 when the mapping has no such key.
func mappingKeyIndex(mapping *yaml.Node, key string) int {
	for i := 0; i+1 < len(mapping.Content); i += 2 {
		if mapping.Content[i].Value == key {
			return i
		}
	}
	return -1
}

// mappingValue returns key's value node in a YAML mapping, or nil.
func mappingValue(mapping *yaml.Node, key string) *yaml.Node {
	if i := mappingKeyIndex(mapping, key); i >= 0 {
		return mapping.Content[i+1]
	}
	return nil
}
