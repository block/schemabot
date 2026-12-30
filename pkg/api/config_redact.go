package api

import (
	"bytes"
	"cmp"
	"slices"
	"strconv"
	"strings"

	"go.yaml.in/yaml/v3"
)

// redactedValue replaces a config value in an error message.
const redactedValue = "<redacted>"

// minRedactedLength is the shortest config value redactConfigValues hides.
// Shorter values would also match line numbers and other text in the error.
const minRedactedLength = 4

// configError is a config error whose message has every config value removed.
// It still unwraps to the original error, so errors.Is and errors.As work.
type configError struct {
	message string
	err     error
}

func (e *configError) Error() string { return e.message }
func (e *configError) Unwrap() error { return e.err }

// identifierKeys are the settings whose values name things or pick from a
// fixed set: environments, deployments, database types. Validation errors quote
// them to say what is wrong, so they stay in the message.
var identifierKeys = map[string]bool{
	"environment_order": true,
	"deployment":        true,
	"deployment_order":  true,
	"type":              true,
	"dialect":           true,
	"cutover_policy":    true,
	"on_failure":        true,
}

// redactConfigValues removes from message every scalar value in the YAML
// document data, so an error about a config that holds literal secrets can be
// logged. Keys stay, so the message still says which setting is wrong, and so
// do identifiers: the values of identifierKeys, and any value that is also a
// key, such as an environment name.
func redactConfigValues(message string, data []byte) string {
	var doc yaml.Node
	if err := yaml.NewDecoder(bytes.NewReader(data)).Decode(&doc); err != nil {
		// A document that doesn't parse produced a syntax error, which names
		// a line and column but not a value.
		return message
	}
	keys := map[string]bool{}
	collectKeys(&doc, keys)
	var forms []string
	for _, value := range configValues(&doc) {
		if len(value) < minRedactedLength || keys[value] {
			continue
		}
		forms = append(forms, value, strings.Trim(strconv.Quote(value), `"`))
		// The YAML decoder quotes a value longer than ten bytes by its first seven.
		if len(value) > 10 {
			forms = append(forms, value[:7]+"...")
		}
	}
	// Longest first, so a value that contains another is replaced whole.
	slices.SortFunc(forms, func(a, b string) int { return cmp.Compare(len(b), len(a)) })
	for _, form := range forms {
		message = strings.ReplaceAll(message, form, redactedValue)
	}
	return message
}

// configValues returns the scalar values in node, leaving out mapping keys and
// the values of identifierKeys.
func configValues(node *yaml.Node) []string {
	switch node.Kind {
	case yaml.ScalarNode:
		return []string{node.Value}
	case yaml.MappingNode:
		var values []string
		for i := 1; i < len(node.Content); i += 2 {
			if identifierKeys[node.Content[i-1].Value] {
				continue
			}
			values = append(values, configValues(node.Content[i])...)
		}
		return values
	case yaml.DocumentNode, yaml.SequenceNode:
		var values []string
		for _, child := range node.Content {
			values = append(values, configValues(child)...)
		}
		return values
	default:
		return nil
	}
}

// collectKeys adds every mapping key in node to keys.
func collectKeys(node *yaml.Node, keys map[string]bool) {
	if node.Kind == yaml.MappingNode {
		for i := 0; i < len(node.Content); i += 2 {
			keys[node.Content[i].Value] = true
		}
	}
	for _, child := range node.Content {
		collectKeys(child, keys)
	}
}
