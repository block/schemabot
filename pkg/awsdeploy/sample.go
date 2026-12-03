package awsdeploy

import (
	"embed"
	"fmt"
	"io/fs"
	"path"
	"strings"
)

// sampleFiles are the schema files of the shop sample, as its test repository
// starts with them: the same tables the seed task creates.
//
//go:embed sample
var sampleFiles embed.FS

// SampleSchema returns the shop sample's schema files for engine, keyed by
// their path in a schema directory.
func SampleSchema(engine string) (map[string]string, error) {
	root := path.Join("sample", engine)
	files := map[string]string{}
	err := fs.WalkDir(sampleFiles, root, func(name string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			return nil
		}
		content, err := sampleFiles.ReadFile(name)
		if err != nil {
			return err
		}
		files[strings.TrimPrefix(name, root+"/")] = string(content)
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("read the %s shop sample: %w", engine, err)
	}
	if len(files) == 0 {
		return nil, fmt.Errorf("no shop sample for %q", engine)
	}
	return files, nil
}

// SampleChange is the first change the demo pull request makes: a nullable
// note column on orders, which SchemaBot plans as a safe change.
func SampleChange(engine string) (file, content string, err error) {
	files, err := SampleSchema(engine)
	if err != nil {
		return "", "", err
	}
	switch engine {
	case "mysql":
		file = "orders.sql"
		content = strings.Replace(files[file], "  `status` varchar(32) NOT NULL DEFAULT 'pending',\n",
			"  `status` varchar(32) NOT NULL DEFAULT 'pending',\n  `note` varchar(255) DEFAULT NULL,\n", 1)
	case "postgres":
		file = "public/orders.sql"
		content = strings.Replace(files[file], "    status varchar(32) NOT NULL DEFAULT 'pending'\n",
			"    status varchar(32) NOT NULL DEFAULT 'pending',\n    note varchar(255)\n", 1)
	default:
		return "", "", fmt.Errorf("no shop sample for %q", engine)
	}
	if content == files[file] {
		return "", "", fmt.Errorf("the %s shop sample's %s no longer has the column the demo change follows", engine, file)
	}
	return file, content, nil
}
