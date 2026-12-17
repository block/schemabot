package postgres

import (
	"encoding/json"
	"fmt"

	"github.com/block/schemabot/pkg/engine"
)

// foreignKeySchemasMetadataKey records, on a row security change, the schemas
// other than its own that the file's foreign keys may reference. The apply
// rebuilds the table from its file, so it binds those keys the way the plan
// did.
const foreignKeySchemasMetadataKey = "postgres_foreign_key_schemas"

// recordForeignKeySchemas records schemas on every change. A plan whose keys
// may reach no other schema records nothing.
func recordForeignKeySchemas(changes []engine.TableChange, schemas []string) error {
	if len(schemas) == 0 {
		return nil
	}
	encoded, err := json.Marshal(schemas)
	if err != nil {
		return fmt.Errorf("encode the foreign key schemas %v: %w", schemas, err)
	}
	for i := range changes {
		if changes[i].Metadata == nil {
			changes[i].Metadata = map[string]string{}
		}
		changes[i].Metadata[foreignKeySchemasMetadataKey] = string(encoded)
	}
	return nil
}

// plannedForeignKeySchemas returns the foreign key schemas the plan recorded
// for tc, or none when it recorded none.
func plannedForeignKeySchemas(tc engine.TableChange) ([]string, error) {
	encoded, ok := tc.Metadata[foreignKeySchemasMetadataKey]
	if !ok {
		return nil, nil
	}
	var schemas []string
	if err := json.Unmarshal([]byte(encoded), &schemas); err != nil {
		return nil, fmt.Errorf("read the foreign key schemas the plan recorded for table %q: %w", tc.Table, err)
	}
	return schemas, nil
}
