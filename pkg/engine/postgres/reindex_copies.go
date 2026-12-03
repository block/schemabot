package postgres

import (
	"context"
	"fmt"
	"regexp"

	"github.com/block/pg-sprite/pkg/schemadiff"
	"github.com/jackc/pgx/v5/pgxpool"
)

// reindexCopySuffix matches the names PostgreSQL gives the copies REINDEX
// CONCURRENTLY builds and retires: the index's name with _ccnew or _ccold, and
// a number when that name is taken. A REINDEX cancelled part-way leaves one of
// them invalid beside the index it rebuilt.
//
// pg-sprite's InvalidIndex does not say which index such a copy belongs to; a
// field there that names it retires this match on the name.
var reindexCopySuffix = regexp.MustCompile(`_cc(new|old)[0-9]*$`)

// readReindexOriginals names, for each invalid index that is a REINDEX
// CONCURRENTLY copy, the valid index on the same table it is a copy of, keyed
// by table and copy name. A copy whose original is not a valid index on its
// table is left out, so it gets the advice for any other invalid index. It
// reads the catalog only when some invalid index has a copy's name.
func readReindexOriginals(ctx context.Context, pool *pgxpool.Pool, namespace string, invalid []schemadiff.InvalidIndex) (map[string]string, error) {
	candidates := map[string]string{}
	var tables []string
	for _, ix := range invalid {
		if !reindexCopySuffix.MatchString(ix.Name) {
			continue
		}
		candidates[indexKey(ix.Table, ix.Name)] = reindexCopySuffix.ReplaceAllString(ix.Name, "")
		tables = append(tables, ix.Table)
	}
	if len(candidates) == 0 {
		return nil, nil
	}
	rows, err := pool.Query(ctx, `
		SELECT t.relname, ic.relname
		FROM pg_catalog.pg_index i
		JOIN pg_catalog.pg_class ic ON ic.oid OPERATOR(pg_catalog.=) i.indexrelid
		JOIN pg_catalog.pg_class t ON t.oid OPERATOR(pg_catalog.=) i.indrelid
		JOIN pg_catalog.pg_namespace n ON n.oid OPERATOR(pg_catalog.=) t.relnamespace
		WHERE n.nspname OPERATOR(pg_catalog.=) $1
		  AND t.relname OPERATOR(pg_catalog.=) ANY ($2::pg_catalog.text[])
		  AND i.indisvalid`, namespace, tables)
	if err != nil {
		return nil, fmt.Errorf("read the valid indexes of the tables with a REINDEX CONCURRENTLY copy in schema %q: %w", namespace, err)
	}
	defer rows.Close()
	valid := map[string]bool{}
	for rows.Next() {
		var table, index string
		if err := rows.Scan(&table, &index); err != nil {
			return nil, fmt.Errorf("scan a valid index in schema %q: %w", namespace, err)
		}
		valid[indexKey(table, index)] = true
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read the valid indexes in schema %q: %w", namespace, err)
	}
	originals := map[string]string{}
	for _, ix := range invalid {
		original, ok := candidates[indexKey(ix.Table, ix.Name)]
		if ok && valid[indexKey(ix.Table, original)] {
			originals[indexKey(ix.Table, ix.Name)] = original
		}
	}
	return originals, nil
}

// indexKey keys an index by its table and name.
func indexKey(table, index string) string {
	return table + "\x00" + index
}
