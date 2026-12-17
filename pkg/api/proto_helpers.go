package api

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/proto/ternconv"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/tern"
)

func pullSchemaResponseFromProto(resp *ternv1.PullSchemaResponse) *apitypes.PullSchemaResponse {
	return &apitypes.PullSchemaResponse{
		Database:    resp.Database,
		Type:        resp.Type,
		Environment: resp.Environment,
		Namespaces:  protoPulledNamespacesToAPI(resp.Namespaces),
		TableCount:  resp.TableCount,
	}
}

func protoPulledNamespacesToAPI(namespaces map[string]*ternv1.PulledNamespace) map[string]*apitypes.PulledNamespace {
	result := make(map[string]*apitypes.PulledNamespace, len(namespaces))
	for namespace, pulled := range namespaces {
		if pulled == nil {
			result[namespace] = &apitypes.PulledNamespace{Tables: map[string]string{}}
			continue
		}
		tables := make(map[string]string, len(pulled.Tables))
		maps.Copy(tables, pulled.Tables)
		artifacts := make(map[string]string, len(pulled.Artifacts))
		maps.Copy(artifacts, pulled.Artifacts)
		result[namespace] = &apitypes.PulledNamespace{
			Tables:           tables,
			Artifacts:        artifacts,
			NamespaceCatalog: protoNamespaceCatalogToAPI(pulled.NamespaceCatalog),
			TableCatalog:     protoTableCatalogToAPI(pulled.TableCatalog),
			SkippedTables:    protoSkippedTablesToAPI(pulled.SkippedTables),
			EnumTypes:        maps.Clone(pulled.EnumTypes),
			LeftOutIndexes:   protoLeftOutIndexesToAPI(pulled.LeftOutIndexes),
			UnmanagedObjects: protoUnmanagedObjectsToAPI(pulled.UnmanagedObjects),
		}
	}
	return result
}

func protoSkippedTablesToAPI(skipped []*ternv1.SkippedTable) []apitypes.SkippedTable {
	if len(skipped) == 0 {
		return nil
	}
	result := make([]apitypes.SkippedTable, 0, len(skipped))
	for _, table := range skipped {
		result = append(result, apitypes.SkippedTable{Table: table.GetTable(), Reason: table.GetReason()})
	}
	return result
}

func protoLeftOutIndexesToAPI(leftOut []*ternv1.LeftOutIndex) []apitypes.LeftOutIndex {
	if len(leftOut) == 0 {
		return nil
	}
	result := make([]apitypes.LeftOutIndex, 0, len(leftOut))
	for _, ix := range leftOut {
		result = append(result, apitypes.LeftOutIndex{Table: ix.GetTable(), Index: ix.GetIndex(), Reason: ix.GetReason()})
	}
	return result
}

func protoUnmanagedObjectsToAPI(objects []*ternv1.UnmanagedObject) []apitypes.UnmanagedObject {
	if len(objects) == 0 {
		return nil
	}
	result := make([]apitypes.UnmanagedObject, 0, len(objects))
	for _, object := range objects {
		result = append(result, apitypes.UnmanagedObject{Kind: object.GetKind(), Name: object.GetName()})
	}
	return result
}

func protoNamespaceCatalogToAPI(catalog *ternv1.NamespaceCatalog) *apitypes.NamespaceCatalog {
	if catalog == nil {
		return nil
	}
	return &apitypes.NamespaceCatalog{
		Name:       catalog.Name,
		Engine:     catalog.Engine,
		TableCount: catalog.TableCount,
	}
}

func protoTableCatalogToAPI(catalog map[string]*ternv1.TableCatalog) map[string]*apitypes.TableCatalog {
	if len(catalog) == 0 {
		return nil
	}
	result := make(map[string]*apitypes.TableCatalog, len(catalog))
	for table, protoTable := range catalog {
		if protoTable == nil {
			result[table] = &apitypes.TableCatalog{Name: table}
			continue
		}
		result[table] = &apitypes.TableCatalog{
			Name:              protoTable.Name,
			Kind:              protoTable.Kind,
			Comment:           protoTable.Comment,
			Columns:           protoColumnCatalogToAPI(protoTable.Columns),
			Indexes:           protoIndexCatalogToAPI(protoTable.Indexes),
			EstimatedRowCount: protoTable.EstimatedRowCount,
			DataSizeBytes:     protoTable.DataSizeBytes,
			ForeignKeys:       protoForeignKeyCatalogToAPI(protoTable.ForeignKeys),
		}
	}
	return result
}

func protoColumnCatalogToAPI(columns []*ternv1.ColumnCatalog) []*apitypes.ColumnCatalog {
	if len(columns) == 0 {
		return nil
	}
	result := make([]*apitypes.ColumnCatalog, 0, len(columns))
	for _, column := range columns {
		if column == nil {
			continue
		}
		result = append(result, &apitypes.ColumnCatalog{
			Name:          column.Name,
			Type:          column.Type,
			Nullable:      column.Nullable,
			DefaultValue:  column.DefaultValue,
			Comment:       column.Comment,
			AutoIncrement: column.AutoIncrement,
			Generated:     column.Generated,
		})
	}
	return result
}

func protoForeignKeyCatalogToAPI(foreignKeys []*ternv1.ForeignKeyCatalog) []*apitypes.ForeignKeyCatalog {
	if len(foreignKeys) == 0 {
		return nil
	}
	result := make([]*apitypes.ForeignKeyCatalog, 0, len(foreignKeys))
	for _, fk := range foreignKeys {
		if fk == nil {
			continue
		}
		columns := make([]string, len(fk.Columns))
		copy(columns, fk.Columns)
		referencedColumns := make([]string, len(fk.ReferencedColumns))
		copy(referencedColumns, fk.ReferencedColumns)
		result = append(result, &apitypes.ForeignKeyCatalog{
			Name:              fk.Name,
			Columns:           columns,
			ReferencedTable:   fk.ReferencedTable,
			ReferencedColumns: referencedColumns,
			OnUpdate:          fk.OnUpdate,
			OnDelete:          fk.OnDelete,
		})
	}
	return result
}

func protoIndexCatalogToAPI(indexes []*ternv1.IndexCatalog) []*apitypes.IndexCatalog {
	if len(indexes) == 0 {
		return nil
	}
	result := make([]*apitypes.IndexCatalog, 0, len(indexes))
	for _, index := range indexes {
		if index == nil {
			continue
		}
		parts := make([]string, len(index.Parts))
		copy(parts, index.Parts)
		result = append(result, &apitypes.IndexCatalog{
			Name:    index.Name,
			Primary: index.Primary,
			Unique:  index.Unique,
			Parts:   parts,
		})
	}
	return result
}

func protoSchemaFilesToAPI(sf map[string]*ternv1.SchemaFiles) map[string]*apitypes.SchemaFiles {
	result := make(map[string]*apitypes.SchemaFiles, len(sf))
	for namespace, nsFiles := range sf {
		if nsFiles == nil {
			result[namespace] = &apitypes.SchemaFiles{Files: map[string]string{}}
			continue
		}
		files := make(map[string]string, len(nsFiles.Files))
		maps.Copy(files, nsFiles.Files)
		result[namespace] = &apitypes.SchemaFiles{Files: files}
	}
	return result
}

// lintViolationResponseFromProto converts a plan's lint finding to its HTTP
// form. Every plan response and the rollout's merged findings convert through
// here, so a new field crosses the boundary with one edit.
func lintViolationResponseFromProto(v *ternv1.LintViolation) *apitypes.LintViolationResponse {
	return &apitypes.LintViolationResponse{
		Message:    v.GetMessage(),
		Table:      v.GetTable(),
		Column:     v.GetColumn(),
		Linter:     v.GetLinter(),
		Severity:   v.GetSeverity(),
		FixType:    v.GetFixType(),
		Suggestion: v.GetSuggestion(),
		Context:    v.GetContext(),
		Namespace:  v.GetNamespace(),
	}
}

// tableChangeResponseFromProto converts a proto table change to its HTTP API
// form. This is the single proto→apitypes hop for table changes: every field —
// identity, unsafe, and execution-mode annotations — is mapped here so a new
// field crosses the boundary with one edit.
func tableChangeResponseFromProto(t *ternv1.TableChange) *apitypes.TableChangeResponse {
	return &apitypes.TableChangeResponse{
		TableName:        t.TableName,
		Namespace:        t.Namespace,
		DDL:              t.Ddl,
		ChangeType:       protoChangeTypeToOperation(t.ChangeType),
		IsUnsafe:         t.IsUnsafe,
		UnsafeReason:     t.UnsafeReason,
		ExecutionMode:    t.ExecutionMode,
		ModeReason:       t.ModeReason,
		EstimatedRows:    t.EstimatedRows,
		ShardCount:       int(t.ShardCount),
		LargestShardRows: t.LargestShardRows,
		EstimatedBytes:   t.EstimatedBytes,
		CatalogOnly:      t.CatalogOnly,
		CollationChanges: collationChangesFromProto(t.CollationChanges),
		Notes:            slices.Clone(t.GetNotes()),
	}
}

func collationChangesFromProto(changes []*ternv1.CollationChange) []apitypes.CollationChange {
	if len(changes) == 0 {
		return nil
	}
	out := make([]apitypes.CollationChange, len(changes))
	for i, c := range changes {
		out[i] = apitypes.CollationChange{
			Column:         c.GetColumn(),
			From:           c.GetFromCollation(),
			To:             c.GetToCollation(),
			Case:           c.GetCaseComparison(),
			TrailingSpaces: c.GetTrailingSpaceComparison(),
			CanMergeValues: c.GetCanMergeValues(),
			UniqueIndexes:  c.GetUniqueIndexes(),
		}
	}
	return out
}

// planResponseFromProto converts a protobuf PlanResponse to an HTTP PlanResponse.
func planResponseFromProto(resp *ternv1.PlanResponse) *apitypes.PlanResponse {
	httpResp := &apitypes.PlanResponse{
		PlanID:      resp.PlanId,
		Engine:      engineName(resp.Engine),
		Changes:     []*apitypes.SchemaChangeResponse{},
		LintResults: []*apitypes.LintViolationResponse{},
		Errors:      []string{},
	}

	if len(resp.Errors) > 0 {
		httpResp.Errors = resp.Errors
	}

	for _, sc := range resp.Changes {
		apiSC := &apitypes.SchemaChangeResponse{
			Namespace: sc.Namespace,
			Metadata:  sc.Metadata,
		}
		for _, b := range sc.GetRollbackBlockers() {
			apiSC.RollbackBlockers = append(apiSC.RollbackBlockers, apitypes.SkippedTable{Table: b.GetTable(), Reason: b.GetReason()})
		}
		for _, t := range sc.TableChanges {
			apiSC.TableChanges = append(apiSC.TableChanges, tableChangeResponseFromProto(t))
		}
		httpResp.Changes = append(httpResp.Changes, apiSC)
	}

	for _, w := range resp.LintViolations {
		httpResp.LintResults = append(httpResp.LintResults, lintViolationResponseFromProto(w))
	}

	// Carry per-shard changes so the plan comment can show what applies to which
	// shard. The namespace-level Changes above collapse a divergent keyspace to a
	// single entry; the per-shard detail is preserved only here.
	for _, sp := range resp.Shards {
		if sp == nil {
			continue
		}
		apiSP := &apitypes.ShardPlanResponse{Namespace: sp.Namespace, Shard: sp.Shard}
		for _, t := range sp.Changes {
			if t == nil {
				continue
			}
			apiSP.Changes = append(apiSP.Changes, tableChangeResponseFromProto(t))
		}
		// An empty shard plan is a shard that already matches the desired schema
		// while sibling shards change (a partially-applied keyspace). Keep it so the
		// plan comment can show the divergent "already applied vs will change"
		// picture; carrying no changes, it renders as a no-change group downstream
		// and the apply fan-out skips it (a shard is changing iff it has changes).
		httpResp.Shards = append(httpResp.Shards, apiSP)
	}

	httpResp.ExistingCopies = existingCopiesFromProto(resp.ExistingCopies)
	httpResp.ExemptTables = exemptTablesFromProto(resp.ExemptTables)
	httpResp.UnmatchedDropTables = resp.GetUnmatchedDropTables()
	httpResp.IgnoredManagedNamespaces = resp.GetIgnoredManagedNamespaces()

	return httpResp
}

func exemptTablesFromProto(groups []*ternv1.ExemptTables) []*apitypes.ExemptTablesResponse {
	result := make([]*apitypes.ExemptTablesResponse, 0, len(groups))
	for _, group := range groups {
		if group == nil {
			continue
		}
		result = append(result, &apitypes.ExemptTablesResponse{
			Namespace: group.Namespace,
			Tables:    group.Tables,
			Reason:    group.Reason,
		})
	}
	return result
}

// withheldTablesFromProto returns the live tables a plan reports it withheld
// on the repository's instruction, across every namespace and sorted. The
// planner exempts tables for reasons of its own as well — an engine's archive
// naming convention — and only the config's own exclusions answer whether a
// configured entry matched anything.
func withheldTablesFromProto(groups []*ternv1.ExemptTables) []string {
	var tables []string
	for _, group := range groups {
		if group == nil || group.Reason != engine.ExemptReasonIgnoreTables {
			continue
		}
		tables = append(tables, group.Tables...)
	}
	slices.Sort(tables)
	return slices.Compact(tables)
}

// skippedByNamingConvention reports whether the plan discloses group's tables
// as skipped by a naming convention, such as a leading "_" or an archive name.
// A table the config withholds (ignore_tables) or one in a namespace SchemaBot
// never managed is skipped for another reason, which a drop_tables or
// ignore_tables entry naming it does not explain.
func skippedByNamingConvention(group *ternv1.ExemptTables) bool {
	return group != nil && group.Reason != engine.ExemptReasonIgnoreTables && group.Reason != engine.ExemptReasonUnmanagedNamespace
}

// splitEntriesSkippedByNaming separates, from ignore_tables entries that
// withheld nothing, the ones naming a live table the planner already skips by
// a naming convention, such as a "_" table on MySQL. Those entries did reach a
// table; they are redundant rather than mistaken, and the plan discloses the
// table under the convention.
func splitEntriesSkippedByNaming(unmatched []string, groups []*ternv1.ExemptTables) (stillUnmatched, redundant []string) {
	skipped := make(map[string]bool)
	for _, group := range groups {
		if !skippedByNamingConvention(group) {
			continue
		}
		for _, table := range group.Tables {
			skipped[table] = true
		}
	}
	for _, entry := range unmatched {
		if skipped[entry] {
			redundant = append(redundant, entry)
			continue
		}
		stillUnmatched = append(stillUnmatched, entry)
	}
	return stillUnmatched, redundant
}

// plannedDropsWithheldBy returns the tables the plan proposes dropping, in its
// namespace changes or its per-shard changes, that ignored withholds, sorted. A
// planner that honored the config never sees those tables, so any such drop
// comes from one that was never shown the exclusion, or could not read it.
func plannedDropsWithheldBy(changes []*ternv1.SchemaChange, shards []*ternv1.ShardPlan, ignored engine.IgnoredTables) []string {
	if ignored.Empty() {
		return nil
	}
	var dropped []string
	for _, drop := range plannedTableDrops(changes, shards) {
		if ignored.Withholds(drop.table) {
			dropped = append(dropped, drop.table)
		}
	}
	slices.Sort(dropped)
	return slices.Compact(dropped)
}

// dropTablesEntriesStillSkipped returns, in the order the config lists them,
// the drop_tables entries the plan does not drop although it still discloses
// them as tables the planner skips by a naming convention. A planner that read
// drop_tables would have dropped such a table instead of skipping it, so these
// entries reached a data plane that did not apply the list.
func dropTablesEntriesStillSkipped(entries []string, changes []*ternv1.SchemaChange, shards []*ternv1.ShardPlan, groups []*ternv1.ExemptTables) []string {
	if len(entries) == 0 {
		return nil
	}
	skipped := make(map[string]bool)
	for _, group := range groups {
		if !skippedByNamingConvention(group) {
			continue
		}
		for _, table := range group.Tables {
			skipped[table] = true
		}
	}
	dropped := make(map[string]bool)
	for _, drop := range plannedTableDrops(changes, shards) {
		dropped[drop.table] = true
	}
	var stillSkipped []string
	for _, entry := range entries {
		if skipped[entry] && !dropped[entry] && !slices.Contains(stillSkipped, entry) {
			stillSkipped = append(stillSkipped, entry)
		}
	}
	return stillSkipped
}

// dropTablesEntriesUnmatched returns, in the order the config lists them, the
// drop_tables entries the plan neither drops nor still skips by a naming
// convention: entries naming no live table on the target, ordinarily because
// the drop already landed or the entry has a typo. stillSkipped is what
// dropTablesEntriesStillSkipped reported, which is a different answer and is
// left out here.
func dropTablesEntriesUnmatched(entries, stillSkipped []string, changes []*ternv1.SchemaChange, shards []*ternv1.ShardPlan) []string {
	if len(entries) == 0 {
		return nil
	}
	dropped := make(map[string]bool)
	for _, drop := range plannedTableDrops(changes, shards) {
		dropped[drop.table] = true
	}
	var unmatched []string
	for _, entry := range entries {
		if dropped[entry] || slices.Contains(stillSkipped, entry) || slices.Contains(unmatched, entry) {
			continue
		}
		unmatched = append(unmatched, entry)
	}
	return unmatched
}

// existingCopiesFromProto carries the target's unfinished copies through to the
// plan response so the operator is told, before applying, whether the apply
// resumes an existing copy or throws it away and starts over.
func existingCopiesFromProto(copies []*ternv1.ExistingCopy) []*apitypes.ExistingCopyResponse {
	var result []*apitypes.ExistingCopyResponse
	for _, c := range copies {
		if c == nil {
			continue
		}
		result = append(result, &apitypes.ExistingCopyResponse{
			Namespace:   c.Namespace,
			Disposition: c.Disposition,
			Reason:      c.Reason,
			Tables:      c.Tables,
			AgeSeconds:  c.AgeSeconds,
			Statement:   c.Statement,
			Running:     c.Running,
		})
	}
	return result
}

// protoChangesToNamespaces converts proto SchemaChanges to storage namespace plan data.
// SchemaChange is namespace-scoped, so duplicate namespace entries are rejected
// instead of merged or overwritten.
func protoChangesToNamespaces(changes []*ternv1.SchemaChange, schemaFiles map[string]*ternv1.SchemaFiles) (map[string]*storage.NamespacePlanData, error) {
	result := make(map[string]*storage.NamespacePlanData)
	for i, sc := range changes {
		if sc == nil {
			return nil, fmt.Errorf("schema change %d is null", i)
		}
		ns := sc.Namespace
		if ns == "" {
			ns = "default"
		}
		if _, ok := result[ns]; ok {
			return nil, fmt.Errorf("duplicate schema change namespace %q", ns)
		}
		nsData := &storage.NamespacePlanData{}
		for _, t := range sc.TableChanges {
			nsData.Tables = append(nsData.Tables, tern.StorageTableChangeFromProto(t, "", t.TableName, t.Ddl, protoChangeTypeToOperation(t.ChangeType)))
		}
		if len(sc.OriginalFiles) > 0 {
			nsData.OriginalFiles = sc.OriginalFiles
		}
		if sc.OriginalFilesCaptured {
			nsData.OriginalFilesCaptured = true
			if nsData.OriginalFiles == nil {
				nsData.OriginalFiles = map[string]string{}
			}
		}
		for _, b := range sc.GetRollbackBlockers() {
			nsData.RollbackBlockers = append(nsData.RollbackBlockers, storage.RollbackBlocker{Table: b.GetTable(), Reason: b.GetReason()})
		}
		nsData.Metadata = storage.VSchemaPlanMetadata(sc.Metadata)
		nsData.Finalize = sc.Metadata[engine.MetadataNeedsFinalizer] == "true"
		if sc.Metadata[storage.PlanMetadataVSchemaChanged] == "true" {
			if nsFiles := schemaFiles[ns]; nsFiles != nil {
				if vschema := nsFiles.Files[storage.VSchemaArtifactName]; vschema != "" {
					nsData.Artifacts = map[string]string{storage.VSchemaArtifactName: vschema}
				}
			}
		}
		result[ns] = nsData
	}
	return result, nil
}

func protoShardPlansToStorage(shards []*ternv1.ShardPlan) ([]storage.ShardPlan, error) {
	if len(shards) == 0 {
		return nil, nil
	}
	out := make([]storage.ShardPlan, 0, len(shards))
	for i, shard := range shards {
		if shard == nil {
			return nil, fmt.Errorf("shard plan %d is null", i)
		}
		shardName := strings.TrimSpace(shard.Shard)
		if shardName == "" {
			return nil, fmt.Errorf("shard plan %d has empty shard", i)
		}
		namespace := shard.Namespace
		if namespace == "" {
			namespace = "default"
		}
		sp := storage.ShardPlan{
			Shard:     shardName,
			Namespace: namespace,
			Placement: strings.TrimSpace(shard.Placement),
		}
		// Carry the shard's own changes so the apply-create fan-out can build
		// per-shard tasks from per-shard DDL. This is remote/untrusted data-plane
		// input over gRPC, so validate and fail closed rather than persisting
		// corrupt plan_data that later builds tasks with empty/mismatched fields.
		for j, ch := range shard.Changes {
			if ch == nil {
				return nil, fmt.Errorf("shard plan %d (namespace %q shard %q) change %d is null", i, namespace, shardName, j)
			}
			// Trim before validating and persisting: these values cross the gRPC
			// boundary and later build operation keys and task rows, so preserved
			// surrounding whitespace would yield surprising keys and reconciliation/
			// progress mismatches.
			table := strings.TrimSpace(ch.TableName)
			changeDDL := strings.TrimSpace(ch.Ddl)
			if table == "" || changeDDL == "" {
				return nil, fmt.Errorf("shard plan %d (namespace %q shard %q) change %d has an empty table or DDL", i, namespace, shardName, j)
			}
			switch ch.ChangeType {
			case ternv1.ChangeType_CHANGE_TYPE_CREATE, ternv1.ChangeType_CHANGE_TYPE_ALTER, ternv1.ChangeType_CHANGE_TYPE_DROP:
			default:
				return nil, fmt.Errorf("shard plan %d (namespace %q shard %q) change %d (table %q) has unsupported change type %v", i, namespace, shardName, j, table, ch.ChangeType)
			}
			if cn := strings.TrimSpace(ch.Namespace); cn != "" && cn != namespace {
				return nil, fmt.Errorf("shard plan %d shard %q change %d (table %q) namespace %q disagrees with shard namespace %q", i, shardName, j, table, cn, namespace)
			}
			sp.Changes = append(sp.Changes, tern.StorageTableChangeFromProto(ch, namespace, table, changeDDL, protoChangeTypeToOperation(ch.ChangeType)))
		}
		out = append(out, sp)
	}
	return out, nil
}

// protoChangeTypeToOperation converts a proto change type to a storage operation.
// Unmapped values use "other" because storage retains unsupported change types.
func protoChangeTypeToOperation(ct ternv1.ChangeType) string {
	if op, ok := ternconv.ChangeTypeToOp(ct); ok {
		return op
	}
	return "other"
}

// protoToSchemaFiles converts proto SchemaFiles to the engine's schema.SchemaFiles,
// copying the unified files map for each namespace. A nil namespace value yields an
// empty Files map (GetFiles is nil-safe).
func protoToSchemaFiles(sf map[string]*ternv1.SchemaFiles) schema.SchemaFiles {
	result := make(schema.SchemaFiles, len(sf))
	for ns, ksFiles := range sf {
		// A nil namespace value yields an empty Files map; GetFiles is nil-safe.
		nsFiles := ksFiles.GetFiles()
		files := make(map[string]string, len(nsFiles))
		maps.Copy(files, nsFiles)
		result[ns] = &schema.Namespace{Files: files}
	}
	return result
}
