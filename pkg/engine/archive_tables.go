package engine

// ExemptReasonArchiveNaming is the exemption reason a plan carries for an
// undeclared live table whose name marks it as an archive: the table is left
// in place rather than dropped, and left out of the rollback baseline.
//
// The convention is <name>_archive_YYYY, <name>_archive_YYYY_MM, or
// <name>_archive_YYYY_MM_DD, as Spirit's utils.IsArchiveTable defines it. An
// archive is a retired copy kept outside declarative schema files, so no
// engine plans to drop one that no schema file declares. The MySQL and
// PostgreSQL engines list it as exempt under this reason. On either, a table
// that an ignore_tables entry also names is disclosed under that entry
// instead, because the config's own entry is reported ahead of the naming
// convention.
//
// The MySQL engine leaves archive tables to Spirit's schema loader, so its own
// filter and the loader's never disagree. Engines that do not load schemas
// through Spirit call utils.IsArchiveTable, the predicate the loader uses.
const ExemptReasonArchiveNaming = "archive naming"
