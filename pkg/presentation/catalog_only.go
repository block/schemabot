package presentation

// CatalogOnlyLabel says a statement touches only the catalog
// (apitypes.LabelsCatalogOnly). StatementCallouts renders it for both the CLI
// and the PR comment, so the label reads the same in the terminal and on the
// pull request.
const CatalogOnlyLabel = "Changes the catalog only. The table is not rewritten."
