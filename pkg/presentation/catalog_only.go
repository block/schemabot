package presentation

// CatalogOnlyLabel is the line the CLI and the PR comment show above a
// statement the engine proved touches only the catalog
// (apitypes.LabelsCatalogOnly). Both surfaces print this one string, so the
// label reads the same in the terminal and on the pull request.
const CatalogOnlyLabel = "-- changes the catalog only; no table rewrite"
