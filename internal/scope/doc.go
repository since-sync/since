// Package scope implements the matching rule between a row's declared scope
// columns and a token's scope set.
//
// A row is visible only if every scope column declared for its table has a
// value in the token and that value matches. A declared column with no entry
// in the token means the row is not visible.
package scope
