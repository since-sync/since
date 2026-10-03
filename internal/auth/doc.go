// Package auth verifies JWTs against a registered issuer and extracts the
// caller's scope set from the configured claim.
//
// A scope set is a flat array with at most one value per dimension, for
// example ["tenant:42", "site:7"]. Tokens carrying more than one value for a
// dimension are rejected.
package auth
