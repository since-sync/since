//go:build mongo

package main

// The binary the tests run is built with the MongoDB driver when the tests
// are.
func init() { buildTags = []string{"-tags", "mongo"} }
