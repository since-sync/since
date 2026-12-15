package main

import (
	"github.com/since-sync/since/internal/connector/mongodb"
	"github.com/since-sync/since/internal/connector/postgres"
	"github.com/since-sync/since/internal/connector/sqlserver"
)

// Every connector that keeps since_changes offers what `since purge`,
// `since rebuild`, `since status` and check-config look for; a connector
// that did not was refused by those commands with "does not keep
// since_changes".
var (
	_ interface {
		changeStorer
		changeRebuilder
		changePurger
		stateDescriber
		configChanger
	} = (*sqlserver.Connector)(nil)
	_ interface {
		changeStorer
		changeRebuilder
		changePurger
	} = (*mongodb.Connector)(nil)
	_ interface {
		changeStorer
		changeRebuilder
		changePurger
	} = (*postgres.Connector)(nil)
)
