# MongoDB connector (design)

This note records the catalog design of the MongoDB connector. The connector is built: `since serve` and `check-config` run on MongoDB replica sets. How to use it is in [the MongoDB connector page](../docs/connectors/mongodb.md), and the full design (feed, pull, push, setup, role) is [docs/design/mongodb.md](../docs/design/mongodb.md). The differences from Postgres come from MongoDB having no catalog of constraints.

## Building with the driver

The catalog logic is written over a small `Source` interface and tested with a fake, so the package builds and tests without the driver. The real `Source` lives in `driver.go` behind the `mongo` build tag:

```sh
go get go.mongodb.org/mongo-driver/v2
go build -tags mongo ./cmd/since
```

A binary built without the tag reports `this build has no MongoDB driver; build with -tags mongo` when `SYNC_DB_TYPE=mongodb`. Once the module is in `go.mod` the tag is dropped and the driver is always included.

## Catalog (layer-2 validation)

| Check | Source |
| --- | --- |
| Collection exists | `listCollections` on the configured database |
| Primary key | Always `_id`. A configured `exclude` naming `_id` is an error. |
| Columns and kinds | From the collection's `$jsonSchema` validator when one exists (top-level `properties` and `bsonType` → kind). A collection with no validator has unknown columns: scope, `scopeFk`, `exclude`, and rule fields are accepted on the file's word, and `check-config` **warns** that nothing validates writes to the collection, with a `collMod` skeleton to paste. |
| Foreign keys | None. `DeclaresForeignKeys()` is false, so `scopeFk` is always the explicit `{ field: collection }` form and is taken on the file's word. |
| Indexes | `listIndexes`, keys in order. Same prefix rule as Postgres. |
| Write grants | `connectionStatus` with `showPrivileges` → `authenticatedUserPrivileges`; `insert` and `update` on the collection or on the whole database (push never deletes). |

`ChangeFeed()` requires a replica set (`hello` reports `setName`), MongoDB 7.0 or later, and the `changeStream`, `find`, `listCollections` and `listIndexes` actions on the database. A `mongos` router is refused. A standalone `mongod` fails with: *"change streams need a replica set; start mongod with `--replSet rs0` and run `rs.initiate()`"*.

Index suggestions render as `db.<collection>.createIndex({ <field>: 1, ... })`.

## Scope

Scope fields are top-level document fields. Dotted paths (`site.id`) are allowed for `scopes` in a later version, never for `scopeFk`. A document missing a declared scope field is never delivered, same as a NULL scope column.

## Feed

Change streams on the database, filtered to the configured collections. The resume token is the feed position and is persisted after every batch. `fullDocument` is not requested: in metadata-only mode rows are fetched by `_id` at pull time, and `updateDescription` is enough to know which fields changed for the push merge.

Operation mapping: `insert` → insert; `update`, `replace` → update; `delete` → delete; `drop`, `rename`, `invalidate` → the server logs, marks every cursor stale for that collection, and restarts the stream from a fresh token.

## Push

Writes use `updateOne` with `$set` for the changed fields and a filter on `_id` plus the scope fields, so a scope mismatch simply matches nothing. Compare-and-set uses the document hash the same as every other connector; there is no `_version` field added to documents.

## What differs from SQL and is documented as such

- No foreign keys, so `scopeFk` is never verified against the database.
- No column list without a validator, so a typo in `exclude` is only caught when the collection has a `$jsonSchema`.
- Field names are case-sensitive and can contain characters SQL identifiers cannot; nothing is quoted or folded.
