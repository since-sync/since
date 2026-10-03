# MongoDB connector

Design notes for the MongoDB connector, written before the code so the code is a fill-in. Everything here follows the connector contract; the differences from Postgres come from MongoDB having no catalog of constraints.

## Catalog (layer-2 validation)

| Check | Source |
| --- | --- |
| Collection exists | `listCollections` on the configured database |
| Primary key | Always `_id`. A configured `exclude` naming `_id` is an error. |
| Columns and kinds | From the collection's `$jsonSchema` validator when one exists (`bsonType` → kind). A collection with no validator has unknown columns: scope fields and `scopeFk` fields are accepted on the file's word, and `check-config` **warns** that nothing validates writes to the collection. |
| Foreign keys | None. `DeclaresForeignKeys()` is false, so `scopeFk` is always the explicit `{ field: collection }` form and is taken on the file's word. |
| Indexes | `listIndexes`, keys in order. Same prefix rule as Postgres. |
| Write grants | `connectionStatus` → `authenticatedUserPrivileges`; `insert`, `update`, `remove` on the collection. |

`ChangeFeed()` requires a replica set or `mongos` (`hello` reports `setName` or `msg: "isdbgrid"`) and the `changeStream` and `find` actions on the configured collections. A standalone `mongod` fails with: *"change streams need a replica set; start mongod with `--replSet rs0` and run `rs.initiate()`"*.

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
