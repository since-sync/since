---
title: Upgrade and remove
parent: Server
nav_order: 5.5
description: "Moving to a newer Since, whether the setup SQL must be run again, and what to remove from the server and the database when you stop using Since."
---

# Upgrade and remove

## Upgrade

Before you upgrade, read the [CHANGELOG](https://github.com/since-sync/since/blob/main/CHANGELOG.md) for the versions in between, and take a backup of your database. Test that the backup restores. The [beta notes](https://github.com/since-sync/since/blob/main/docs/beta-notes.md) ask for this before every upgrade, because an upgrade may change Since's own table. There is no downgrade: to go back, restore that backup and run the older Since.

### Container image

Pull the new version, remove the old container and start a new one with the same options. The `since-data` volume keeps the local journal.

```sh
docker pull ghcr.io/since-sync/since:v0.3.0-beta.2
docker stop since
docker rm since
```

Then run the same `docker run` command as before, with the new tag. It is in [Install]({% link server/install.md %}#container-image).

You should see: the container starts, and `curl -i localhost:8080/healthz` answers `HTTP/1.1 204 No Content`.

Replace the tag in the first command with the version you want. The versions are on the [Releases page](https://github.com/since-sync/since/releases).

### Binary

Download the new file as described in [Install]({% link server/install.md %}#binary), replace the old `since` file, and restart. With the systemd unit from [Running it]({% link server/running.md %}):

```sh
sudo install -m 0755 since /usr/local/bin/since
sudo systemctl restart since
```

You should see: `systemctl status since` says `active (running)`.

### Must the setup SQL be applied again?

Not for the one upgrade that is on record. The CHANGELOG says v0.3.0-beta.2 is packaging only and that the server's behaviour is unchanged from v0.3.0-beta.1, so a server on beta.1 needs nothing new in its database.

For any other version, the code does not give a rule. Since has no schema version and no code that changes `since_changes` in place. The setup script only adds what is missing and never drops or alters anything that exists, so a new release that needs a different table would need a new script. Read the CHANGELOG for it. Running `since setup` again is safe: it only adds. Whether a later release asks you to do it is not settled by the code, so look in the CHANGELOG, and until that is tested, take the backup first.

A change to which columns or scopes you sync makes the next start rebuild `since_changes` from your tables. Run `since check-config` first. It says what the first start will do.

### Not tested yet

- An upgrade from v0.2.0. Treat v0.3.0 as a new install.
- Any upgrade between two other versions. Only beta.1 to beta.2 is described, and only in the CHANGELOG.
- What happens to a running client when the server is upgraded under it. Test it before you rely on it.

## Remove

Stop the server first. A server that is running holds a replication slot on Postgres and would write again.

### The server

Container:

```sh
docker stop since
docker rm since
docker rmi ghcr.io/since-sync/since
docker volume rm since-data
```

The volume holds only the local journal, which is a copy that Since rebuilds from the database. Removing it loses no data. With a bind mount, delete the host folder you mounted at `/var/lib/since` instead. If you started the example from the `quickstart` folder, `docker compose down -v` stops it and deletes its data, including the example Postgres.

Service on Linux:

```sh
sudo systemctl disable --now since
sudo rm /etc/systemd/system/since.service
sudo systemctl daemon-reload
```

Then delete `/var/lib/since` (the local journal), `/etc/since` (the config and the secrets file) and the binary `/usr/local/bin/since`. Service on macOS: run the `launchctl bootout` line from [Running it]({% link server/running.md %}) and delete the plist and the `~/since` folder.

### What Since made in your database

Nothing is added to your own tables or documents. What Since made is below. Stop Since before you remove any of it, and back up the database first. Your devices stop syncing once it is gone.

**Postgres**

| What | Name |
| --- | --- |
| Schema and table | `since` and `since.since_changes`, with its four indexes |
| Publication | `since_pub` (or the name in `feed.publication` of your config) |
| Replication slot | `since` (or the name in `feed.slot`). Made by the server at its first start, not by the setup SQL |

The role that Since connects as is yours. The setup SQL only grants it rights on the schema, which go when the schema goes.

```sql
SELECT pg_drop_replication_slot('since');
DROP PUBLICATION since_pub;
DROP SCHEMA since CASCADE;
```

You should see: a row with an empty value from the first statement, then `DROP PUBLICATION` and `DROP SCHEMA`. If the first one says the slot is active, Since is still running. A slot that is left behind keeps WAL on the database server and can fill its disk. Check with `SELECT slot_name, active FROM pg_replication_slots;`.

**MongoDB**

| What | Name |
| --- | --- |
| Collections in your application database | `since_changes` and `since_locks` |
| Role in that database | `since_sync`, granted to the user named by `--role` |

In `mongosh`, connected to your application database:

```js
db.since_changes.drop()
db.since_locks.drop()
```

You should see: `true` twice. The role `since_sync` and its grant to the user are removed with MongoDB's own role tools. Check first that nothing else uses the role.

**SQL Server**

| What | Name |
| --- | --- |
| Schema and table | `since` and `since.since_changes`, with its indexes |
| Database role | `since_sync`, with the user named by `--role` as its member |
| Database setting | `ALLOW_SNAPSHOT_ISOLATION` set to `ON` |
| Change Tracking | On the database, and on each table in your config's `tables` |

```sql
DROP TABLE since.since_changes;
DROP SCHEMA since;
```

The setup script turns Change Tracking on only where it was off. Since cannot tell you whether it was on before Since came. If you know it was not, you can turn it off for a table with `ALTER TABLE name DISABLE CHANGE_TRACKING;`, using the same table name that the setup script used in its `ENABLE CHANGE_TRACKING` line. Turn it off for the database, and the snapshot isolation setting, with SQL Server's own tools, and only if nothing else in your database relies on them. The role is removed the same way, after you remove its member.
