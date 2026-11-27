# Client demo

A Node script with two devices (two SQLite files, better-sqlite3) that sync a team's tasks through a local Since server.
Start the server from [Getting started](../../docs/getting-started.md), then build the SDK once: `cd ../../sdk/typescript && npm install && npm run build`.
In this folder run `npm install`, then `SINCE_JWT_SECRET=<the server's secret> npm run demo`; `SINCE_URL` defaults to `http://localhost:8080`.
It adds a task on one device, shows it arriving on the other, then edits the same task on both and shows the later edit winning everywhere.
Needs Node 22.6 or later. `npm run check` type-checks the script.
