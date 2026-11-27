// Runs every Go-recorded conformance fixture against the core with the
// SQLite host (better-sqlite3 in a temporary file) and asserts the same
// requests, hook calls and events as the Go recording (the host's own
// resume points aside).

import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync, readdirSync } from "node:fs";
import { join } from "node:path";
import { compare, readFixture, replay } from "./runner.js";
import { seeded } from "./sqlite-host.js";

const dir = join(process.cwd(), "..", "..", "internal", "client", "testdata", "conformance");
const files = readdirSync(dir).filter((f) => f.endsWith(".json")).sort();

for (const f of files) {
  test("sqlite host: " + f, async () => {
    const want = readFixture(readFileSync(join(dir, f), "utf8"));
    let db: { close(): void } | undefined;
    const got = await replay(want, async (s) => {
      const r = await seeded(s);
      db = r.db;
      return r.host;
    });
    db?.close();
    // The resume point (after, next) is the host's own opaque value; this
    // host's differs from the recorder's. Everything else must match.
    const strip = (hooks: unknown[] | undefined): never[] | undefined =>
      hooks?.map((h) => {
        const o = { ...(h as Record<string, unknown>) };
        if (o.hook === "pending" || o.hook === "settle") {
          delete o.after;
          delete o.next;
        }
        return o as never;
      });
    const diffs = compare({ ...want, hooks: strip(want.hooks) }, { ...got, hooks: strip(got.hooks) });
    assert.deepEqual(diffs, [], diffs.join("\n"));
  });
}
